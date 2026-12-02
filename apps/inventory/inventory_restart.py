# -*- coding: utf-8 -*-
"""
inventory_restart.py — 在庫管理（inventory_loop）を、今のサイクルの終了後に止めて自動で起動し直す（2026-12-02）。

背景: 12/02 にコードの入れ替えで inventory_loop を停止フラグで止め、Claude Code の待機処理で起動し直す予定だったが、
      待機処理がメモリ不足で終了させられ、20:03〜21:37 の94分間、在庫管理が止まった。停止フラグによる停止は
      「意図的な停止」として inventory_monitor が通知しないため、監視でも検知できなかった。
      再起動を Claude Code やコンソールの待機に頼らず、タスクスケジューラの inventory_monitor（10分ごと）が行う。

使い方（mouse で実行）:
  python -m apps.inventory.inventory_restart request   … 再起動を要求する（今のサイクルの終了後に止めて起動し直す）
  python -m apps.inventory.inventory_restart cancel    … 要求を取り消す（停止フラグも戻す）
  python -m apps.inventory.inventory_restart status    … 要求と在庫管理の状態を表示する

仕組み:
  1) request: 要求ファイル logs/inventory_restart_request.json を作り、在庫管理が動いていれば
     mst.control『日次処理停止』= 1 にする（既存の停止フラグ。サイクルの途中では止まらない）。
  2) inventory_loop はサイクル終了時に停止フラグで正常終了する。要求ファイルがあれば「停止しました」メールは送らず、
     タスク nostock_inventory_monitor をすぐ起動する（無くても10分以内に定期実行で拾う）。
  3) inventory_monitor（タスクスケジューラ・10分ごと）が、要求の後に正常停止したこと（状態ファイル state=stopped・
     プロセスなし）を確かめてから、いつもと同じ PowerShell ウィンドウ（タイトル「inventory_loop（在庫管理）」）で起動する。
     起動した inventory_loop が状態ファイルを書いたら要求ファイルを消す。
  - 二重起動の防止: 在庫管理（inventory_loop・旧 daily_check）のプロセスがあれば起動しない（inventory_loop 自身も
    起動時に同じ確認をして中止する）。タスクは同時に1つしか動かない（IgnoreNew）。
  - 失敗の検知: 起動してから5分たっても起動の記録が無ければもう一度起動し、メールを1通送る（起動は最大3回）。
    要求から REQUEST_STALE_HOURS たっても止まらない時もメールを1通送る。異常終了（state=error）した時は
    再起動せず、要求を取り消す（異常終了のメールは inventory_loop・inventory_monitor の既存の通知）。
  - 要求ファイルが無い停止（停止フラグだけ・Ctrl+C）は、これまでどおり再起動しない。
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

REQUEST_PATH = PROJECT_ROOT / "logs" / "inventory_restart_request.json"
MONITOR_TASK_NAME = "nostock_inventory_monitor"
WINDOW_TITLE = "inventory_loop（在庫管理）"
CONTROL_KEY_STOP = "日次処理停止"   # apps.inventory.daily_check.CONTROL_KEY_STOP_DAILY_CHECK と同じ

# 起動してから、この時間たっても起動の記録（状態ファイル）が無ければ失敗とみなす
LAUNCH_CONFIRM_MINUTES = 5
MAX_LAUNCH_ATTEMPTS = 3
# 要求してからこの時間たっても在庫管理が止まらなければ通知する（1サイクルは通常4時間前後）
REQUEST_STALE_HOURS = 10
# 停止の記録の後、プロセスが終わるまで待つ時間（終了直前に監視が起動された時）
EXIT_WAIT_SECONDS = 60


def _ts(v: Optional[str]) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(v) if v else None
    except ValueError:
        return None


def read_request() -> Optional[dict]:
    if not REQUEST_PATH.exists():
        return None
    try:
        return json.loads(REQUEST_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def write_request(req: dict) -> None:
    tmp = REQUEST_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(req, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, REQUEST_PATH)


def is_requested() -> bool:
    return REQUEST_PATH.exists()


# ======================
# 判定（ファイル・プロセスに触れない）
# ======================
def decide(req: Optional[dict], status: Optional[dict], alive: bool, now: datetime):
    """
    次の動作を返す: (動作, 説明)
      none    要求なし
      done    要求の後に起動した inventory_loop がある（要求を消す）
      wait    まだ止まっていない・終了処理中
      launch  正常に止まっているので起動する
      cancel  異常終了したので再起動しない（要求を消す）
      giveup  起動を MAX_LAUNCH_ATTEMPTS 回試しても起動しない
    """
    if not req:
        return "none", ""
    requested = _ts(req.get("requested_at"))
    st = status or {}
    started = _ts(st.get("started_at"))
    if started and requested and started >= requested:
        return "done", f"PID {st.get('pid')} が {started:%H:%M:%S} に起動済み"
    if alive:
        return "wait", "在庫管理が動いている（サイクル終了の停止待ち・終了処理中）"
    state = st.get("state")
    if state == "error":
        return "cancel", f"在庫管理が異常終了している（{st.get('stop_reason')}）"
    if state == "running":
        # 状態は稼働中なのにプロセスが無い = 正常停止ではない（inventory_monitor が別に通知する）
        return "cancel", "状態ファイルが稼働中のままプロセスが無い（正常停止ではない）"
    attempts = req.get("launches") or []
    if attempts:
        last = _ts(attempts[-1])
        if last and (now - last).total_seconds() < LAUNCH_CONFIRM_MINUTES * 60:
            return "wait", f"{last:%H:%M:%S} に起動した。起動の記録を待つ"
        if len(attempts) >= MAX_LAUNCH_ATTEMPTS:
            return "giveup", f"{len(attempts)} 回起動したが起動の記録が無い"
    # state == stopped（停止フラグ・Ctrl+C）、または状態ファイルなし
    return "launch", f"正常停止を確認（state={state}, 停止 {st.get('stopped_at')}）"


# ======================
# 実行
# ======================
def _python_exe() -> str:
    """監視は pythonw.exe で動くので、同じ場所の python.exe（コンソール版）で起動する。"""
    exe = Path(sys.executable)
    cand = exe.with_name("python.exe")
    return str(cand if cand.exists() else exe)


def launch_inventory_loop() -> int:
    """いつもと同じ PowerShell ウィンドウで inventory_loop を起動し、PowerShell の PID を返す。"""
    cmd = (f"$Host.UI.RawUI.WindowTitle='{WINDOW_TITLE}'; Set-Location '{PROJECT_ROOT}'; "
           f"& '{_python_exe()}' -m apps.inventory.inventory_loop")
    p = subprocess.Popen(["powershell.exe", "-NoExit", "-Command", cmd], cwd=str(PROJECT_ROOT),
                         creationflags=subprocess.CREATE_NEW_CONSOLE)
    return p.pid


def _set_stop_flag(conn, value) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE mst.control SET param_value = ? WHERE param_key = ?", value, CONTROL_KEY_STOP)
    conn.commit()


def _get_stop_flag(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT param_value FROM mst.control WHERE param_key = ?", CONTROL_KEY_STOP)
        row = cur.fetchone()
    conn.commit()
    return row[0] if row else None


def _alive() -> bool:
    from apps.inventory.inventory_loop import INVENTORY_CONFLICT_SCRIPTS, find_running_scripts
    return bool(find_running_scripts(INVENTORY_CONFLICT_SCRIPTS))


def handle(logger, now: Optional[datetime] = None) -> Optional[str]:
    """inventory_monitor から10分ごとに呼ぶ。行った動作を返す。"""
    from apps.common.utils import get_sql_server_connection, send_mail
    from apps.inventory.inventory_loop import read_status

    req = read_request()
    if not req:
        return None
    now = now or datetime.now()
    status = read_status()
    alive = _alive()
    action, why = decide(req, status, alive, now)

    # 停止を記録した直後（inventory_loop がこのタスクを起動した時）は、プロセスが終わるのを少し待つ
    if action == "wait" and alive and (status or {}).get("state") == "stopped":
        deadline = time.time() + EXIT_WAIT_SECONDS
        while alive and time.time() < deadline:
            time.sleep(2)
            alive = _alive()
        now = datetime.now()
        action, why = decide(req, read_status(), alive, now)

    if action == "wait":
        requested = _ts(req.get("requested_at"))
        if (requested and (now - requested).total_seconds() >= REQUEST_STALE_HOURS * 3600
                and not req.get("stale_notified")):
            logger.info(f"再起動要求から{REQUEST_STALE_HOURS}時間たっても在庫管理が止まっていません → メール")
            if send_mail("【要確認】在庫管理の再起動が進んでいません",
                         f"{req.get('requested_at')} に在庫管理の再起動を要求しましたが、{REQUEST_STALE_HOURS}時間たっても"
                         f"サイクルの終了後の停止が確認できません。\n状況: {why}\n"
                         f"状態ファイル: {json.dumps(status, ensure_ascii=False)}\n"
                         "取り消す場合: python -m apps.inventory.inventory_restart cancel\n"):
                req["stale_notified"] = now.isoformat(timespec="seconds")
                write_request(req)
        return action

    logger.info(f"在庫管理の再起動: {action}（{why}）")
    if action == "done":
        REQUEST_PATH.unlink(missing_ok=True)
        if req.get("failure_notified"):
            send_mail("在庫管理の再起動が完了しました", f"在庫管理が起動しました（{why}）。\n")
        return action

    if action == "cancel":
        REQUEST_PATH.unlink(missing_ok=True)
        return action

    if action == "giveup":
        if not req.get("giveup_notified"):
            if send_mail("【異常】在庫管理を再起動できませんでした",
                         f"再起動要求（{req.get('requested_at')}）の後、在庫管理は正常に停止しましたが、"
                         f"{len(req.get('launches') or [])} 回起動しても起動の記録がありません。在庫管理は止まっています。\n"
                         f"起動した時刻: {', '.join(req.get('launches') or [])}\n"
                         "手動で起動してください（PowerShell で cd D:\\apps_nostock; python -m apps.inventory.inventory_loop）。\n"
                         "起動の記録が確認できた時点で要求は自動で消えます。\n"):
                req["giveup_notified"] = now.isoformat(timespec="seconds")
                write_request(req)
        return action

    # launch
    launches = req.get("launches") or []
    if launches and not req.get("failure_notified"):
        # 1回目の起動で起動の記録が無かった
        if send_mail("【異常】在庫管理の再起動に失敗しました（再試行します）",
                     f"再起動要求（{req.get('requested_at')}）の後、在庫管理は正常に停止しましたが、"
                     f"{launches[-1]} の起動から{LAUNCH_CONFIRM_MINUTES}分たっても起動の記録がありません。"
                     f"もう一度起動します（最大{MAX_LAUNCH_ATTEMPTS}回）。\n"
                     f"状態ファイル: {json.dumps(status, ensure_ascii=False)}\n"):
            req["failure_notified"] = now.isoformat(timespec="seconds")
    conn = get_sql_server_connection()
    try:
        # 在庫管理が止まった後に要求した場合など、停止フラグが残っていると起動直後のサイクルで止まるので戻す
        if _get_stop_flag(conn) == 1:
            _set_stop_flag(conn, None)
            logger.info(f"mst.control『{CONTROL_KEY_STOP}』= 1 が残っていたため NULL に戻しました")
    finally:
        conn.close()
    pid = launch_inventory_loop()
    req["launches"] = launches + [datetime.now().isoformat(timespec="seconds")]
    write_request(req)
    logger.info(f"在庫管理を起動しました（PowerShell PID {pid}、{len(req['launches'])} 回目）")
    return action


def kick_monitor() -> None:
    """inventory_loop の停止直後に、監視タスクをすぐ実行する（失敗しても10分以内に定期実行で拾う）。"""
    try:
        subprocess.run(["schtasks", "/Run", "/TN", MONITOR_TASK_NAME], capture_output=True, timeout=30)
    except Exception:
        pass


# ======================
# コマンド
# ======================
def main(argv=None) -> int:
    from apps.common.utils import get_sql_server_connection
    from apps.inventory.inventory_loop import read_status

    ap = argparse.ArgumentParser(description="在庫管理（inventory_loop）の再起動要求")
    ap.add_argument("command", choices=["request", "cancel", "status"])
    args = ap.parse_args(argv)
    sys.stdout.reconfigure(encoding="utf-8")

    if args.command == "status":
        print("再起動要求:", json.dumps(read_request(), ensure_ascii=False) if is_requested() else "なし")
        print("在庫管理のプロセス:", "あり" if _alive() else "なし")
        print("状態ファイル:", json.dumps(read_status(), ensure_ascii=False))
        conn = get_sql_server_connection()
        try:
            print(f"mst.control『{CONTROL_KEY_STOP}』:", _get_stop_flag(conn))
        finally:
            conn.close()
        return 0

    conn = get_sql_server_connection()
    try:
        if args.command == "request":
            if is_requested():
                print("既に再起動を要求しています:", json.dumps(read_request(), ensure_ascii=False))
                return 1
            alive = _alive()
            write_request({"requested_at": datetime.now().isoformat(timespec="seconds"),
                           "by": os.environ.get("USERNAME", ""), "launches": []})
            if alive:
                _set_stop_flag(conn, 1)
                print("再起動を要求しました。今のサイクルの終了後に止まり、自動で起動し直します"
                      "（mst.control『日次処理停止』= 1）。")
            else:
                print("在庫管理は動いていません。10分以内に監視タスクが起動します。")
            return 0
        # cancel
        if not is_requested():
            print("再起動の要求はありません。")
            return 1
        REQUEST_PATH.unlink(missing_ok=True)
        if _get_stop_flag(conn) == 1:
            _set_stop_flag(conn, None)
        print("再起動の要求を取り消しました（停止フラグも戻しました）。在庫管理は止まらずに続きます。")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
