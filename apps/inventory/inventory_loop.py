# -*- coding: utf-8 -*-
"""
inventory_loop.py

在庫管理だけを連続実行する常駐スクリプト（出品処理とは独立。出品は publish_daily.py が毎日 3:00 に行う）。

1サイクル = 簡易: fetch_sold → 完全: fetch_active → fetch_sold → check_remaining
  - fetch_active は出品中SKUの vendor_item.status を NULL に戻してから検索するため、
    完全側の fetch_sold は必ず fetch_active の後に行う（旧 daily_check の在庫管理1回分と同じ順序）。
  - fetch_sold / fetch_active は旧 daily_check（wait_until_no_pending）と同じく、未着手のジョブ
    （pending / pending2 / retry_wait＝ラクマの503などで再試行待ち）が0件になったら次へ進む。分散YSだけは子ジョブ登録・保存中の running も待つ
    （処理中のジョブはワーカーがそのまま続ける。固まった1件で全体を止めないため。取りこぼしは check_remaining で補う）。
    固定時間で打ち切らない。check_remaining は remaining 対象が0件になるまで待つ。
  - 完全 fetch_sold の後、check_remaining の前に WAIT_SECONDS 待つ（旧 daily_check と同じ）。
  - サイクル開始時に presets_lookup を作り直す（ブランド・カテゴリーの変更を反映）。
  - サイクル終了時だけ mst.control『日次処理停止』を確認し、1 なら NULL に戻して正常終了する。
    自動再開はしない（再開は手動起動）。ただし再起動の要求（apps/inventory/inventory_restart.py）があれば、
    停止メールを送らずに終了し、監視タスク inventory_monitor が起動し直す（2026-12-02）。

監視:
  - 進捗（残りジョブ数・remaining 残件数）が STALL_ALERT_MINUTES 変化しなければメール（回復時も1通）。
    工程の所要時間そのものでは判定しない。
  - 工程の失敗・例外で終了する場合はメールしてから異常終了する。
  - サイクル終了時、このサイクルで投入したジョブに error（再試行でも回復しなかったもの）が
    1件でもあれば、件数と内訳をメールする（在庫管理は止めない）。
  - 状態を logs/inventory_loop_status.json に書き出す（inventory_monitor.py が10分ごとに確認し、
    プロセスの消失・応答なしを通知する）。
  - fetch_sold / fetch_active / check_remaining の正常終了メールは送らない（ログ logs/inventory_loop.log に記録）。
"""

import json
import re
import logging
import os
import sys
import time
import traceback
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import psutil

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from apps.common.utils import send_mail
from apps.common.yahoo_shopping import YS_CAPPED_EXPECTED_MARK
from apps.inventory import inventory_restart
from apps.inventory.daily_check import (
    FETCH_ACTIVE,
    YS_RUNNING_SQL,
    FETCH_SOLD,
    WAIT_SECONDS,
    ReconnectingConnection,
    disable_console_quick_edit,
    format_child_error,
    format_lookup_prune,
    launch_remaining_workers,
    notify_no_preset_listings,
    notify_undetermined_remaining,
    refresh_presets_lookup,
    reset_remaining_flags,
    run_script,
    should_stop_daily_check,
)

# 進捗（残件数）がこの時間変化しなければ停止の疑いとして通知する。
# 実測（2026-10-27）: ジョブ1件の最長は fetch_active 約35分、fetch_sold 約2分。
STALL_ALERT_MINUTES = 60
# check_remaining（個別の在庫チェック）は 20分（2026-11-27）。10/28〜11/27 の135回で、件数が動かなかった最長は約1分
# （1件ずつ減り、工程全体も35〜45分）。検索（fetch_active・fetch_sold）はジョブ1件が最長約35分かかるため60分のまま。
REMAINING_STALL_ALERT_MINUTES = 20
POLL_SECONDS = 30
# 残件数が変わらなくても、この間隔で待機状況をログに残す
LOG_EVERY_MINUTES = 10

STATUS_PATH = PROJECT_ROOT / "logs" / "inventory_loop_status.json"
LOG_PATH = PROJECT_ROOT / "logs" / "inventory_loop.log"

# 同時に動いてはいけないスクリプト（旧方式の daily_check は在庫管理を含むため）
INVENTORY_CONFLICT_SCRIPTS = ("inventory_loop.py", "daily_check.py")

# 旧 daily_check の wait_until_no_pending は status = 'pending' だけを数えていた。
# pending2・retry_wait もワーカーがまだ取り出していない（取り出す予定の）ジョブなので同じく数える。
# 分散YSのみ running も待つ。親が子ジョブを登録する前に次工程へ進まないようにする。
SQL_COUNT_PENDING_JOBS = f"""
SELECT COUNT(*)
FROM trx.scrape_job
WHERE status IN ('pending', 'pending2', 'retry_wait') OR {YS_RUNNING_SQL}
"""

# 両サイクルとも同じ列で読み、取得上限の除外・価格帯の照合を共通にする。
_SQL_ERROR_ROWS = """
SELECT job_id, job_kind, JSON_VALUE(job_payload, '$.vendor_name'), JSON_VALUE(job_payload, '$.preset'),
       error_message, job_payload
FROM trx.scrape_job
WHERE status = 'error'
  AND created_at >= ?
"""
SQL_SELECT_ERROR_JOBS = _SQL_ERROR_ROWS + " ORDER BY job_id"
SQL_SELECT_PREV_ERROR_JOBS = _SQL_ERROR_ROWS + " AND created_at < ?"

# エラー通知メールに載せるジョブの例の件数
ERROR_JOB_EXAMPLES = 20

_logger = logging.getLogger("inventory_loop")
if not _logger.handlers:
    _logger.setLevel(logging.INFO)
    _handler = logging.FileHandler(LOG_PATH, encoding="utf-8")
    _handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    _logger.addHandler(_handler)
    _logger.propagate = False


def log(msg: str):
    print(msg, flush=True)
    _logger.info(msg)


def _now() -> datetime:
    return datetime.now()


class StepFailed(Exception):
    """ジョブ投入スクリプトの異常終了。在庫管理を異常終了させる。"""


# ======================
# 二重起動の確認
# ======================
def find_running_scripts(script_names, exclude_pid=None):
    """
    指定したスクリプト名（ファイル名）で動いている python プロセスを返す。
    「python path\\daily_check.py」と「python -m apps.inventory.daily_check」の両方の起動方法を判定する。
    戻り値: [(pid, script_name, 起動時刻)]
    """
    names = {n.lower() for n in script_names}
    found = []
    for p in psutil.process_iter(["pid", "name", "cmdline", "create_time"]):
        if p.info["pid"] == exclude_pid:
            continue
        if not (p.info["name"] or "").lower().startswith("python"):
            continue
        cmdline = p.info["cmdline"] or []
        for i, arg in enumerate(cmdline):
            if i > 0 and cmdline[i - 1] == "-m":
                base = arg.rsplit(".", 1)[-1].lower() + ".py"
            else:
                base = os.path.basename(arg).lower()
            if base in names:
                found.append((p.info["pid"], base, datetime.fromtimestamp(p.info["create_time"])))
                break
    return found


# ======================
# 状態ファイル
# ======================
def write_status(**fields):
    """状態ファイルを更新する（渡した項目だけ上書きし、updated_at を付ける）。"""
    status = read_status() or {}
    status.update(fields)
    status["updated_at"] = _now().isoformat(timespec="seconds")
    tmp = STATUS_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, STATUS_PATH)


def read_status():
    if not STATUS_PATH.exists():
        return None
    return json.loads(STATUS_PATH.read_text(encoding="utf-8"))


# ======================
# 完了待ち（進捗停止の検知つき）
# ======================
def count_pending_jobs(conn) -> int:
    with conn.cursor() as cur:
        cur.execute(SQL_COUNT_PENDING_JOBS)
        return cur.fetchone()[0]


def count_remaining_targets(conn) -> int:
    # check_remaining のワーカーが「全件終了」と判断するのと同じ条件（ロック中の行も数える）。
    # check_remaining_ebay は Playwright 等を読み込むため、使う時だけ import する。
    from apps.inventory.check_remaining_ebay import count_total_remaining
    return count_total_remaining(conn)


def search_api_block_note() -> str:
    """
    進捗停止メールの末尾に足す、メルカリ検索APIの停止（401・403・429。apps/adapters/search_api_block.py）の状況。
    停止中でなければ空文字（原因を書かない）。読めなかったときもメール自体は送る。
    """
    from apps.adapters import search_api_block
    try:
        note = search_api_block.describe_state(search_api_block.read_state())
    except Exception as e:
        return f"\n（メルカリ検索APIの停止状況を読めませんでした: {e}）\n"
    return "\n" + note if note else ""


# 検索APIの停止（search_api_block）を ops_alerts が既にメールしていれば、同じ障害の進捗停止メールは送らない（2026-11-27）。
# ops_alerts の状態ファイル（logs/ops_alerts_state.json）の outages[キー].notified を見る。回復のメールも ops_alerts が送る。
STALL_COVERED_OUTAGE_KEYS = ("search_api_block",)
OPS_ALERTS_STATE_PATH = PROJECT_ROOT / "logs" / "ops_alerts_state.json"


def covered_by_outage_alert() -> str:
    """進捗停止の原因として、ops_alerts が既に通知している障害があればそのキー。無ければ空文字（読めなくても空文字）。"""
    try:
        outages = json.loads(OPS_ALERTS_STATE_PATH.read_text(encoding="utf-8")).get("outages", {})
    except Exception:
        return ""
    for k in STALL_COVERED_OUTAGE_KEYS:
        if (outages.get(k) or {}).get("notified"):
            return k
    return ""


def wait_until_zero(conn, phase: str, count_fn, stall_minutes: int = STALL_ALERT_MINUTES) -> int:
    """
    count_fn(conn) が0になるまで待つ。戻り値は待ち始めの件数。
    件数が stall_minutes（既定 STALL_ALERT_MINUTES）変化しなければ1回だけメールし、その後に件数が動いたら回復メールを送る。
    """
    initial = conn.run(count_fn)
    last_count = initial
    last_change = _now()
    last_log = last_change
    stall_notified = False
    stall_covered = False   # 進捗停止に当たったが、ops_alerts が同じ障害を通知済みのためメールしなかった
    log(f"[{phase}] 完了待ち開始: 残り {initial} 件")

    while True:
        count = conn.run(count_fn)
        now = _now()

        if count != last_count:
            if stall_notified:
                msg = (
                    f"在庫管理の工程「{phase}」の進捗が再開しました。\n"
                    f"停止していた時間: {last_change:%m/%d %H:%M} 〜 {now:%m/%d %H:%M}\n"
                    f"残り: {last_count} 件 → {count} 件\n"
                )
                log(f"[{phase}] 進捗再開: {last_count} → {count} 件")
                send_mail(f"【回復】在庫管理の進捗が再開しました（{phase}）", msg)
                stall_notified = False
            elif stall_covered:
                log(f"[{phase}] 進捗再開: {last_count} → {count} 件（障害の回復メールは ops_alerts が送る）")
                stall_covered = False
            last_count = count
            last_change = now

        write_status(phase=phase, outstanding=count, last_progress_at=last_change.isoformat(timespec="seconds"))

        if count == 0:
            log(f"[{phase}] 完了（開始時 {initial} 件）")
            return initial

        if now - last_log >= timedelta(minutes=LOG_EVERY_MINUTES):
            log(f"[{phase}] 待機中: 残り {count} 件（最後に件数が動いたのは {last_change:%H:%M}）")
            last_log = now

        if not stall_notified and not stall_covered and now - last_change >= timedelta(minutes=stall_minutes):
            covered = covered_by_outage_alert()
            if covered:
                log(f"[{phase}] 進捗停止の疑い: 残り {count} 件が {last_change:%H:%M} から変化なし"
                    f"（ops_alerts が {covered} を通知済みのためメールしない）")
                stall_covered = True
                time.sleep(POLL_SECONDS)
                continue
            msg = (
                f"在庫管理の工程「{phase}」で、残り件数が {stall_minutes} 分以上変化していません。\n"
                f"残り: {count} 件（{last_change:%m/%d %H:%M} から変化なし）\n"
                "scrape_worker / watchdog / check_remaining の各ワーカーが動いているか確認してください。\n"
                "在庫管理は待機を続けます（打ち切りません）。進捗が再開したら回復メールを送ります。\n"
            ) + search_api_block_note()
            log(f"[{phase}] 進捗停止の疑い: 残り {count} 件が {last_change:%H:%M} から変化なし → メール")
            send_mail(f"【要確認】在庫管理の進捗が停止しています（{phase}）", msg)
            stall_notified = True

        time.sleep(POLL_SECONDS)


# ======================
# 工程
# ======================
def run_scrape_step(conn, script: Path, phase: str):
    """ジョブを投入し、未着手のジョブ（pending 等。running は含めない）が無くなるまで待つ。"""
    started = _now()
    write_status(phase=phase, phase_started_at=started.isoformat(timespec="seconds"), outstanding=None)
    log(f"[{phase}] 開始: {script.name}")

    code, err = run_script(script)
    if code != 0:
        raise StepFailed(
            f"{script.name}（{phase}）のジョブ投入が異常終了しました（returncode={code}）\n\n"
            + format_child_error(err)
        )

    jobs = wait_until_zero(conn, phase, count_pending_jobs)
    log(f"[{phase}] 終了: ジョブ {jobs} 件 / 所要 {_now() - started}")


def run_remaining_step(conn, phase: str):
    """remaining フラグを初期化してワーカーを起動し、対象が無くなるまで待つ。"""
    started = _now()
    write_status(phase=phase, phase_started_at=started.isoformat(timespec="seconds"), outstanding=None)
    log(f"[{phase}] 開始: check_remaining")

    conn.run(reset_remaining_flags)
    launch_remaining_workers()

    # 待機中に例外で抜けた場合も、ここまでに出た判定不可は必ず通知する
    try:
        targets = wait_until_zero(conn, phase, count_remaining_targets, stall_minutes=REMAINING_STALL_ALERT_MINUTES)
    finally:
        conn.run(notify_undetermined_remaining, started)

    conn.run(notify_no_preset_listings)
    log(f"[{phase}] 終了: 対象 {targets} 件 / 所要 {_now() - started}")


def error_reason(error_message) -> str:
    """error_message（traceback や RAKUMA_HTTP の説明）から、内訳に使う短い理由を取り出す。"""
    lines = [ln.strip() for ln in (error_message or "").splitlines() if ln.strip()]
    if not lines:
        return "(エラー内容なし)"
    last = lines[-1]
    if " RAKUMA_HTTP status=" in last:
        # 例: "[再試行を使い切った retry=6/6] RAKUMA_HTTP status=503 retry_after=..." → 区分とステータスだけ
        head, rest = last.split(" RAKUMA_HTTP status=", 1)
        return f"{head} HTTP {rest.split()[0]}"
    if " RAKUMA_PAUSED kind=" in last:
        # 例: "[再試行を使い切った retry=6/6] RAKUMA_PAUSED kind=OUTAGE paused_until=... url=..."
        #   （ラクマの障害中のためアクセスしなかった。rakuma_outage）→ 区分と障害の種類だけ
        head, rest = last.split(" RAKUMA_PAUSED kind=", 1)
        return f"{head} ラクマ障害中 {rest.split()[0]}"
    return last.split(" for url:")[0][:150]


def outage_covered_vendors(since: datetime) -> set:
    """
    ops_alerts が通知した仕入先の広範囲な障害（キー vendor:<仕入先>）のうち、まだ続いているか since 以降に解消したものの仕入先。
    状態ファイル（logs/ops_alerts_state.json）の outages（通知済み）と history（通知して解消したもの）を見る。読めなければ空。
    """
    try:
        state = json.loads(OPS_ALERTS_STATE_PATH.read_text(encoding="utf-8"))
    except Exception:
        return set()
    out = set()
    for k, o in (state.get("outages") or {}).items():
        if k.startswith("vendor:") and (o or {}).get("notified"):
            out.add(k.split(":", 1)[1])
    for h in state.get("history") or []:
        try:
            if h["key"].startswith("vendor:") and datetime.fromisoformat(h["recovered_at"]) >= since:
                out.add(h["key"].split(":", 1)[1])
        except Exception:
            continue
    return out


# Aではカテゴリーとプリセットが1対1。既知の5組と通知済みの組は再通知しない。
YS_CAP_HISTORY = LOG_PATH.with_name("ys_category_caps.json")
YS_KNOWN_CAPS = {"腕時計YS/5980", "腕時計menYS/5980", "腕時計menYS/7260",
                 "ネックレスYS/19800", "ブレスレットYS/29424"}


def notify_new_ys_caps(expected):
    if not expected:
        return
    try:
        seen = set(json.loads(YS_CAP_HISTORY.read_text(encoding="utf-8"))) if YS_CAP_HISTORY.exists() else set()
        new = {}
        for jid, _, _, preset, msg in expected:
            m = re.match(r"\[YS INCOMPLETE\] (\d+)[〜～]([0-9]+)円", msg)
            if not m or m[1] != m[2]:
                log(f"[YS] 上限の価格を取得できません: {msg}")
                continue
            key = f"{preset}/{m[1]}"
            if key not in seen and key not in YS_KNOWN_CAPS:
                new[key] = f"job_id={jid} {preset} {msg}"
        if new and send_mail("【YS】初めて1,500件を超えたカテゴリーと価格", "\n".join(new.values())):
            tmp = YS_CAP_HISTORY.with_suffix(".tmp")
            tmp.write_text(json.dumps(sorted(seen.union(new)), ensure_ascii=False), encoding="utf-8")
            tmp.replace(YS_CAP_HISTORY)
    except (OSError, ValueError, TypeError) as exc:
        log(f"[YS] 上限通知履歴エラー: {exc}")


def _ys_incomplete(row):
    # 想定内も異常な不足も取得上限専用の通知で扱う。
    return (row[4] or "").startswith("[YS INCOMPLETE]")


def _error_job_key(row):
    _, kind, vendor, preset, _, payload = row
    key = (kind, vendor, preset)
    if vendor != "Yahoo!ショッピング":
        return key
    data = json.loads(payload)
    # 分割した検索と親の検索は別処理。毎回変わるjob_idや実行端末は比較しない。
    if "ys_min_price" in data or "ys_max_price" in data:
        return key + ("円", data.get("ys_min_price"), data.get("ys_max_price"))
    return key + ("USD", data.get("search_low_usd_target"), data.get("search_high_usd_target"))


def _error_job_example(row):
    text = f"  job_id={row[0]} {row[1]} / {row[2]} / {row[3]}"
    key = _error_job_key(row)
    if len(key) == 6 and key[4] is not None and key[5] is not None:
        text += f" / {key[4]}〜{key[5]}{key[3]}"
    return text


def notify_error_jobs(conn, cycle_no: int, cycle_started: datetime, prev_cycle_started: Optional[datetime]):
    """
    このサイクルで投入したジョブのうち error で終わったものを記録し、同じ処理（ジョブ種別・仕入先・プリセット、Yahoo!ショッピングは価格帯も一致）が
    前のサイクルでも error だったものだけメールする（2026-12-01）。
    以前は1サイクルで1件でも error ならメールしていた（10/28〜11/30 の21通のうち19通は1〜19件の一時的な失敗で、
    次のサイクルで取得できていた。大量の2通はラクマの障害で、広範囲な障害のメールと重複していた）。
    - 1サイクルだけの失敗はメールしない（ログと trx.scrape_job には従来どおり残る）。
    - ops_alerts が広範囲な障害として通知した仕入先（続いているか、前のサイクルの開始以降に解消したもの）は、
      そちらの通知・回復メールに任せて、ここでは送らない。
    """
    with conn.cursor() as cur:
        cur.execute(SQL_SELECT_ERROR_JOBS, cycle_started)
        rows = cur.fetchall()
    if not rows:
        return

    incomplete = [tuple(r[:5]) for r in rows if _ys_incomplete(r)]
    if incomplete:
        # 2026-12-19: 同一価格 1,500件超をおすすめ順で上限まで正常に読んだ想定内の部分取得（印あり）は新規の組のみ通知。
        # 印のないもの（上限までの取得が確認できない・異常な取得不足）は従来どおり初回からメールする。
        expected = [r for r in incomplete if YS_CAPPED_EXPECTED_MARK in (r[4] or "")]
        notify_new_ys_caps(expected)
        for jid, _, _, preset, msg in expected:
            log(f"[サイクル {cycle_no}] YS 取得上限（想定内・新規の組のみ通知）: job_id={jid} {preset} {msg}")
        abnormal = [r for r in incomplete if r not in expected]
        if abnormal:
            details = "\n".join(f"job_id={jid} {preset} {msg}" for jid, _, _, preset, msg in abnormal)
            log(f"[サイクル {cycle_no}] YS 取得上限: {details}")
            send_mail("【要確認】Yahoo!ショッピングで同一価格の検索上限を超えました", details)
        rows = [r for r in rows if not _ys_incomplete(r)]
        if not rows:
            return

    breakdown = Counter((kind, vendor, error_reason(msg)) for _, kind, vendor, _, msg, _ in rows)
    summary_all = " / ".join(f"{kind} {vendor} {reason} {n}件" for (kind, vendor, reason), n in breakdown.most_common(10))
    log(f"[サイクル {cycle_no}] error のジョブ {len(rows)} 件: {summary_all}")

    if prev_cycle_started is None or prev_cycle_started >= cycle_started:
        log(f"[サイクル {cycle_no}] 前のサイクルの開始時刻が分からないため、2サイクル連続の失敗は判定せずメールしない")
        return
    with conn.cursor() as cur:
        cur.execute(SQL_SELECT_PREV_ERROR_JOBS, prev_cycle_started, cycle_started)
        prev_keys = {_error_job_key(r) for r in cur.fetchall() if not _ys_incomplete(r)}
    repeated = [r for r in rows if _error_job_key(r) in prev_keys]
    if not repeated:
        log(f"[サイクル {cycle_no}] 前のサイクルから続けて失敗した処理はないためメールしない")
        return

    covered = outage_covered_vendors(prev_cycle_started)
    skipped = [r for r in repeated if r[2] in covered]
    repeated = [r for r in repeated if r[2] not in covered]
    if skipped:
        log(f"[サイクル {cycle_no}] 2サイクル連続の失敗 {len(skipped)} 件は広範囲な障害として通知済みの仕入先"
            f"（{'・'.join(sorted(covered))}）のためメールしない")
    if not repeated:
        return

    breakdown = Counter((kind, vendor, error_reason(msg)) for _, kind, vendor, _, msg, _ in repeated)
    summary = "\n".join(
        f"  {n} 件  {kind} / {vendor} / {reason}" for (kind, vendor, reason), n in breakdown.most_common()
    )
    examples = "\n".join(_error_job_example(r) for r in repeated[:ERROR_JOB_EXAMPLES])
    log(f"[サイクル {cycle_no}] 2サイクル連続で失敗したジョブ {len(repeated)} 件 → メール")
    send_mail(
        f"【要確認】在庫管理で2サイクル続けて取得できなかった処理があります（{len(repeated)} 件）",
        f"サイクル {cycle_no}（{cycle_started:%m/%d %H:%M} 開始）で error で終わったジョブのうち、"
        f"{len(repeated)} 件は前のサイクル（{prev_cycle_started:%m/%d %H:%M} 開始）でも同じ処理"
        "（ジョブ種別・仕入先・プリセット、Yahoo!ショッピングは価格帯も一致）が error でした（再試行でも回復しなかったもの）。\n"
        "下記の処理で2サイクル続けて取得に失敗しました。"
        "次のサイクルでも改めて取得します（在庫管理は継続しています）。\n"
        "1サイクルだけの失敗と、広範囲な障害として通知済みの仕入先の失敗は、このメールに含めていません。\n\n"
        f"内訳（件数 / ジョブ種別 / 仕入先 / 理由）:\n{summary}\n\n"
        f"例（先頭 {min(len(repeated), ERROR_JOB_EXAMPLES)} 件）:\n{examples}\n\n"
        "詳細は trx.scrape_job の error_message を確認してください。\n",
    )


def refresh_presets_lookup_in_transaction(conn):
    """
    presets_lookup を作り直す（refresh_presets_lookup は daily_check.py のものをそのまま使う）。
    TRUNCATE から INSERT の commit までを1トランザクションにし、出品処理などの読み手に空の表を見せない
    （その間、読み手は TRUNCATE のスキーマロックで数秒待つ）。
    """
    conn.autocommit = False
    try:
        prune = refresh_presets_lookup(conn)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True
    log(format_lookup_prune(prune))


def previous_cycle_started() -> Optional[datetime]:
    """状態ファイルに残っている前のサイクルの開始時刻（このサイクルの開始で上書きする前に読む）。無ければ None。"""
    try:
        v = (read_status() or {}).get("cycle_started_at")
        return datetime.fromisoformat(v) if v else None
    except Exception:
        return None


def run_cycle(conn, cycle_no: int):
    prev_started = previous_cycle_started()
    started = _now()
    write_status(cycle_no=cycle_no, cycle_started_at=started.isoformat(timespec="seconds"), phase="presets_lookup 更新")
    log(f"===== サイクル {cycle_no} 開始 =====")

    # ブランド・カテゴリーの変更をサイクルごとに反映する（旧 daily_check は起動時の1回だけだった）
    conn.run(refresh_presets_lookup_in_transaction)

    run_scrape_step(conn, FETCH_SOLD, "簡易 fetch_sold")
    run_scrape_step(conn, FETCH_ACTIVE, "完全 fetch_active")
    run_scrape_step(conn, FETCH_SOLD, "完全 fetch_sold")
    time.sleep(WAIT_SECONDS)
    run_remaining_step(conn, "完全 check_remaining")

    conn.run(notify_error_jobs, cycle_no, started, prev_started)

    ended = _now()
    write_status(phase="サイクル終了", last_cycle_no=cycle_no, last_cycle_ended_at=ended.isoformat(timespec="seconds"))
    log(f"===== サイクル {cycle_no} 終了（所要 {ended - started}） =====")


# ======================
# メイン
# ======================
def resume_search(conn, status):
    """投入完了後の待機中だけを引継ぎ、検索登録や処理済みフラグの初期化を繰り返さない。"""
    started = datetime.fromisoformat(status["cycle_started_at"])
    phase = status["phase"]
    log(f"[再開] サイクル {status['cycle_no']} {phase} 完了待ちを引継ぎ")
    wait_until_zero(conn, phase, count_pending_jobs)
    if phase == "完全 fetch_active":
        run_scrape_step(conn, FETCH_SOLD, "完全 fetch_sold")
    time.sleep(WAIT_SECONDS)
    run_remaining_step(conn, "完全 check_remaining")
    prev = None
    if LOG_PATH.exists():
        import re
        pattern = re.compile(r"^([0-9-]+ [0-9:]+).*===== サイクル (\d+) 開始 =====")
        with LOG_PATH.open(encoding="utf-8") as lines:
            for line in lines:
                match = pattern.match(line)
                if match and int(match[2]) == status["cycle_no"] - 1:
                    prev = datetime.fromisoformat(match[1])
    conn.run(notify_error_jobs, status["cycle_no"], started, prev)
    ended = _now()
    write_status(phase="サイクル終了", last_cycle_no=status["cycle_no"], last_cycle_ended_at=ended.isoformat(timespec="seconds"))
    log(f"===== サイクル {status['cycle_no']} 終了（所要 {ended - started}） =====")


def main() -> int:
    disable_console_quick_edit()

    others = find_running_scripts(INVENTORY_CONFLICT_SCRIPTS, exclude_pid=os.getpid())
    if others:
        lines = "\n".join(f"  PID {pid} {name}（{started:%m/%d %H:%M} 起動）" for pid, name, started in others)
        log(f"在庫管理（または旧 daily_check）が既に動いているため起動を中止します\n{lines}")
        return 1

    resume = None
    if "--resume-search" in sys.argv:
        resume = read_status() or {}
        if (resume.get("state") != "running" or resume.get("outstanding") is None
                or resume.get("phase") not in ("完全 fetch_active", "完全 fetch_sold")
                or resume.get("pid") != int(sys.argv[sys.argv.index("--resume-search")+1])):
            raise RuntimeError("指定した旧PIDの検索待機中ではありません")
    else:
        STATUS_PATH.unlink(missing_ok=True)
    write_status(state="running", pid=os.getpid(), started_at=_now().isoformat(timespec="seconds"), phase="初期化")
    log(f"=== inventory_loop 開始 PID={os.getpid()} ===")

    conn = ReconnectingConnection()
    conn.autocommit = True
    try:
        cycle_no = resume["cycle_no"] if resume else 1
        while True:
            if resume:
                resume_search(conn, resume)
                resume = None
            else:
                run_cycle(conn, cycle_no)
            # 停止判定はサイクル終了時だけ行う
            if conn.run(should_stop_daily_check):
                break
            cycle_no += 1

        restart = inventory_restart.is_requested()
        write_status(state="stopped", phase="停止", stopped_at=_now().isoformat(timespec="seconds"),
                     stop_reason="mst.control 日次処理停止" + ("（再起動の要求）" if restart else ""))
        log(f"=== inventory_loop 正常終了（停止フラグ、{cycle_no} サイクル完了"
            + ("、再起動の要求あり → 監視タスクが起動し直す" if restart else "") + "） ===")
        if restart:
            # 起動し直すのは監視タスク（inventory_monitor）。すぐ実行させる（失敗しても10分以内に定期実行で拾う）
            inventory_restart.kick_monitor()
            return 0
        send_mail(
            "在庫管理を停止しました（停止フラグ）",
            f"mst.control『日次処理停止』を検知したため、サイクル {cycle_no} の終了後に在庫管理を停止しました。\n"
            "再開する場合は inventory_loop.py を手動で起動してください。\n",
        )
        return 0

    except KeyboardInterrupt:
        write_status(state="stopped", phase="停止", stopped_at=_now().isoformat(timespec="seconds"),
                     stop_reason="Ctrl+C")
        log("=== inventory_loop 手動停止（Ctrl+C） ===")
        return 130

    except Exception as e:
        status = read_status() or {}
        write_status(state="error", stopped_at=_now().isoformat(timespec="seconds"), stop_reason=str(e)[:500])
        detail = str(e) if isinstance(e, StepFailed) else traceback.format_exc()
        log(f"=== inventory_loop 異常終了: {e} ===")
        notified = send_mail(
            "【異常】在庫管理が異常終了しました",
            f"サイクル: {status.get('cycle_no')}\n"
            f"工程: {status.get('phase')}\n"
            f"時刻: {_now():%Y-%m-%d %H:%M:%S}\n\n"
            f"{detail}\n\n"
            "在庫管理は自動では再開しません。原因を確認してから inventory_loop.py を手動で起動してください。\n",
        )
        # 送れなかった場合は inventory_monitor.py が代わりに通知する
        write_status(error_notified=bool(notified))
        return 1

    finally:
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    sys.exit(main())
