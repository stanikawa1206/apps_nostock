# inventory_ebay_manager.py
# -*- coding: utf-8 -*-
import sys
import subprocess
import threading
import time
import logging
from pathlib import Path
from datetime import datetime, timedelta
from datetime import time as clock_time
from zoneinfo import ZoneInfo
import os
import re
import html as html_lib
from urllib.parse import quote

if os.name == "nt":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass


def disable_console_quick_edit():
    """
    このプロセスが接続しているコンソールだけ QuickEdit を無効化する。
    QuickEdit の選択モード中はコンソールへの print がブロックされ、
    daily_check.py 全体が停止する（2026-09-28 22:56 発生）ための対策。
    レジストリは変更しないため、他のコンソールウィンドウには影響しない。
    失敗しても警告を出すだけで、本体の処理は続行する。
    """
    if os.name != "nt":
        return

    try:
        import ctypes
        from ctypes import wintypes

        STD_INPUT_HANDLE = -10
        ENABLE_QUICK_EDIT_MODE = 0x0040
        ENABLE_EXTENDED_FLAGS = 0x0080

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetStdHandle.restype = wintypes.HANDLE
        kernel32.GetStdHandle.argtypes = [wintypes.DWORD]
        kernel32.GetConsoleMode.restype = wintypes.BOOL
        kernel32.GetConsoleMode.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.SetConsoleMode.restype = wintypes.BOOL
        kernel32.SetConsoleMode.argtypes = [wintypes.HANDLE, wintypes.DWORD]

        handle = kernel32.GetStdHandle(wintypes.DWORD(STD_INPUT_HANDLE & 0xFFFFFFFF))
        mode = wintypes.DWORD()
        if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            print(f"⚠️ QuickEdit無効化スキップ: コンソールモード取得失敗 (WinError {ctypes.get_last_error()})")
            return

        new_mode = (mode.value & ~ENABLE_QUICK_EDIT_MODE) | ENABLE_EXTENDED_FLAGS
        if not kernel32.SetConsoleMode(handle, new_mode):
            print(f"⚠️ QuickEdit無効化失敗 (WinError {ctypes.get_last_error()})")
            return

        print("🖱 このコンソールの QuickEdit を無効化しました")
    except Exception as e:
        print(f"⚠️ QuickEdit無効化で例外（処理は続行）: {e}")

# ======================
# utils の読み込み
# ======================
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[2]  # D:/apps_nostock
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from apps.common.utils import active_execute_pcs, request_windows_worker, send_mail, get_sql_server_connection, compute_cost_range_jpy_from_usd_range
from apps.publish import listing_class
import pyodbc

# ======================
# 子スクリプトのreturncode/stdout/stderr記録用トレースログ
# （次回再現時の停止地点特定専用。挙動は一切変更しない）
# ======================
_subprocess_trace_logger = logging.getLogger("daily_check_subprocess_trace")
if not _subprocess_trace_logger.handlers:
    _subprocess_trace_logger.setLevel(logging.DEBUG)
    _subprocess_trace_handler = logging.FileHandler(
        PROJECT_ROOT / "logs" / "daily_check_subprocess.log", encoding="utf-8"
    )
    _subprocess_trace_handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    _subprocess_trace_logger.addHandler(_subprocess_trace_handler)
    _subprocess_trace_logger.propagate = False

# ======================
# 設定
# ======================
PYTHON = sys.executable
BASE_DIR = Path(__file__).resolve().parents[2]  # ← apps_nostock 直下

APPS_INV = BASE_DIR / "apps" / "inventory"
APPS_PUB = BASE_DIR / "apps" / "publish"

FETCH_ACTIVE = APPS_INV / "fetch_active_ebay.py"
FETCH_SOLD       = APPS_INV / "fetch_sold_ebay.py"
CHECK_REMAINING  = APPS_INV / "check_remaining_ebay.py"

# 29日以上経過した古い出品を削除する処理。
# LIMIT時に出品枠を確保する make_listing_space.py とは役割が異なり、
# 「日次の定期清掃」として毎サイクル1回だけ実行する。
DELETE_SCRIPT = APPS_PUB / "delete_ebay_daily.py"

# 出品関連（Active Listing取得・LIMIT監視・出品）は publish_manager.py に一本化。
# daily_check は「1日の流れ全体」を管理するオーケストレーターとして、
# publish_manager を呼び出すだけにする。
PUBLISH_MANAGER_SCRIPT = APPS_PUB / "publish_manager.py"

WAIT_SECONDS = 3

# publish_manager.py 完了待ちのtimeout（秒）。
# publish_manager.py(さらにその子のget_active_listings.py)がtimeout未設定の
# HTTP呼び出しでハングし、daily_check.pyが約11時間停止し続けた事象
# （2026-09-21発生）の再発防止として設定する。
# 過去のdaily_check_subprocess.logから、publish_manager.pyの正常時の所要時間は
# 最長でも約9時間48分（2026-09-13分）だったため、十分な余裕を見て16時間とする。
# fetch_active_ebay.py / fetch_sold_ebay.py / delete_ebay_daily.py 等、他の
# run_script()呼び出しには影響しない（timeout未指定=Noneのまま、無期限待機を維持）。
PUBLISH_MANAGER_TIMEOUT_SECONDS = 16 * 60 * 60

# ======================
# 運用方針: 「在庫管理 → delete_ebay_daily → 出品」を1サイクルとし、これを永久ループで繰り返す。
# 停止するかどうかは SQL Server 側の mst.control テーブル（コントロールマスター）で判定する。
# 1サイクル（1日分）が完了するたびに判定し、在庫管理の各回転終了時には判定しない。
# ======================

# コントロールマスター（mst.control）で日次処理停止フラグを表すキー名
CONTROL_KEY_STOP_DAILY_CHECK = "日次処理停止"

# daily_check.py が動くサーバー（このマシン）のタイムゾーン。
# datetime.now() はこのタイムゾーンのnaive（tzinfo無し）な値を返す前提で扱う。
SERVER_TZ = ZoneInfo("Asia/Tokyo")

# 出品時間の基準となる米国のタイムゾーン（夏時間・冬時間はZoneInfoが自動で考慮する）。
US_TARGET_TZ = ZoneInfo("America/New_York")

# 出品を開始してよい最速時刻（米国東部時間）。
# 「これより早くは出品を開始しない」という制約であり、
# 「この時刻を過ぎたら在庫管理を打ち切って出品へ切り替える」という
# 意味ではない点に注意（在庫管理ループの終了条件には使わない）。
# 夏時間・冬時間はUS_TARGET_TZ経由でZoneInfoが自動で吸収するため、
# ここには「米国現地時計で何時か」だけを設定すればよい。
# ★ 実際の運用時刻に合わせて調整してください（下記は仮の値）。
PUBLISH_START_MIN_TIME_US = clock_time(11, 0)

# 出品を終了させる最遅時刻（米国東部時間）。在庫管理ループを終了する
# 唯一の条件は「もう1回在庫管理を挟むと、この時刻までに出品が
# 終わらなくなること」（can_start_another_inventory_round参照）。
# ★ 実際の運用時刻に合わせて調整してください（下記は仮の値）。
PUBLISH_END_MAX_TIME_US = clock_time(19, 0)

# 在庫管理1回に見込む所要時間。
# ★ 実績に応じて調整してください（下記は仮の値）。
INVENTORY_DURATION = timedelta(hours=5)

# 出品処理（publish_manager.py）の想定所要時間。
# ★ 仮値。
PUBLISH_DURATION = timedelta(hours=3)

############################################
# DEBUG TEMPORARY
############################################
# 在庫管理サイクル判定の動作確認用フラグ。
# True の間は、run_one_cycle() が在庫管理を1回実行した直後に
# 判定結果をメール送信し、そのままプログラムを終了する
# （2サイクル目にもpublish_managerにも進まない）。
#
# 確認が終わったら、このファイル内の
# 「DEBUG TEMPORARY」〜「END DEBUG TEMPORARY」ブロックを
# 両方まとめて削除すれば、通常運用に戻る。
import io
import contextlib

DEBUG_STOP_AFTER_FIRST_INVENTORY = False
############################################
# END DEBUG TEMPORARY
############################################

# ======================
# DB接続断からの再接続
# ======================
# DB_SERVER=sqlserver はこのPC自身のTailscale IPを指しているため、Tailscaleが
# アダプタを再設定すると（2026-10-06 16:10:14〜16:10:40、約26秒）、ローカルの
# SQL Serverへの接続でも 08S01 で全切断され、daily_check.py全体が終了していた。
# SQLSTATE 08xxx（通信・接続エラー）の場合だけ、待機→再接続→その処理単位を
# 最初からやり直す。それ以外のエラーは従来どおりそのまま送出する。
DB_RECONNECT_WAIT_SEC = 10
DB_RECONNECT_MAX_ATTEMPTS = 30  # 10秒×30回 ≒ 5分間つながらなければ諦めて例外を送出
DB_OPERATION_MAX_RETRIES = 5    # 再接続には成功したのに同じ処理が接続エラーを繰り返す場合の上限


def _is_db_connection_error(e: pyodbc.Error) -> bool:
    return bool(e.args) and str(e.args[0]).startswith("08")


class ReconnectingConnection:
    """
    pyodbc接続を保持し、接続断時に張り直せるようにするラッパー。
    cursor()/commit()/rollback()/close()/autocommit は保持中の接続へそのまま委譲するため、
    既存のDBアクセス関数は conn として受け取ってそのまま使える。
    """

    def __init__(self):
        self._conn = get_sql_server_connection()

    @property
    def autocommit(self):
        return self._conn.autocommit

    @autocommit.setter
    def autocommit(self, value):
        self._conn.autocommit = value

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def _reconnect(self):
        # 切断前の autocommit 設定を新しい接続にも引き継ぐ
        # （refresh_presets_and_clear_locks() 実行後は True になっているため）
        autocommit = self._conn.autocommit
        try:
            self._conn.close()
        except pyodbc.Error:
            pass

        for attempt in range(1, DB_RECONNECT_MAX_ATTEMPTS + 1):
            time.sleep(DB_RECONNECT_WAIT_SEC)
            try:
                self._conn = get_sql_server_connection()
                self._conn.autocommit = autocommit
                print(f"✅ DB再接続成功（{attempt}回目）")
                return
            except pyodbc.Error as e:
                if attempt == DB_RECONNECT_MAX_ATTEMPTS:
                    raise
                print(f"⚠️ DB再接続失敗（{attempt}/{DB_RECONNECT_MAX_ATTEMPTS}）: {e}")

    def run(self, func, *args, **kwargs):
        """
        func(self, *args, **kwargs) を実行する。通信・接続エラーで失敗した場合は
        再接続してから func を最初からやり直す（func は再実行しても安全な単位であること）。
        """
        for attempt in range(1, DB_OPERATION_MAX_RETRIES + 1):
            try:
                return func(self, *args, **kwargs)
            except pyodbc.Error as e:
                if not _is_db_connection_error(e) or attempt == DB_OPERATION_MAX_RETRIES:
                    raise
                print(
                    f"⚠️ DB接続エラー（{func.__name__}）: {e}\n"
                    f"   → {DB_RECONNECT_WAIT_SEC}秒ごとに再接続を試みます"
                    f"（処理のやり直し {attempt}/{DB_OPERATION_MAX_RETRIES - 1}）"
                )
                self._reconnect()


# ======================
# 共通関数
# ======================
STDERR_TAIL_BYTES = 16 * 1024  # 異常終了メールに載せるため保持する stderr 末尾の上限


def _tee_stderr(pipe, tail: bytearray):
    """子の stderr をそのまま親のコンソールへ流しつつ、末尾だけ tail に保持する。"""
    while True:
        chunk = pipe.read(4096)
        if not chunk:
            break
        sys.stderr.buffer.write(chunk)
        sys.stderr.buffer.flush()
        tail.extend(chunk)
        del tail[:-STDERR_TAIL_BYTES]


def run_script(
    path: Path,
    timeout: float | None = None,
    capture_stderr: bool = True,
) -> tuple[int, str]:
    """
    戻り値: (returncode, stderr末尾)。capture_stderr=False の場合、stderr末尾は常に ""。
    """
    print(f"\n=== ▶ {path.name} 実行開始 ===")

    # capture_output=Trueにしない: 子スクリプトの標準出力・標準エラーを
    # 親（daily_check.py）のコンソールへそのまま継承させ、実行中の出力を
    # リアルタイムに表示させるため。
    #
    # stderr だけは、異常終了時のメールに traceback を載せるためパイプで受け、
    # _tee_stderr() で親のコンソールへ逐次そのまま流しながら末尾を保持する。
    # ただし子がさらに常駐プロセスを起動する場合（publish_manager.py →
    # publish_ebay.py）は、そのプロセスがパイプを引き継いで子の終了後も
    # 書き込み続けるため、capture_stderr=False で従来どおり継承させること。
    #
    # timeout はデフォルトNone（＝従来どおり無期限待機）。呼び出し元が明示的に
    # timeoutを渡した場合のみ有効になるため、他のrun_script()呼び出しの挙動は
    # 変更しない。publish_manager.py がtimeout未設定のHTTP呼び出しでハングし、
    # daily_check.py全体が約11時間停止し続けた事象（2026-09-21発生）の
    # 再発防止として、publish_manager.py呼び出し側でのみtimeoutを指定している。
    stderr_tail = bytearray()
    try:
        if capture_stderr:
            # subprocess.run() と同じく、timeout超過時は直接の子をkillしてから送出する
            with subprocess.Popen(
                [PYTHON, str(path)],
                cwd=str(BASE_DIR),
                env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                stderr=subprocess.PIPE,
                bufsize=0,
            ) as proc:
                reader = threading.Thread(
                    target=_tee_stderr, args=(proc.stderr, stderr_tail), daemon=True
                )
                reader.start()
                try:
                    returncode = proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
                finally:
                    reader.join()
        else:
            result = subprocess.run(
                [PYTHON, str(path)],
                cwd=str(BASE_DIR),
                env={**os.environ, "PYTHONIOENCODING": "utf-8"},
                timeout=timeout,
            )
            returncode = result.returncode
    except subprocess.TimeoutExpired:
        # subprocess.run()はtimeout超過時に直接の子プロセス（path本体）を
        # 自動的にkillして待機してから例外を送出する（孫プロセス以下の後始末は
        # 各スクリプト自身の責務。publish_manager.py側は別途対応済み）。
        # -1 は他のreturncodeと衝突しないtimeout専用の番兵値。
        returncode = -1
        print(f"=== ⏱ {path.name} タイムアウト（{timeout}秒）のため強制終了しました ===")

    # 次回再現時に停止地点を特定できるよう、returncodeをファイルへ記録する
    _subprocess_trace_logger.debug(f"[run_script] script={path.name} returncode={returncode}")

    if returncode == 0:
        print(f"=== ✅ {path.name} 正常終了 ===")
    elif returncode == -1:
        pass  # 上でタイムアウトの旨は既に表示済み
    else:
        print(f"=== ❌ {path.name} 異常終了（returncode={returncode}） ===")

    return returncode, stderr_tail.decode("utf-8", errors="replace")


STDERR_MAIL_TAIL_LINES = 40


def format_child_error(stderr_text: str) -> str:
    """
    子プロセスの stderr 末尾から、異常終了メール用の原因情報を整形する。
    traceback があれば最後の例外の種類・メッセージ・発生箇所を抜き出す。
    """
    if not stderr_text.strip():
        return "【子プロセスのエラー情報】\n（stderr 出力なし）\n"
    lines = stderr_text.replace("\r\n", "\n").rstrip("\n").split("\n")

    out = ["【子プロセスのエラー情報】"]

    tb_start = max((i for i, l in enumerate(lines) if l.startswith("Traceback (most recent call last)")), default=None)
    if tb_start is not None:
        tb = lines[tb_start:]
        # 例外行: traceback 内で最後のインデントなしの行
        exc_line = next((l for l in reversed(tb[1:]) if l and not l[0].isspace()), "")
        exc_type, _, exc_msg = exc_line.partition(": ")
        out.append(f"エラーの種類: {exc_type}")
        out.append(f"エラーメッセージ: {exc_msg}")

        frames = [i for i, l in enumerate(tb) if re.match(r'\s+File ".*", line \d+', l)]
        # 最後のフレームがライブラリ内部の場合は、プロジェクト内で最後に通ったフレームも併記する
        project_frames = [i for i in frames if str(BASE_DIR).lower() in tb[i].lower()]
        labeled = []
        if frames:
            labeled.append(("発生箇所", frames[-1]))
        if project_frames and project_frames[-1] != frames[-1]:
            labeled.append(("発生箇所(プロジェクト内)", project_frames[-1]))
        for label, idx in labeled:
            out.append(f"{label}: {tb[idx].strip()}")
            if idx + 1 < len(tb) and not re.match(r'\s+File "', tb[idx + 1]):
                code_line = tb[idx + 1].strip()
                if code_line and code_line != exc_line:
                    out.append(f"    {code_line}")

    out.append("")
    out.append(f"--- stderr 末尾（最大{STDERR_MAIL_TAIL_LINES}行） ---")
    out.extend(lines[-STDERR_MAIL_TAIL_LINES:])
    return "\n".join(out) + "\n"


def format_trx_listings_count_by_account(conn) -> str:
    """
    trx.listings の account 別件数をメール本文に載せるための整形文字列
    """
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT account, COUNT(*) AS cnt
            FROM trx.listings
            WHERE is_deleted = 0
            GROUP BY account
            ORDER BY account
            """
        )
        rows = cur.fetchall()

        lines = ["【trx.listings 件数（account別）】"]
        for r in rows:
            # r[0]=account, r[1]=cnt
            lines.append(f"- {r[0]}: {r[1]}")
        return "\n".join(lines) + "\n"
    except Exception as e:
        return f"【trx.listings 件数（account別）】取得失敗: {e}\n"


def format_duration_hms(elapsed: timedelta) -> str:
    """timedeltaを「○時間○分○秒」の形式に整形する（メール本文向け）。"""
    total_seconds = int(elapsed.total_seconds())
    minutes, seconds = divmod(total_seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}時間{minutes}分{seconds}秒"


def build_publish_manager_account_summary(conn) -> str:
    """
    publish_manager完了メール用に、各アカウントの区分（非Collectibles / Collectibles）ごとの終了理由・当日出品件数・
    本日LIMIT対応が発生した件数をまとめた文字列を作る。

    「LIMITになった回数」は正確な履歴カウンタがどこにも存在しないため、
    本日 delete_reason='定期削除(watch0)'（make_listing_space.pyによる削除）が
    発生したアカウント数を、LIMIT対応が発生した回数の代替指標として使う
    （1アカウントが同日中に複数回LIMITになった場合も1件として数える点に注意）。
    """
    try:
        return format_publish_manager_account_text(collect_publish_manager_account_status(conn))
    except Exception as e:
        return f"【アカウント別状況】取得失敗: {e}\n"


def collect_publish_manager_account_status(conn) -> dict:
    """
    完了メール（テキスト版・HTML版）に載せるアカウント別の状況を DB から読む（例外はそのまま投げる）。

    rows: [{"account", "close", "target", "posted", "close_c", "target_c", "posted_c", "close_detail"}]
    """
    cur = conn.cursor()

    # 区分（非Collectibles / Collectibles）ごとの終了理由・目標・当日の出品数（2026-11-17）
    cur.execute(f"""
        SELECT A.account, A.close_reason, A.post_target, A.close_detail,
               A.close_reason_collectibles, A.post_target_collectibles,
               {listing_class.today_count_sql('A.account', listing_class.NON_COLLECTIBLES)} AS posted,
               {listing_class.today_count_sql('A.account', listing_class.COLLECTIBLES)} AS posted_collectibles
        FROM mst.ebay_accounts A
        WHERE ISNULL(A.is_excluded, 0) = 0
        ORDER BY A.account
    """)
    rows = [
        {"account": r[0], "close": r[1], "target": r[2], "close_detail": r[3],
         "close_c": r[4], "target_c": r[5], "posted": r[6], "posted_c": r[7]}
        for r in cur.fetchall()
    ]

    cur.execute("""
        SELECT COUNT(DISTINCT account)
        FROM trx.listings
        WHERE is_deleted = 1
          AND delete_reason = N'定期削除(watch0)'
          AND CAST(deleted_at AS DATE) = CAST(GETDATE() AS DATE)
    """)
    limit_handled_accounts = cur.fetchone()[0]

    return {"rows": rows, "limit_handled_accounts": limit_handled_accounts}


def _status_lists(st: dict):
    rows = st["rows"]
    # BLOCKED = eBayの新規出品制限（25019。制限名・日数を問わない）で当日の出品を終えたアカウント（両区分に書かれる）
    blocked = [(r["account"], r["close_detail"]) for r in rows if "BLOCKED" in (r["close"], r["close_c"])]
    # NO_SPACE = 出品金額の上限に達し、LIMIT 対応で終了できる出品（出品から20日以上・watchers=0）も無かった（2026-11-18）
    no_space = [r["account"] for r in rows if listing_class.NO_SPACE in (r["close"], r["close_c"])]
    limit_now_count = sum(1 for r in rows if "LIMIT" in (r["close"], r["close_c"]))
    return blocked, no_space, limit_now_count


def _posted_totals(rows) -> tuple[int, int]:
    """(通常の出品合計, Collectibles の出品合計)"""
    return sum(r["posted"] or 0 for r in rows), sum(r["posted_c"] or 0 for r in rows)


LIMIT_HANDLED_LABEL = "本日LIMIT対応(出品枠確保)が発生したアカウント数"
LIMIT_HANDLED_NOTE = "（同日に複数回LIMITになったアカウントも1件として数える簡易指標）"
LIMIT_NOW_LABEL = "現在LIMIT中のアカウント数（正常終了なら0のはず）"
NO_SPACE_NOTE = ("eBay の出品金額の上限に達し、終了できる出品（出品から20日以上・ウォッチャー0）がありませんでした。"
                 "翌日の出品で通常どおり再開します。")
BLOCKED_NOTE = "My eBay のメッセージで違反内容を確認してください。翌日の出品で自動的に再判定します。"


def format_publish_manager_account_text(st: dict) -> str:
    """完了メールのテキスト版（従来の1行形式。末尾の LIMIT 件数の前に全アカウントの出品合計を加えた）。"""
    rows = st["rows"]
    blocked, no_space, limit_now_count = _status_lists(st)

    lines = []
    if blocked:
        lines.append("【⛔ eBayの新規出品制限で当日の出品を終了したアカウント】")
        for account, close_detail in blocked:
            lines.append(f"- {account}: {close_detail or '(エラー内容の記録なし)'}")
        lines.append(f"  → {BLOCKED_NOTE}")
        lines.append("")

    if no_space:
        lines.append("【⚠ 出品枠不足（NO_SPACE）で当日の出品を終了したアカウント】")
        lines.append("- " + "、".join(no_space))
        lines.append(f"  → {NO_SPACE_NOTE}")
        lines.append("")

    lines.append("【アカウント別状況】")
    for r in rows:
        lines.append(
            f"- {r['account']}: close_reason={r['close'] or 'NULL'} "
            f"/ 本日出品={r['posted']}件 / post_target={r['target']}"
            f"  ｜ Collectibles: close_reason={r['close_c'] or 'NULL'} / 本日出品={r['posted_c']}件 / post_target={r['target_c']}"
        )

    total_n, total_c = _posted_totals(rows)
    lines.append("")
    lines.append(f"全アカウントの出品合計: {total_n + total_c}件（通常 {total_n}件 / Collectibles {total_c}件）")
    lines.append("")
    lines.append(f"{LIMIT_HANDLED_LABEL}: {st['limit_handled_accounts']}{LIMIT_HANDLED_NOTE}")
    lines.append(f"{LIMIT_NOW_LABEL}: {limit_now_count}")

    return "\n".join(lines) + "\n"


# HTML 版の表（Gmail 等で崩れにくいよう、table の属性とインライン style だけで組む）
_TD = "border:1px solid #999999;padding:4px 8px;"
_TH = _TD + "background:#eeeeee;font-weight:bold;text-align:center;white-space:nowrap;"
_NUM = _TD + "text-align:right;white-space:nowrap;"
_ATTENTION_REASONS = ("LIMIT", "BLOCKED", listing_class.NO_SPACE)


def _html_reason(reason) -> str:
    """出品数の下に小さく出す終了理由（未終了は「未終了」、LIMIT・BLOCKED・NO_SPACE は赤）。"""
    if not reason:
        return '<br><span style="font-size:11px;color:#888888;">未終了</span>'
    color = "#cc0000" if reason in _ATTENTION_REASONS else "#555555"
    return f'<br><span style="font-size:11px;color:{color};">{html_lib.escape(str(reason))}</span>'


def _html_num(value) -> str:
    return "-" if value is None else html_lib.escape(str(value))


def format_publish_manager_account_html(st: dict) -> str:
    """完了メールの HTML 版のアカウント別状況（アカウント×6列の表と合計）。"""
    rows = st["rows"]
    blocked, no_space, limit_now_count = _status_lists(st)
    esc = html_lib.escape
    parts = []

    if blocked:
        parts.append('<p style="margin:12px 0 4px;font-weight:bold;color:#cc0000;">'
                     '⛔ eBayの新規出品制限で当日の出品を終了したアカウント</p><ul style="margin:0;">')
        for account, close_detail in blocked:
            parts.append(f"<li>{esc(str(account))}: {esc(str(close_detail or '(エラー内容の記録なし)'))}</li>")
        parts.append(f'</ul><p style="margin:4px 0;">→ {esc(BLOCKED_NOTE)}</p>')

    if no_space:
        parts.append('<p style="margin:12px 0 4px;font-weight:bold;color:#cc0000;">'
                     '⚠ 出品枠不足（NO_SPACE）で当日の出品を終了したアカウント</p>')
        parts.append(f'<p style="margin:0;">{esc("、".join(no_space))}</p>')
        parts.append(f'<p style="margin:4px 0;">→ {esc(NO_SPACE_NOTE)}</p>')

    parts.append('<p style="margin:12px 0 4px;font-weight:bold;">【アカウント別状況】</p>')
    parts.append('<table border="1" cellpadding="4" cellspacing="0" '
                 'style="border-collapse:collapse;border:1px solid #999999;font-size:13px;">')
    parts.append("<tr>" + "".join(
        f'<th style="{_TH}">{h}</th>'
        for h in ("アカウント", "通常出品数", "通常目標", "Collectibles出品数", "Collectibles目標", "合計出品数")
    ) + "</tr>")
    for r in rows:
        total = (r["posted"] or 0) + (r["posted_c"] or 0)
        parts.append(
            "<tr>"
            f'<td style="{_TD}white-space:nowrap;">{esc(str(r["account"]))}</td>'
            f'<td style="{_NUM}">{_html_num(r["posted"])}{_html_reason(r["close"])}</td>'
            f'<td style="{_NUM}">{_html_num(r["target"])}</td>'
            f'<td style="{_NUM}">{_html_num(r["posted_c"])}{_html_reason(r["close_c"])}</td>'
            f'<td style="{_NUM}">{_html_num(r["target_c"])}</td>'
            f'<td style="{_NUM}font-weight:bold;">{total}</td>'
            "</tr>"
        )
    total_n, total_c = _posted_totals(rows)
    target_n = sum(r["target"] or 0 for r in rows)
    target_c = sum(r["target_c"] or 0 for r in rows)
    sum_style = _NUM + "background:#eeeeee;"
    parts.append(
        "<tr>"
        f'<td style="{_TH}">合計</td>'
        f'<td style="{sum_style}font-weight:bold;">{total_n}</td>'
        f'<td style="{sum_style}">{target_n}</td>'
        f'<td style="{sum_style}font-weight:bold;">{total_c}</td>'
        f'<td style="{sum_style}">{target_c}</td>'
        f'<td style="{sum_style}font-weight:bold;">{total_n + total_c}</td>'
        "</tr>"
    )
    parts.append("</table>")
    parts.append(f'<p style="margin:8px 0;font-weight:bold;">全アカウントの出品合計: {total_n + total_c}件'
                 f"（通常 {total_n}件 / Collectibles {total_c}件）</p>")
    parts.append(f'<p style="margin:12px 0 2px;">{esc(LIMIT_HANDLED_LABEL)}: {st["limit_handled_accounts"]}'
                 f'<span style="font-size:11px;color:#555555;">{esc(LIMIT_HANDLED_NOTE)}</span></p>')
    parts.append(f'<p style="margin:2px 0;">{esc(LIMIT_NOW_LABEL)}: {limit_now_count}</p>')
    return "\n".join(parts)


def build_publish_manager_mail(conn, header: list[tuple[str, str]]) -> tuple[str, str]:
    """
    publish_manager 完了メールの (テキスト本文, HTML本文) を作る（2026-11-21）。
    header は冒頭に並べる (項目名, 値)（結果・開始時刻・終了時刻・処理時間・returncode）。
    アカウント別状況が読めなかった場合も、冒頭とエラー内容だけのメールにする（従来どおり）。
    """
    esc = html_lib.escape
    text_head = "publish_manager.py 完了通知\n\n" + "".join(f"{k}: {v}\n" for k, v in header) + "\n"
    html_head = (
        '<p style="margin:0 0 8px;font-weight:bold;">publish_manager.py 完了通知</p>'
        '<table cellpadding="2" cellspacing="0" style="border-collapse:collapse;font-size:13px;">'
        + "".join(f'<tr><td style="padding:2px 12px 2px 0;">{esc(str(k))}</td>'
                  f'<td style="padding:2px 0;">{esc(str(v))}</td></tr>'
                  for k, v in header)
        + "</table>"
    )
    try:
        st = collect_publish_manager_account_status(conn)
        text_body = format_publish_manager_account_text(st)
        html_body = format_publish_manager_account_html(st)
    except Exception as e:
        text_body = f"【アカウント別状況】取得失敗: {e}\n"
        html_body = f'<p style="color:#cc0000;">【アカウント別状況】取得失敗: {esc(str(e))}</p>'
    html_doc = (
        '<!DOCTYPE html><html><head><meta charset="utf-8"></head>'
        '<body style="font-family:Arial,Meiryo,sans-serif;font-size:13px;color:#222222;">'
        f"{html_head}\n{html_body}</body></html>"
    )
    return text_head + text_body, html_doc


def send_script_mail(
    script: Path,
    start: datetime,
    end: datetime,
    code: int,
    round_no: int | None = None,
    extra_body: str = "",
    warn_continue: bool = False,
    conn=None,  # ★追加
):
    """各スクリプトごとのメール送信用ヘルパー"""
    elapsed = end - start
    round_info = f"（{round_no}回転目）" if round_no is not None else ""

    if code == 0:
        mark = "✅"
        status = "正常終了"
    else:
        mark = "⚠️" if warn_continue else "❌"
        status = "エラー"

    subject = f"{mark} {script.name} {round_info} {status}"

    round_line = f"回転番号: {round_no}\n" if round_no is not None else ""

    body = (
        f"スクリプト: {script.name}\n"
        f"{round_line}"
        f"開始時刻: {start}\n"
        f"終了時刻: {end}\n"
        f"処理時間: {elapsed}\n"
    )

    if warn_continue:
        body += "\n※ エラーが発生しましたが、在庫処理は続行しました。\n"

    if extra_body:
        body += "\n" + extra_body

    # ★追加：trx.listings 件数（account別）
    if conn is not None:
        body += "\n" + format_trx_listings_count_by_account(conn)

    send_mail(subject, body)

# 分割中の親・保存中の子も待つ。旧版の打ち切り済み manual ジョブは除外する。
YS_RUNNING_SQL = """
(status = 'running' AND job_kind = 'fetch_active_ebay'
 AND JSON_VALUE(CASE WHEN ISJSON(job_payload) = 1 THEN job_payload END, '$.ys_distributed') = '1')
"""


def wait_until_no_pending(conn, phase_name="active"):
    print(f"⏳ {phase_name}: pending が 0 になるのを待機中…")
    cur = conn.cursor()

    while True:
        cur.execute(f"""
            SELECT COUNT(*)
            FROM trx.scrape_job
            WHERE status = 'pending' OR {YS_RUNNING_SQL}
        """)
        pending = cur.fetchone()[0]

        if pending == 0:
            print(f"✅ {phase_name}: pending 消滅")
            return

        print(f"… pending={pending} 件")
        time.sleep(30)

def launch_remaining_workers():

    import socket
    for pc, os_type, host in active_execute_pcs():
        if pc.casefold() == socket.gethostname().casefold():
            local_cmd = (
                'start "LOCAL_CHECK" '
                '/d "D:\\apps_nostock\\apps\\inventory" '
                'check_remaining_ebay.bat'
            )
            subprocess.Popen(local_cmd, shell=True)
            continue
        if os_type == "windows":
            request_windows_worker(pc, "remaining")
            continue
        if os_type != "linux" or not host:
            print(f"[WORKER SKIP] {pc}: invalid os_type/connect_host", flush=True)
            continue
        subprocess.Popen(
            [
                "ssh",
                "-tt",
                f"root@{host}",
                (
                    "cd /opt/apps_nostock && "
                    "git pull && "
                    "cd /opt/apps_nostock/apps/inventory && "
                    "chmod +x check_remaining_ebay.sh && "
                    "./check_remaining_ebay.sh"
                ),
            ],
            creationflags=subprocess.CREATE_NO_WINDOW,
        )

    print("remaining worker の起動依頼を完了しました")

def refresh_presets_and_clear_locks(conn):
    """
    前日の残りなどの processing_at / processing_by を一括クリア
    """
    print("--- [MAINTENANCE] Start Clearing Locks ---")

    sql = "UPDATE trx.vendor_item SET processing_by = NULL, processing_at = NULL WHERE processing_at IS NOT NULL;"

    try:
        conn.autocommit = False
        with conn.cursor() as cur:
            print(f"  Executing: {sql[:50]}...")
            cur.execute(sql)

            conn.commit()
            print("--- [MAINTENANCE] Successfully cleared all locks. ---")

    except Exception as e:
        conn.rollback()
        print(f"--- [ERROR] Lock clear failed. Rolled back. Detail: {e} ---")
        raise
    finally:
        conn.autocommit = True

from apps.inventory import rakuma_lane as lane, source_methods as sm

def reset_remaining_flags(conn):
    """
    remaining フェーズ開始前に
    通常側のチェック用フラグだけをクリアする
    """
    print("🧹 remaining_check フラグ（by/lock/at）を通常対象のみクリア")
    cur = conn.cursor()
    cur.execute(f"""
        UPDATE v
        SET remaining_check_by   = NULL,
            remaining_check_lock = NULL,
            remaining_check_at   = NULL
        FROM trx.vendor_item v
        WHERE {lane.NORMAL} AND (remaining_check_by IS NOT NULL
            OR remaining_check_lock IS NOT NULL
            OR remaining_check_at IS NOT NULL)
    """)
    conn.commit()
    print("✅ remaining フラグ初期化完了")

DEADLOCK_RETRY_MAX = 5
DEADLOCK_RETRY_WAIT_SEC = 5


def _fetch_count_with_deadlock_retry(cur, sql):
    """
    SELECT COUNT(*) を実行して件数を返す。
    SQL Server error 1205（デッドロックの犠牲）の場合のみ、待機して同じSQLを再実行する。
    上限回数を超えた場合、および1205以外のエラーはそのまま送出する。
    """
    for attempt in range(1, DEADLOCK_RETRY_MAX + 1):
        try:
            cur.execute(sql)
            return cur.fetchone()[0]
        except pyodbc.Error as e:
            is_deadlock = bool(e.args) and e.args[0] == "40001" and "(1205)" in str(e)
            if not is_deadlock or attempt == DEADLOCK_RETRY_MAX:
                raise
            print(f"⚠️ デッドロック(1205)検知 → {DEADLOCK_RETRY_WAIT_SEC}秒後にリトライ ({attempt}/{DEADLOCK_RETRY_MAX - 1})")
            time.sleep(DEADLOCK_RETRY_WAIT_SEC)


def notify_no_preset_listings(conn):
    """
    mst.presets_lookup に存在しない preset を持つ既存eBay出品（is_deleted=0）を集計し、
    1件以上あれば1通のメールにまとめて通知する。

    check_remaining は presetなしの出品も在庫チェックだけは続ける（価格改定はしない）。
    ブランド無効化等が意図的なら既存出品の終了を、誤りなら preset の復旧を判断するための通知。
    ブランドは preset 名の先頭が brand_name_ja と一致するもの（最長一致）から推定する。
    戻り値: presetなし出品の件数
    """
    cur = conn.cursor()
    rows = cur.execute("""
        SELECT
            ISNULL(v.preset, N'(NULL)') AS preset,
            l.account,
            b.brand_id,
            b.brand_name_ja,
            b.is_active,
            COUNT(*) AS cnt
        FROM trx.listings AS l
        INNER JOIN trx.vendor_item AS v
            ON v.vendor_name = l.vendor_name
           AND v.vendor_item_id = l.vendor_item_id
        LEFT JOIN mst.presets_lookup AS p
            ON p.preset = v.preset
        OUTER APPLY (
            SELECT TOP (1) pb.brand_id, pb.brand_name_ja, pb.is_active
            FROM mst.presets_brand AS pb
            WHERE v.preset LIKE pb.brand_name_ja + N'%'
            ORDER BY LEN(pb.brand_name_ja) DESC
        ) AS b
        WHERE l.is_deleted = 0
          AND p.preset IS NULL
        GROUP BY v.preset, l.account, b.brand_id, b.brand_name_ja, b.is_active
        ORDER BY cnt DESC
    """).fetchall()

    total = sum(r.cnt for r in rows)
    print(f"🔎 presetなしの既存eBay出品: {total} 件")
    if total == 0:
        return 0

    by_preset, by_brand, by_account = {}, {}, {}
    for r in rows:
        by_preset[r.preset] = by_preset.get(r.preset, 0) + r.cnt
        brand_key = (
            f"{r.brand_name_ja}（brand_id={r.brand_id}, is_active={int(r.is_active)}）"
            if r.brand_id is not None else "（ブランド特定不可）"
        )
        by_brand[brand_key] = by_brand.get(brand_key, 0) + r.cnt
        by_account[r.account] = by_account.get(r.account, 0) + r.cnt

    def fmt(d):
        return "\n".join(f"  {k}: {v} 件" for k, v in sorted(d.items(), key=lambda kv: -kv[1]))

    body = (
        f"mst.presets_lookup に存在しない preset の既存eBay出品が {total} 件あります。\n"
        "在庫チェック（売り切れ等の削除）は継続していますが、価格改定は行っていません。\n"
        "ブランド/presetの停止が意図的なら既存出品の扱いを、誤りなら preset の復旧を判断してください。\n\n"
        f"■ ブランド別\n{fmt(by_brand)}\n\n"
        f"■ アカウント別\n{fmt(by_account)}\n\n"
        f"■ preset別\n{fmt(by_preset)}\n"
    )
    print(body)
    if send_mail(f"【要確認】presetなしの既存eBay出品 {total}件", body):
        print("📧 presetなし出品の通知メール送信成功")
    else:
        print("❌ presetなし出品の通知メール送信失敗")
    return total


# 在庫チェックの判定不可のメール（2026-11-27）。1サイクルだけの判定不可はメールせず（ログ・異常明細には残る）、
# 同じ商品が次のサイクルでも判定不可（明細 trx.inventory_ops_issue の回数が2以上）の時だけ通知する。
# 回数は在庫チェックのサイクル単位（取得の中の retry・後回しの再取得は数えない）。続く場合は同じ商品を24時間に1回だけ再通知する。
# 明細は、その後に検索・在庫チェックで状態を確かめた時か eBay で終了した時に解決になり、回数は数え直しになる
# （ops_stats.UNDETERMINED_RECHECKED_SQL）。
UNDETERMINED_NOTIFY_MIN_CYCLES = 2
UNDETERMINED_RENOTIFY_HOURS = 24

SQL_UNDETERMINED_THIS_ROUND = """
SELECT i.issue_id, i.vendor_name, i.vendor_item_id, i.account, i.listing_id, i.cause,
       i.first_at, i.last_at, i.occurrences, i.notified_at
  FROM trx.inventory_ops_issue AS i
 WHERE i.issue_kind = N'判定不可'
   AND i.resolved_at IS NULL
   AND i.last_at >= ?
   AND EXISTS (SELECT 1 FROM trx.listings AS l
                WHERE l.vendor_name = i.vendor_name AND l.vendor_item_id = i.vendor_item_id AND l.is_deleted = 0)
 ORDER BY i.vendor_name, i.account, i.last_at
"""


def undetermined_vendor_url(vendor_name, vendor_item_id):
    """
    判定不可メールの仕入元商品 URL（vendor_name で切り替え）。
    2026-12-16: 以前は SQL の CASE に Yahoo!ショッピングが無く、メルカリの URL になっていた
    （例: j-field_263n8200-bk-f → https://jp.mercari.com/item/j-field_263n8200-bk-f）。
    Yahoo!ショッピングは fetch_orders_ebay._build_vendor_url と同じ規則（SKU は「ストアID_商品コード」。
    最初の _ だけで分け、商品コード内の _ は残す）。仕入先が分からない時はメルカリの URL にしない。
    """
    sku = (vendor_item_id or "").strip()
    if not sku:
        return "（商品IDなし）"
    if vendor_name == "Yahoo!ショッピング":
        store, _, code = sku.partition("_")
        if not store or not code or store in (".", "..") or "/" in store or "/" in code:
            return f"（URLを作れない商品ID: {sku}）"
        return f"https://store.shopping.yahoo.co.jp/{quote(store, safe='')}/{quote(code, safe='')}.html"
    if vendor_name == "ラクマ":
        return f"https://item.fril.jp/{sku}"
    if vendor_name == "ＰａｙＰａｙフリマ":
        return f"https://paypayfleamarket.yahoo.co.jp/item/{sku}"
    if vendor_name == "メルカリshops":
        return f"https://jp.mercari.com/shops/product/{sku}"
    if vendor_name == "メルカリ":
        return f"https://jp.mercari.com/item/{sku}"
    return f"（仕入先 {vendor_name} の URL 不明: {sku}）"


# 2026-12-17: Yahoo!ショッピングの納期不明と同じストアの休止は、check_remaining が後回しの再取得（同じサイクルの
# RETRY_WAIT_SEC 秒以上あと）でも同じ原因の時に既存の終了処理へ渡すので、判定不可のメールは送らない。
# 過去の未解決の明細（原因「YS 納期不明」「YS HTTP 302 リダイレクト Location=/<店>/suspend.html」）も送らない。
# 納期を確認できない（表示を解析できない等）・通信失敗・489・5xx・その他の転送は従来どおり送る。
UNDETERMINED_NO_MAIL_YS_RE = re.compile(
    r"^YS (?:納期不明|ストア休止)|^YS HTTP 30[12378] リダイレクト Location=\S*/suspend\.html(?:$|\s)")


def undetermined_mail_excluded(vendor_name, cause):
    return vendor_name == "Yahoo!ショッピング" and bool(UNDETERMINED_NO_MAIL_YS_RE.match(cause or ""))


def undetermined_due(rows, now):
    """(通知する行, 1回目のため通知しない行, 再通知の間隔内のため通知しない行)"""
    due, first, waiting = [], [], []
    for r in rows:
        if (r.occurrences or 0) < UNDETERMINED_NOTIFY_MIN_CYCLES:
            first.append(r)
        elif r.notified_at and now - r.notified_at < timedelta(hours=UNDETERMINED_RENOTIFY_HOURS):
            waiting.append(r)
        else:
            due.append(r)
    return due, first, waiting


def notify_undetermined_remaining(conn, rem_start):
    """
    今回の remaining（rem_start 以降）で「判定不可」になった出品中の商品のうち、前のサイクルから続けて
    判定不可の商品（UNDETERMINED_NOTIFY_MIN_CYCLES サイクル以上連続）を1通のメールにまとめて通知する。
    1サイクルだけの判定不可はメールしない。同じ商品の再通知は UNDETERMINED_RENOTIFY_HOURS 時間に1回。

    判定不可の商品は出品を維持し、次回の在庫管理で再確認される（check_remaining_ebay.py 参照）。
    戻り値: 今回の判定不可の件数（通知しないものを含む）
    """
    cur = conn.cursor()
    rows = cur.execute(SQL_UNDETERMINED_THIS_ROUND, rem_start).fetchall()
    conn.commit()
    total = len(rows)
    no_mail = [r for r in rows if undetermined_mail_excluded(r.vendor_name, r.cause)]
    rows = [r for r in rows if not undetermined_mail_excluded(r.vendor_name, r.cause)]
    due, first, waiting = undetermined_due(rows, datetime.now())
    print(f"🔎 在庫チェックの判定不可（出品維持）: {total} 件（連続で通知 {len(due)} / 1回目のため通知しない {len(first)}"
          f" / {UNDETERMINED_RENOTIFY_HOURS}時間以内に通知済み {len(waiting)}"
          f" / YS 納期不明・ストア休止のため通知しない {len(no_mail)}）")
    for r in no_mail:
        print(f"   通知しない（YS 納期不明・ストア休止）: {r.account} | eBay {r.listing_id} | {r.vendor_item_id} | {r.cause}")
    for r in first:
        print(f"   1回目（通知しない）: {r.vendor_name} | {r.account} | eBay {r.listing_id} | {r.vendor_item_id} | {r.cause}")
    if not due:
        return total

    lines = [
        f"{r.vendor_name} | {r.account} | eBay https://www.ebay.com/itm/{r.listing_id} | "
        f"仕入元 {undetermined_vendor_url(r.vendor_name, r.vendor_item_id)} | "
        f"連続 {r.occurrences}回（初回 {r.first_at:%m/%d %H:%M}・今回 {r.last_at:%m/%d %H:%M}） | 原因 {(r.cause or '')[:100]}"
        for r in due
    ]
    body = (
        f"在庫チェックで仕入元の状態を判定できない状態が、{UNDETERMINED_NOTIFY_MIN_CYCLES}サイクル以上続いている"
        f"eBay出品が {len(due)} 件あります（{rem_start:%Y-%m-%d %H:%M} 開始の在庫チェック）。\n"
        "出品は維持しています（削除・価格改定はしていません）。次回の在庫チェックで再確認します。\n"
        "仕入元ページを確認してください（購入できない状態のまま判定できていない可能性があります）。\n"
        f"1サイクルだけの判定不可はメールしません。同じ商品は{UNDETERMINED_RENOTIFY_HOURS}時間に1回だけ再通知します。\n\n"
        "仕入元 | eBayアカウント | eBay出品 | 仕入元商品 | 連続回数 | 原因\n"
        + "\n".join(lines) + "\n\n明細: trx.inventory_ops_issue（issue_kind=判定不可・resolved_at IS NULL）\n"
    )
    print(body)
    if send_mail(f"【要確認】在庫チェックの判定不可が続いている商品 {len(due)}件", body):
        print("📧 判定不可の通知メール送信成功")
        ids = ", ".join(str(int(r.issue_id)) for r in due)
        cur.execute(f"UPDATE trx.inventory_ops_issue SET notified_at = SYSDATETIME() WHERE issue_id IN ({ids})")
        conn.commit()
    else:
        print("❌ 判定不可の通知メール送信失敗")
    return total


def wait_until_remaining_exhausted(conn):
    """
    remaining 対象がなくなるまで待機
    ＋ 処理件数を返す

    presets_lookup の有無では絞らないこと。check_remaining_ebay.py の
    pull_remaining_targets() は presetなしの出品も取得するため、ここで数えた行は必ず処理される。
    """

    print("⏳ remaining 対象がなくなるのを待機中…")

    sql = f"""
        SELECT COUNT(*)
        FROM trx.vendor_item AS v
        INNER JOIN trx.listings AS l
            ON v.vendor_name = l.vendor_name
           AND v.vendor_item_id = l.vendor_item_id
        JOIN {sm.sql(sm.STOCK)} methods ON methods.source_name=v.vendor_name AND methods.method_id<>0
        WHERE l.is_deleted = 0
          AND {lane.NORMAL}
          AND (v.status IS NULL OR LTRIM(RTRIM(v.status)) = N'')
          AND v.remaining_check_at IS NULL
          AND (
                v.remaining_check_lock IS NULL
             OR v.remaining_check_lock < DATEADD(MINUTE, -15, SYSDATETIME())
          )
    """

    # 関数全体ではなく件数取得1回ごとに再接続・再実行する
    # （関数ごとやり直すと初期件数＝処理件数が取り直されてしまうため）
    def fetch_count(c):
        return _fetch_count_with_deadlock_retry(c.cursor(), sql)

    # ★ 初期件数
    initial_cnt = conn.run(fetch_count)

    while True:
        cnt = conn.run(fetch_count)

        if cnt == 0:
            print("✅ remaining 対象消滅")
            break

        print(f"… 待機中: 残り約 {cnt} 件")
        time.sleep(30)

    # ★ 処理件数 = 初期件数
    return initial_cnt
def load_lookup_sources(cur):
    """refresh_presets_lookup が使うマスター・既存出品を読み込む（build_presets_lookup に渡す）。"""
    def q(sql):
        return cur.execute(sql).fetchall()

    return {
        "vendors": q("""
            SELECT vendor_code, vendor_name, vendor_group
            FROM mst.vendors
        """),
        "brands": q("""
            SELECT brand_id, brand_name_ja, default_brand_en, is_active, is_publish_blocked
            FROM mst.presets_brand
            WHERE is_active = 1
        """),
        # 仕入先(vendor_group)ごとの検索用ブランドID。1ブランドに同じ仕入先のIDが複数ありうる（ラクマ1:N）。
        # primary を先頭にして、primary以外は preset 名の末尾に「#仕入先ブランドID」を付ける。
        "vbm_rows": q("""
            SELECT brand_id, vendor_name, vendor_brand_id, is_primary
            FROM mst.vendor_brand_map
            WHERE is_active = 1
            ORDER BY brand_id, vendor_name, is_primary DESC, vendor_brand_id
        """),
        # is_active=0 は「マスターとして持つが preset を作らない」行（2026-11-16 メルカリのペンのブランド別カテゴリーを
        # 将来の再開用に整備した分。M・MS の収集対象を増やさない）。有効にするときは is_active=1 にする。
        "categories": q("""
            SELECT category_id, vendor_group, category_name_ja, type_ebay, category_id_ebay, department, brand_id
            FROM mst.presets_categories
            WHERE is_active = 1
        """),
        # mode（GA/DDP）。価格帯は mst.presets_price_ranges だけで持つ（2026-11-14 category_groups の価格列は廃止）
        "category_groups": q("""
            SELECT category_group, mode
            FROM mst.category_groups
            WHERE is_scrape_stopped = 0
        """),
        "cgc_rows": q("""
            SELECT category_group, category_id, is_brand_dependent, vendor_group
            FROM mst.category_group_categories
        """),
        "bcg_rows": q("""
            SELECT brand_id, category_group
            FROM mst.brand_category_groups
        """),
        # グループ所属を一部の仕入先（vendor_group）だけで使う指定。行が無い所属は全仕入先共通。
        "bcgv_rows": q("""
            SELECT brand_id, category_group, vendor_name
            FROM mst.brand_category_group_vendors
        """),
        # 収集価格帯の元。アカウント(preset_group)×カテゴリーグループ×仕入先。
        # 既存出品の終了判定もアカウント自身の low/high で行う（listing_price_range。2026-11-24 keep_* 廃止）。
        "price_ranges": q("""
            SELECT preset_group, category_group, vendor_code,
                   low_usd_target, high_usd_target, delete_flag
            FROM mst.presets_price_ranges
        """),
        "accounts": q("""
            SELECT account, preset_group
            FROM mst.ebay_accounts
        """),
        # 未終了のeBay出品（全アカウント）を アカウント×仕入先×preset で数える。
        # preset が NULL（商品データが無い・preset未設定）の出品も1行に数える。
        # 既存の出品が参照する旧YSプリセットはブランドマスターが変わっても同じ内容で残す。
        "ys_previous": q(f"""
            SELECT {', '.join(LOOKUP_INSERT_COLUMNS)} FROM mst.presets_lookup
            WHERE vendor_name = N'Yahoo!ショッピング'
        """),
        "listings": q("""
            SELECT l.account, vd.vendor_code, v.preset, COUNT(*) AS cnt
            FROM trx.listings AS l
            INNER JOIN mst.vendors AS vd
                ON vd.vendor_name = l.vendor_name
            LEFT JOIN trx.vendor_item AS v
                ON v.vendor_name = l.vendor_name AND v.vendor_item_id = l.vendor_item_id
            WHERE l.is_deleted = 0
            GROUP BY l.account, vd.vendor_code, v.preset
        """),
    }


# YSはショップ横断。BRAND_SOURCESの対象はブランド別、それ以外はカテゴリー単位。
# 基本グループに加え、仕入先別価格帯に登録されたグループを使う。
from apps.common.yahoo_shopping import BRAND_SOURCES as YS_BRAND_SOURCES
YS_VENDOR_CODE = "YS"
YS_CATEGORY_GROUPS = ("スカーフメンズ", "スカーフ", "財布メンズ")


from apps.common import card_games


def generate_preset_rows(src):
    """
    ブランド・カテゴリー・仕入先の組み合わせから preset を作る（価格帯はまだ入れない）。
    YSは4)で作成。
    戻り値: dict の list（preset, vendor_code, category_group と INSERT 用の各列）
    """
    vendors = src["vendors"]

    # 検索APIに渡すbrand_idは仕入先ごとに採番体系が違う（presets_brand.brand_idはメルカリの採番）。
    # mst.vendor_brand_map の vendor_name は vendor_group（採番体系）を表すので、vendor_groupで引く。
    vendor_brands = {}
    for r in src["vbm_rows"]:
        vendor_brands.setdefault((r.brand_id, r.vendor_name), []).append(r)

    def resolve_vendor_brands(brand, vendor_group):
        """vendor_groupに対応する (検索用brand_id, preset名の末尾) の一覧を返す。未設定なら空。"""
        return [
            (r.vendor_brand_id, "" if r.is_primary else f"#{r.vendor_brand_id}")
            for r in vendor_brands.get((brand.brand_id, vendor_group), [])
        ]

    brand_by_id = {r.brand_id: r for r in src["brands"]}
    # category_id はvendor_group（仕入先）ごとに別々の採番体系・定義を持ちうるため、
    # (category_id, vendor_group) の組で引く
    category_by_id = {(r.category_id, r.vendor_group): r for r in src["categories"]}
    group_by_name = {r.category_group: r for r in src["category_groups"]}

    cgc_by_group = {}
    for r in src["cgc_rows"]:
        cgc_by_group.setdefault(r.category_group, []).append(r)

    cgc_by_category_id = {}
    for r in src["cgc_rows"]:
        cgc_by_category_id.setdefault(r.category_id, []).append(r)

    bcg_groups = {r.category_group for r in src["bcg_rows"]}

    bcg_vendor_groups = {}
    for r in src["bcgv_rows"]:
        bcg_vendor_groups.setdefault((r.brand_id, r.category_group), set()).add(r.vendor_name)

    rows = []

    def add(preset, v, brand_id, pc, cg, default_brand_en, is_active):
        rows.append({
            "preset": preset,
            "vendor_name": v.vendor_name,
            "vendor_code": v.vendor_code,
            "brand_id": brand_id,
            "category_id": pc.category_id,
            "mode": cg.mode,
            "category_id_ebay": pc.category_id_ebay,
            "department": pc.department,
            "default_brand_en": default_brand_en,
            "type_ebay": pc.type_ebay,
            "category_group": cg.category_group,
            "is_active": is_active,
        })

    # 1) brand_category_groupsあり、is_brand_dependent=0
    for bcg in src["bcg_rows"]:
        brand = brand_by_id.get(bcg.brand_id)
        if not brand:
            continue

        allowed_vendor_groups = bcg_vendor_groups.get((bcg.brand_id, bcg.category_group))

        for cgc in cgc_by_group.get(bcg.category_group, []):
            if cgc.is_brand_dependent != 0:
                continue

            if allowed_vendor_groups is not None and cgc.vendor_group not in allowed_vendor_groups:
                continue

            pc = category_by_id.get((cgc.category_id, cgc.vendor_group))
            cg = group_by_name.get(cgc.category_group)
            if not pc or not cg:
                continue

            for v in vendors:
                # category_group_categories側のvendor_groupと一致するvendorだけを対象にする
                # （異なる仕入先のcategory_idが混ざるのを防ぐ）
                if v.vendor_group != cgc.vendor_group or v.vendor_code == YS_VENDOR_CODE:
                    continue
                for out_brand_id, preset_suffix in resolve_vendor_brands(brand, v.vendor_group):
                    preset = (
                        (brand.brand_name_ja or "")
                        + (pc.category_name_ja or "")
                        + ("men" if pc.department == "Men" else "")
                        + (v.vendor_code or "")
                        + preset_suffix
                    )
                    add(preset, v, out_brand_id, pc, cg, brand.default_brand_en, brand.is_active)

    # 2) brand_category_groupsに無いcategory_group、is_brand_dependent=0
    for cgc in src["cgc_rows"]:
        if cgc.is_brand_dependent != 0:
            continue

        if cgc.category_group in bcg_groups:
            continue

        pc = category_by_id.get((cgc.category_id, cgc.vendor_group))
        cg = group_by_name.get(cgc.category_group)
        if not pc or not cg:
            continue

        for v in vendors:
            if v.vendor_group != cgc.vendor_group or v.vendor_code == YS_VENDOR_CODE:
                continue

            preset = (
                (pc.category_name_ja or "")
                + ("men" if pc.department == "Men" else "")
                + (v.vendor_code or "")
            )
            add(preset, v, pc.brand_id, pc, cg, "", 1)

    # 3) is_brand_dependent=1
    for pc in src["categories"]:
        brand = brand_by_id.get(pc.brand_id)
        if not brand:
            continue

        for cgc in cgc_by_category_id.get(pc.category_id, []):
            if cgc.is_brand_dependent != 1:
                continue

            # category_group_categories側のvendor_groupとcategoryのvendor_groupが
            # 一致するものだけを対象にする（同一category_idが仕入先ごとに別定義でも混ざらない）
            if cgc.vendor_group != pc.vendor_group:
                continue

            # R/Y/YSではポケモンと遊戯王が同じ商品カテゴリー。ブランド別のマスター行で分ける。
            group = cgc.category_group
            if group == "トレカ" and pc.category_name_ja in card_games.GROUPS:
                group = pc.category_name_ja
            cg = group_by_name.get(group)
            if not cg:
                continue

            for v in vendors:
                if v.vendor_group != pc.vendor_group:
                    continue
                if v.vendor_code == YS_VENDOR_CODE:
                    allowed = bcg_vendor_groups.get((brand.brand_id, group))
                    if (group not in YS_BRAND_SOURCES or brand.is_publish_blocked
                            or not brand.default_brand_en or (allowed and pc.vendor_group not in allowed)):
                        continue
                if group in card_games.GROUPS and brand.is_publish_blocked:
                    continue

                for out_brand_id, preset_suffix in resolve_vendor_brands(brand, v.vendor_group):
                    preset = (
                        (brand.brand_name_ja or "")
                        + (pc.category_name_ja or "")
                        + ("men" if pc.department == "Men" else "")
                        + (v.vendor_code or "")
                        + preset_suffix
                    )
                    add(preset, v, out_brand_id, pc, cg, brand.default_brand_en, brand.is_active)

    # 4) Yahoo!ショッピング: YS_CATEGORY_GROUPS のカテゴリーグループごと（店は名前に入れない）。
    #    腕時計はカテゴリー単位、BRAND_SOURCESの対象はブランド別。
    for v in vendors:
        if v.vendor_code != YS_VENDOR_CODE:
            continue
        groups = dict.fromkeys(YS_CATEGORY_GROUPS)
        groups.update((r.category_group, None) for r in src.get("price_ranges", ()) if r.vendor_code == YS_VENDOR_CODE)
        for group_name in groups:
            cg = group_by_name.get(group_name)
            if not cg:
                continue
            for cgc in cgc_by_group.get(group_name, []):
                if cgc.vendor_group != v.vendor_group or cgc.is_brand_dependent != 0:
                    continue
                pc = category_by_id.get((cgc.category_id, cgc.vendor_group))
                if not pc:
                    continue
                preset = (
                    (pc.category_name_ja or "")
                    + ("men" if pc.department == "Men" else "")
                    + YS_VENDOR_CODE
                )
                source = YS_BRAND_SOURCES.get(group_name)
                if not source:
                    add(preset, v, pc.brand_id, pc, cg, "", 1)
                    continue
                # B方式。仕入先制限も参照元に従い、対応IDがなくてもAには戻さない。
                for bcg in src["bcg_rows"]:
                    if bcg.category_group != source:
                        continue
                    brand = brand_by_id.get(bcg.brand_id)
                    allowed = bcg_vendor_groups.get((bcg.brand_id, source))
                    if allowed is not None and v.vendor_group not in allowed:
                        continue
                    if not brand or brand.is_publish_blocked or not brand.brand_name_ja or not brand.default_brand_en:
                        continue
                    for bid, suffix in resolve_vendor_brands(brand, v.vendor_group):
                        if int(bid or 0) > 0 and int(bid) != 38074:
                            add(brand.brand_name_ja + preset + suffix, v, bid, pc, cg, brand.default_brand_en, 1)

    return rows


def plan_collection_ranges(price_ranges, accounts, listings, preset_pairs):
    """
    mst.presets_price_ranges から、カテゴリーグループ×仕入先ごとの収集価格帯と漸減の対象を決める。

    price_ranges: preset_group, category_group, vendor_code, low/high_usd_target, delete_flag の行
    accounts: account, preset_group の行
    listings: 未終了出品の account, vendor_code, preset, cnt の行（preset は NULL がありうる）
    preset_pairs: {preset: (category_group, vendor_code)}（generate_preset_rows で作った全preset）

    価格帯の集約（行単位）:
      - delete_flag=0 の行は常に集約に入れる。
      - delete_flag=1 の行（新規出品しない）は、そのアカウントの未終了出品がその
        カテゴリーグループ×仕入先に残っている間だけ集約に入れる。そのアカウント・仕入先に
        preset の分からない未終了出品がある場合も、どの組の出品か分からないので入れる。
      - 収集範囲は集約した行の MIN(low)〜MAX(high)（途中に空白があっても1つの範囲）。
    lookup の漸減（preset単位）:
      - delete_flag=0 の行が1つも無い組（どのアカウントも新規出品しない組）だけが対象。
        未終了出品（全アカウント）がある preset の lookup は残し、無いものは作らない。
      - その仕入先に preset の分からない未終了出品があれば、その組の lookup は全件残す。
      - 集約に入る行が無くても、組に未終了出品が残っていれば delete_flag=1 の行の価格帯で残す。
    既存出品の終了判定（価格範囲外）は収集範囲を使わず、出品しているアカウント自身の low/high で行う
    （apps/inventory/listing_price_range.py。2026-11-24 keep_* 列を廃止）。
    戻り値: (ranges, prune)
      ranges: {(category_group, vendor_code): (low_usd, high_usd)}（lookup を作る組だけ）
      prune: {(category_group, vendor_code): {"keep": set(preset) or None(全件), "skip": 理由 or None,
               "rows": [(preset_group, delete_flag, 集約に入れたか)]}}（漸減対象の組だけ）
    """
    group_of_account = {r.account: r.preset_group for r in accounts}

    listed_presets = set()
    listed_groups = set()       # (preset_group, category_group, vendor_code)
    listed_pairs = set()        # (category_group, vendor_code)
    unknown_groups = set()      # (preset_group, vendor_code)
    unknown_vendors = {}        # vendor_code -> 件数
    for r in listings:
        pg = group_of_account.get(r.account)
        pair = preset_pairs.get(r.preset) if r.preset is not None else None
        if pair is None:
            unknown_vendors[r.vendor_code] = unknown_vendors.get(r.vendor_code, 0) + r.cnt
            unknown_groups.add((pg, r.vendor_code))
            continue
        listed_presets.add(r.preset)
        listed_pairs.add(pair)
        listed_groups.add((pg, pair[0], pair[1]))

    by_pair = {}
    for r in price_ranges:
        by_pair.setdefault((r.category_group, r.vendor_code), []).append(r)

    ranges, prune = {}, {}
    for pair, rows in by_pair.items():
        cg_name, vc = pair

        def counted(r):
            return (not r.delete_flag
                    or (r.preset_group, cg_name, vc) in listed_groups
                    or (r.preset_group, vc) in unknown_groups)

        used = [r for r in rows if counted(r)]
        keep_by_listing = pair in listed_pairs or vc in unknown_vendors
        basis = used or (rows if keep_by_listing else [])
        if basis:
            ranges[pair] = (min(r.low_usd_target for r in basis), max(r.high_usd_target for r in basis))

        if any(not r.delete_flag for r in rows):
            continue
        if vc in unknown_vendors:
            keep, skip = None, f"preset が分からない未終了の出品 {unknown_vendors[vc]} 件"
        else:
            keep, skip = {p for p in listed_presets if preset_pairs[p] == pair}, None
        prune[pair] = {
            "keep": keep,
            "skip": skip,
            "rows": [(r.preset_group, r.delete_flag, counted(r)) for r in rows],
        }
    return ranges, prune


LOOKUP_INSERT_COLUMNS = (
    "preset", "vendor_name", "brand_id", "category_id", "mode",
    "low_usd_target", "high_usd_target", "category_id_ebay", "department",
    "default_brand_en", "type_ebay", "low_jpy_target", "high_jpy_target",
    "category_group", "is_active",
)


def build_presets_lookup(src):
    """
    mst.presets_lookup に入れる行と漸減の結果を作る（DBは読まない）。
    戻り値: (rows, prune_results)
      rows: INSERT 用の tuple の list（LOOKUP_INSERT_COLUMNS の順）
      prune_results: format_lookup_prune に渡す list
    """
    generated = generate_preset_rows(src)
    preset_pairs = {g["preset"]: (g["category_group"], g["vendor_code"]) for g in generated}
    ranges, prune = plan_collection_ranges(
        src["price_ranges"], src["accounts"], src["listings"], preset_pairs
    )

    rows = []
    # 谷川③の財布テストでは、同じグループの名刺入れ等を収集しない。
    wallet_only = {vc for vc in ("R", "Y") if {
        r.preset_group for r in src["price_ranges"] if r.category_group == "財布"
        and r.vendor_code == vc and not r.delete_flag} == {"谷川③"}}
    in_use = {r.preset for r in src["listings"] if r.cnt}
    counts = {pair: [0, 0] for pair in prune}  # 漸減対象の組: [作れる数, 残した数]
    for g in generated:
        pair = (g["category_group"], g["vendor_code"])
        if (pair[0] == "財布" and pair[1] in wallet_only and "財布" not in g["preset"]
                and g["preset"] not in in_use):
            continue
        p = prune.get(pair)
        if p is not None:
            counts[pair][0] += 1
        rng = ranges.get(pair)
        if rng is None:
            continue
        if p is not None:
            if p["keep"] is not None and g["preset"] not in p["keep"]:
                continue
            counts[pair][1] += 1

        low, high = rng
        # 検索（make_search_url）と同じ換算。mode は mst.category_groups のまま。
        low_jpy, high_jpy = compute_cost_range_jpy_from_usd_range(
            mode=g["mode"], low_usd_target=float(low), high_usd_target=float(high),
        )
        rows.append((
            g["preset"],
            g["vendor_name"],
            g["brand_id"],
            g["category_id"],
            g["mode"],
            low,
            high,
            g["category_id_ebay"],
            g["department"],
            g["default_brand_en"],
            g["type_ebay"],
            low_jpy,
            high_jpy,
            g["category_group"],
            g["is_active"],
        ))

    results = []
    for (cg_name, vc), p in sorted(prune.items()):
        made, kept = counts[(cg_name, vc)]
        results.append({
            "category_group": cg_name,
            "vendor_code": vc,
            "lookup": made,
            "deleted": made - kept,
            "kept": kept,
            "skip": p["skip"],
            "rows": p["rows"],
        })
    referenced = {r.preset for r in src["listings"] if r.vendor_code == YS_VENDOR_CODE and r.cnt}
    current = {r[0] for r in rows}
    keep = referenced - current
    for r in src.get("ys_previous", ()):
        if r[0] in keep:
            # 在庫確認用に残す旧プリセットは、新規収集・出品の対象外。
            rows.append(tuple(r)[:-1] + (0,))  # 最終列 is_active
    return rows, results


def refresh_presets_lookup(conn):
    """
    mst.presets_lookup を作り直す（commit まで。呼び出し側で autocommit を切ってから呼ぶ）。
    収集価格帯は mst.presets_price_ranges のカテゴリーグループ×仕入先ごとの MIN〜MAX
    （詳細は plan_collection_ranges）。戻り値は漸減の結果（format_lookup_prune でログにする）。
    """
    cur = conn.cursor()
    print("presets_lookup refresh start")

    src = load_lookup_sources(cur)
    rows, prune = build_presets_lookup(src)

    cur.execute("TRUNCATE TABLE mst.presets_lookup;")
    cur.fast_executemany = True
    cur.executemany(
        f"INSERT INTO mst.presets_lookup ({', '.join(LOOKUP_INSERT_COLUMNS)}) "
        f"VALUES ({', '.join('?' for _ in LOOKUP_INSERT_COLUMNS)})",
        rows,
    )

    conn.commit()
    print(f"presets_lookup refresh done: {len(rows):,} rows")
    print(format_lookup_prune(prune))

    cur.execute("SELECT COUNT(*) FROM mst.presets_lookup")
    count = cur.fetchone()[0]
    print(f"presets_lookup count: {count:,}")
    return prune


def format_lookup_prune(results) -> str:
    """build_presets_lookup の漸減の結果をログ1行にする。"""
    parts = []
    for r in results:
        text = f"{r['category_group']} {r['vendor_code']} 削除 {r['deleted']:,} / 維持 {r['kept']:,}"
        if r["skip"]:
            text += f"（削除しない: {r['skip']}）"
        rows = "・".join(f"{pg}{'' if used else '(出品なし)'}" for pg, _flag, used in r["rows"])
        text += f"［{rows}］"
        parts.append(text)
    return "presets_lookup 漸減: " + ("、".join(parts) if parts else "対象なし")


# ======================
# 在庫管理（1回分）
# ======================
def run_inventory_management_round(conn, cycle_no, round_no):
    """
    在庫管理を1回分実行する（事前sold → フル在庫チェック → sold → remaining）。

    いずれかの工程でジョブ投入自体に失敗した場合は、その工程以降を打ち切って
    この1回分の在庫管理を終える（プロセス全体は落とさない）。
    """

    # ------------------------------------------------
    # ① 事前 sold チェック（分散版）
    # ------------------------------------------------
    print("\n=== ⭐ 事前 sold チェック（分散版）開始 ===")

    pre_sold_start = datetime.now()
    pre_sold_code, pre_sold_err = run_script(FETCH_SOLD)  # job投入

    if pre_sold_code != 0:
        pre_sold_end = datetime.now()
        send_script_mail(
            FETCH_SOLD,
            pre_sold_start,
            pre_sold_end,
            pre_sold_code,
            round_no=round_no,
            extra_body=format_child_error(pre_sold_err),
            conn=conn,
        )
        print("[STOP] 事前 fetch_sold job投入失敗")
        return

    # worker完了待ち
    conn.run(wait_until_no_pending, phase_name="pre_sold")

    pre_sold_end = datetime.now()

    send_script_mail(
        FETCH_SOLD,
        pre_sold_start,
        pre_sold_end,
        0,
        round_no=round_no,
        conn=conn,
    )

    # ------------------------------------------------
    # ② フル在庫チェック（fetch_active だけ分散）
    # ------------------------------------------------
    print("\n=== 📦 フル在庫チェック（分散版）開始 ===")

    # ②-1 job投入
    active_start = datetime.now()
    active_code, active_err = run_script(FETCH_ACTIVE)

    if active_code != 0:
        active_end = datetime.now()
        send_script_mail(
            FETCH_ACTIVE,
            active_start,
            active_end,
            active_code,
            round_no=round_no,
            extra_body=format_child_error(active_err),
            conn=conn,
        )
        print("[STOP] fetch_active job投入失敗")
        return

    # ②-2 worker 完了待ち（ここが本体）
    conn.run(wait_until_no_pending, phase_name="active")

    # ★ ここで active フェーズ完了
    active_end = datetime.now()
    send_script_mail(
        FETCH_ACTIVE,
        active_start,
        active_end,
        0,
        round_no=round_no,
        conn=conn,
    )

    # ------------------------------------------------
    # ②-3 sold（分散版：job投入 → worker完了待ち）
    # ------------------------------------------------
    print("\n=== 🧾 sold チェック（分散版）開始 ===")

    # ②-3-1 job投入
    sold_start = datetime.now()
    sold_code, sold_err = run_script(FETCH_SOLD)

    if sold_code != 0:
        sold_end = datetime.now()
        send_script_mail(
            FETCH_SOLD,
            sold_start,
            sold_end,
            sold_code,
            round_no=round_no,
            extra_body=format_child_error(sold_err),
            conn=conn,
        )
        print("[STOP] fetch_sold job投入失敗")
        return

    # ②-3-2 worker 完了待ち（ここが本体）
    conn.run(wait_until_no_pending, phase_name="sold")

    # ★ ここで sold フェーズ完了
    sold_end = datetime.now()
    send_script_mail(
        FETCH_SOLD,
        sold_start,
        sold_end,
        0,
        round_no=round_no,
        conn=conn,
    )

    time.sleep(WAIT_SECONDS)

    # ------------------------------------------------
    # ②-4 remaining（ローカル＋VPS分散版）
    # ------------------------------------------------
    print("\n=== 🔄 remaining チェック開始 ===")

    rem_start = datetime.now()

    # ★ 1. フラグ初期化
    conn.run(reset_remaining_flags)

    # ★ 2. worker起動
    launch_remaining_workers()

    # ★ 3. remaining対象が枯渇するまで待つ
    # 待機中に例外で抜けた場合も、ここまでに出た判定不可は必ず通知する（正常終了時も通知はこの1回のみ）。
    try:
        processed_count = wait_until_remaining_exhausted(conn)
    finally:
        conn.run(notify_undetermined_remaining, rem_start)

    rem_end = datetime.now()

    # ★ 4. presetなしの既存出品があれば1通にまとめて通知
    conn.run(notify_no_preset_listings)

    extra = f"remaining 処理件数: {processed_count} 件"

    send_script_mail(
        CHECK_REMAINING,
        rem_start,
        rem_end,
        0,
        round_no=round_no,
        conn=conn,
        extra_body=extra,
    )

    print(f"=== ✅ Cycle{cycle_no} 在庫管理{round_no}回目: 完了 ===")
    time.sleep(WAIT_SECONDS)


# ======================
# 出品開始タイミング判定
# ======================
def _today_us_time(now: datetime, time_of_day) -> datetime:
    """
    nowから見て次に到来する（now以降で最も早い）米国東部時間の time_of_day を、
    サーバーのローカル時刻(SERVER_TZ)のnaive datetimeとして返す。

    SERVER_TZ(JST)はUS_TARGET_TZ(EDT/EST)より大きく進んでいるため、
    「nowと同じUS暦日のtime_of_day」をそのままサーバー時刻へ変換すると、
    結果がnowより過去になることがある（＝今日すでに終わったウィンドウを
    指してしまう）。そのため、まずnowと同じUS暦日で候補を作り、
    それがnowより過去であればUS暦日を+1日して再計算する。
    now もサーバーのローカル時刻(SERVER_TZ)のnaive datetimeという前提。
    """
    now_server = now.replace(tzinfo=SERVER_TZ)
    now_us_date = now_server.astimezone(US_TARGET_TZ).date()

    candidate_us = datetime.combine(now_us_date, time_of_day, tzinfo=US_TARGET_TZ)
    candidate_server = candidate_us.astimezone(SERVER_TZ).replace(tzinfo=None)

    if candidate_server < now:
        candidate_us = datetime.combine(now_us_date + timedelta(days=1), time_of_day, tzinfo=US_TARGET_TZ)
        candidate_server = candidate_us.astimezone(SERVER_TZ).replace(tzinfo=None)

    return candidate_server


def can_start_another_inventory_round(now: datetime) -> bool:
    """
    在庫管理をもう1回開始してよいか判定する。

    守るべき制約は次の2つだけ:
      ① 出品開始はPUBLISH_START_MIN_TIME_US（例: 11:00 EDT）以降であること
      ② 出品終了はPUBLISH_END_MAX_TIME_US（例: 19:00 EDT）以前であること
    在庫管理はこの2つを満たす限り何回繰り返してもよく、
    PUBLISH_START_MIN_TIME_USは「在庫管理を打ち切る基準」ではない
    （①は在庫管理を何回繰り返しても出品開始時刻が繰り下がるだけで
    自然に満たされるため、ここではチェックしない）。

    したがって在庫管理ループの唯一の終了条件は、
    「もう1回在庫管理を挟むと、その後の出品がPUBLISH_END_MAX_TIME_USまでに
    終わらなくなること」。
    """
    publish_end_max = _today_us_time(now, PUBLISH_END_MAX_TIME_US)
    next_round_would_overshoot = (now + INVENTORY_DURATION + PUBLISH_DURATION) > publish_end_max

    return not next_round_would_overshoot


def _format_short_time(dt: datetime, reference_date) -> str:
    """
    時刻を「HH:MM」で表示する。reference_date（通常は現在時刻の日付）と
    日付が異なる場合だけ「MM/DD HH:MM」で日付も表示する。
    """
    if dt.date() == reference_date:
        return dt.strftime("%H:%M")
    return dt.strftime("%m/%d %H:%M")


def log_inventory_round_decision(now: datetime) -> bool:
    """
    在庫管理サイクル判定の結果を、運用担当者が5秒で判断できる簡潔な形で
    ログへ出力する。「次の在庫管理を実行するか、しないか」を一番目立つ位置に置く。

    判定ロジック自体は can_start_another_inventory_round() と同じ条件式を
    そのまま使い、ここで新たな判定条件を追加することはしない（表示専用）。
    出品開始最速時刻（PUBLISH_START_MIN_TIME_US）は判定には使わず、
    参考情報として表示するのみ。
    """

    publish_start_min = _today_us_time(now, PUBLISH_START_MIN_TIME_US)
    publish_end_max = _today_us_time(now, PUBLISH_END_MAX_TIME_US)
    projected_finish = now + INVENTORY_DURATION
    projected_publish_end = projected_finish + PUBLISH_DURATION

    next_round_would_overshoot = projected_publish_end > publish_end_max
    can_start = not next_round_would_overshoot

    today = now.date()
    now_str = _format_short_time(now, today)
    finish_str = _format_short_time(projected_finish, today)
    publish_end_str = _format_short_time(projected_publish_end, today)
    publish_start_min_str = _format_short_time(publish_start_min, today)
    publish_end_max_str = _format_short_time(publish_end_max, today)

    print("=" * 40)
    print("在庫管理サイクル判定")
    print("=" * 40)
    print()
    print(f"現在時刻　　　　　　　{now_str}")
    print(f"次回終了予定　　　　　{finish_str}")
    print(f"出品開始最速時刻(参考) {publish_start_min_str}")
    print(f"出品終了最遅時刻　　　{publish_end_max_str}")
    print(f"もう1回挟んだ場合の出品終了予定　{publish_end_str}")
    print()
    print("判定")

    if can_start:
        print("○ 次の在庫管理を実行します")
        print()
        print("理由")
        print(f"もう1回挟んでも出品終了最遅時刻（{publish_end_max_str}）までに")
        print("出品を終えられるためです。")
    else:
        print("× 次の在庫管理は実行しません")
        print()
        print("理由")
        print("もう1回在庫管理を挟むと、")
        print(f"出品終了最遅時刻（{publish_end_max_str}）までに")
        print("出品が終わらなくなるためです。")

    print()
    print("=" * 40)

    return can_start


# ======================
# コントロールマスター（mst.control）による停止判定
# ======================
def should_stop_daily_check(conn) -> bool:
    """
    1サイクル（在庫管理N回転 → 古い出品削除 → 出品）が完了した直後にだけ呼び出す。
    在庫管理の各回転終了時には呼び出さない。

    mst.control の param_key = CONTROL_KEY_STOP_DAILY_CHECK（日次処理停止）を確認し、
      - param_value = 1        : フラグをNULLへ戻した上でTrueを返す（daily_check.pyを終了させる）
      - param_value = NULL/0   : Falseを返す（次の1日分を継続する）
    """
    cur = conn.cursor()
    cur.execute(
        "SELECT param_value FROM mst.control WHERE param_key = ?",
        CONTROL_KEY_STOP_DAILY_CHECK,
    )
    row = cur.fetchone()
    value = row[0] if row else None

    if value == 1:
        cur.execute(
            "UPDATE mst.control SET param_value = NULL WHERE param_key = ?",
            CONTROL_KEY_STOP_DAILY_CHECK,
        )
        conn.commit()
        print(f"🛑 mst.control『{CONTROL_KEY_STOP_DAILY_CHECK}』= 1 を検知。"
              "フラグをNULLへ戻し、daily_check.pyを終了します。")
        return True

    print(f"▶ mst.control『{CONTROL_KEY_STOP_DAILY_CHECK}』= {value}。次の1日分を開始します。")
    return False


# ======================
# 古い出品の削除（delete_ebay_daily 呼び出し）
# ======================
def run_delete_ebay_daily(conn):
    """
    29日以上経過した古い出品を削除する（delete_ebay_daily.py）。

    LIMIT時に出品枠を確保する make_listing_space.py とは役割が全く異なり、
    こちらは「日次の定期清掃」。在庫管理が終わった後、毎サイクル1回だけ実行する。
    """

    del_start = datetime.now()
    del_code, del_err = run_script(DELETE_SCRIPT)
    del_end = datetime.now()

    subject = (
        f"❌ delete_ebay_daily.py エラー"
        if del_code != 0
        else f"✅ delete_ebay_daily.py 正常終了"
    )

    body = (
        f"スクリプト: delete_ebay_daily.py\n"
        f"開始時刻: {del_start}\n"
        f"終了時刻: {del_end}\n"
        f"処理時間: {del_end - del_start}\n"
        f"returncode: {del_code}\n\n"
        + format_trx_listings_count_by_account(conn)
    )
    if del_code != 0:
        body += "\n" + format_child_error(del_err)

    print("=" * 40)
    print("📧 メール送信開始")
    print("=" * 40)
    send_mail(subject, body)

    return del_code


# ======================
# 出品処理（publish_manager 呼び出し）
# ======================
def run_publish_manager(conn):
    """
    publish_manager.py を起動し、終了するまで待つ。

    publish_manager は Active Listing取得・LIMIT監視・出品といった
    「出品関連」だけを担当する（daily_check側では中身に立ち入らない）。

    開始時刻は起動直前、終了時刻はrun_script()（＝publish_manager.py本体）から
    戻った直後を基準とし、完了通知メールを1通送信する。
    """

    # publish直前に、前回までの処理ロックをクリアしておく
    conn.run(refresh_presets_and_clear_locks)

    # 開始時刻: publish_manager起動直前
    pub_start = datetime.now()
    # publish_manager.py は常駐の publish_ebay.py を起動するため stderr は取り込まない（run_script参照）
    pub_code, _ = run_script(
        PUBLISH_MANAGER_SCRIPT,
        timeout=PUBLISH_MANAGER_TIMEOUT_SECONDS,
        capture_stderr=False,
    )
    # 終了時刻: run_script()（publish_manager.py本体）から戻った直後
    pub_end = datetime.now()

    is_success = (pub_code == 0)

    subject = (
        "✅ publish_manager完了通知"
        if is_success
        else "❌ publish_manager完了通知（異常終了）"
    )

    header = [
        ("結果", "正常終了" if is_success else "異常終了"),
        ("開始時刻", str(pub_start)),
        ("終了時刻", str(pub_end)),
        ("処理時間", format_duration_hms(pub_end - pub_start)),
        ("returncode", str(pub_code)),
    ]
    # テキスト版（従来の形式）と HTML版（アカウント別状況を表にしたもの）の両方を送る（2026-11-21）
    body, html_body = build_publish_manager_mail(conn, header)

    print("=" * 40)
    print("📧 メール送信開始")
    print("=" * 40)
    if send_mail(subject, body, html=html_body):
        print("📧 publish_manager完了メール送信成功")
    else:
        print("❌ publish_manager完了メール送信失敗")

    return pub_code


def post_publish_check():
    """
    出品後チェック。

    # TODO 出品後チェック
    将来的には以下をここへ追加する:
      ・出品件数確認
      ・LIMIT確認
      ・異常確認
    """
    print("=" * 40)
    print("📋 出品後チェック開始")
    print("=" * 40)
    print("（TODO: 未実装）")


# ======================
# 1サイクル
# ======================
def run_one_cycle(cycle_no: int, conn):
    """
    「在庫管理 → 古い出品削除 → 出品」を1サイクルとして実行する。

    在庫管理は、次の1回を開始しても出品開始予定時刻に間に合う間は
    繰り返し実行し、間に合わなくなった時点で打ち切る。
    その後、古い出品を削除してから publish_manager（出品）へ進む。
    """

    print("\n=========================")
    print(f"Cycle {cycle_no}")
    print("=========================")

    round_no = 1
    while True:
        # 在庫管理を実行
        print("=" * 40)
        print("📦 在庫管理開始")
        print("=" * 40)
        print(f"（Cycle {cycle_no} - {round_no}回目）")
        run_inventory_management_round(conn, cycle_no, round_no)
        print(f"📦 在庫管理終了（Cycle {cycle_no} - {round_no}回目）")

        now = datetime.now()

        ############################################
        # DEBUG TEMPORARY
        ############################################
        # 在庫管理サイクル判定の動作確認用。
        # DEBUG_STOP_AFTER_FIRST_INVENTORY の True/False に関わらず、
        # 在庫管理1回実行後に必ず判定結果を【DEBUG】メールで送信する
        # （判定内容自体は log_inventory_round_decision() を1回呼ぶだけで、
        # 　True/False間で計算がぶれたり、メールが二重送信されたりしない）。
        #
        # ここで違うのは以下の1点だけ:
        #   True  : メール送信後、プログラムを終了する（publish_managerへは進まない）
        #   False : メール送信後、通常どおり can_start の結果に従って
        #           次ラウンドへ進む/打ち切るを判定する
        #
        # log_inventory_round_decision()自体が例外を出しても、
        # ここで吸収してメール送信まで必ずたどり着けるようにする
        # （判定True/Falseどちらでも【DEBUG】メールを必ず送るための対策）。
        try:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                can_start = log_inventory_round_decision(now)
            decision_text = buf.getvalue()
        except Exception as e:
            decision_text = f"[ERROR] log_inventory_round_decision()で例外が発生しました: {e}\n"
            can_start = False  # 例外時は安全側に倒し、次ラウンドへは進めない

        print(decision_text, end="")

        if DEBUG_STOP_AFTER_FIRST_INVENTORY:
            debug_banner = (
                "========================================\n"
                "DEBUG MODE\n"
                "\n"
                "Stopping after first inventory round.\n"
                "\n"
                "publish_manager is skipped.\n"
                "\n"
                "Remove DEBUG_STOP_AFTER_FIRST_INVENTORY\n"
                "to restore normal behavior.\n"
                "========================================"
            )
        else:
            debug_banner = (
                "========================================\n"
                "DEBUG MODE\n"
                "\n"
                "Continuing normal processing\n"
                "(round_no increment / next-round check).\n"
                "========================================"
            )
        print(debug_banner)

        # send_mail()は例外を投げずTrue/Falseを返す設計になっているため、
        # ここで結果を必ず確認し、失敗した場合もログに残す。
        if send_mail(
            "【DEBUG】在庫管理サイクル判定結果",
            decision_text + "\n" + debug_banner,
        ):
            print("📧 【DEBUG】メール送信成功")
        else:
            print("❌ 【DEBUG】メール送信失敗")

        if DEBUG_STOP_AFTER_FIRST_INVENTORY:
            # 永久ループの値に関わらず、ここでプログラム自体を終了する
            # （return では次サイクルへ進んでしまうため）
            sys.exit(0)
        ############################################
        # END DEBUG TEMPORARY
        ############################################

        # 次の在庫管理を開始しても、出品開始予定時刻に間に合うか判定する
        # （判定結果は上の can_start / decision_text をそのまま使う。
        # 　ここで log_inventory_round_decision() を再度呼ばないのは、
        # 　同じ判定を二重に実行・二重にメール送信しないため）
        print("=" * 40)
        print("🔁 次サイクル判定開始")
        print("=" * 40)
        if can_start:
            round_no += 1
            continue

        break

    # 古い出品を削除（29日以上経過したものを毎サイクル1回だけ削除する）
    print("=" * 40)
    print("🗑 古い出品削除開始")
    print("=" * 40)
    run_delete_ebay_daily(conn)

    # 最新のActive Listingを取得して出品開始
    # （Active Listing取得自体は publish_manager.py の先頭で実行される）
    print("=" * 40)
    print("🚀 publish_manager開始")
    print("=" * 40)
    run_publish_manager(conn)
    print("=" * 40)
    print("✅ publish_manager終了")
    print("=" * 40)

    # 出品後チェック
    post_publish_check()

    print(f"\n✅ Cycle {cycle_no} 終了")


# ======================
# メイン処理
# ======================
def main():
    disable_console_quick_edit()
    print("start")
    print(__file__)
    conn = ReconnectingConnection()

    # presets一覧を準備
    conn.run(refresh_presets_lookup)
    conn.autocommit = True

    try:
        print("=== 🧭 daily_check.py 開始（永久ループ、mst.control で停止制御） ===")

        cycle_no = 1
        while True:
            run_one_cycle(cycle_no, conn)

            # 1サイクル（1日分）完了直後にのみ停止判定する。
            # 在庫管理の各回転終了時（run_one_cycle内のround_noループ）では判定しない。
            if conn.run(should_stop_daily_check):
                break

            cycle_no += 1

        print("\n=== 🎉 daily_check.py 終了（mst.control の停止フラグを検知） ===")

    finally:
        try:
            conn.close()
        except Exception:
            pass


# ======================
# エントリポイント
# ======================
if __name__ == "__main__":
    main()
