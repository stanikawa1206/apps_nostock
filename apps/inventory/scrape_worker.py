# =========================
# Standard library
# =========================
import os
import sys
import json
import time
import random
import multiprocessing
from pathlib import Path
import traceback
import socket
import pyodbc
import glob
import re
import unicodedata

import requests
from playwright.sync_api import sync_playwright
from typing import Any, Dict, List, Tuple, Optional
from urllib.parse import urlencode, urlparse, parse_qsl, urlunparse
from datetime import datetime, timezone, timedelta
from apps.adapters.mercari_item_status import handle_listing_delete,handle_listing_price_update,fetch_json_core


# =========================
# Local application modules
# =========================
from apps.common.utils import (
    get_sql_server_connection,
    compute_start_price_usd,
)
from apps.adapters.mercari_search import make_search_url
from apps.inventory.listing_price_range import listing_price_range
from apps.adapters import search_api_block
from apps.common.utils import compute_cost_range_jpy_from_usd_range
from apps.adapters import yahoo_fleamarket as yahoo
from apps.common import card_games
from apps.common import yahoo_shopping as ys
from apps.common import ys_mens_goods as goods
from apps.adapters.rakuma_search import (
    rakuma_page_url,
    fetch_rakuma_search_html,
    extract_items_from_rakuma_html,
    RakumaHttpError,
)
from apps.adapters.rakuma_item_status import is_rakuma_update_too_old

# =========================
# 設定
# =========================
def get_worker_name() -> str:
    name = os.environ.get("WORKER_NAME")
    if name:
        return name
    try:
        return socket.gethostname()
    except Exception:
        return "unknown-worker"

WORKER_NAME = get_worker_name()
WORKER_PID = os.getpid()

BASE_DIR = os.environ.get("WORKER_STATUS_DIR", os.getcwd())

# ログディレクトリ定義＆作成
LOG_DIR = os.path.join(BASE_DIR, "logs")
os.makedirs(LOG_DIR, exist_ok=True)

# ログ出力（PID単位）＋ 画面にも同時出力（tee）
class _Tee:
    def __init__(self, *streams):
        self._streams = streams

    def write(self, data):
        for s in self._streams:
            s.write(data)

    def flush(self):
        for s in self._streams:
            s.flush()

# Windows(mouse)では元の stdout/stderr が cp932 のため、絵文字などを print すると UnicodeEncodeError で
# ワーカーが落ちていた（2026-10-21 send_mail の「📧」で4回）。表現できない文字は置換して出力を続ける。
sys.stdout.reconfigure(errors="replace")
sys.stderr.reconfigure(errors="replace")

log_path = os.path.join(LOG_DIR, f"worker_{WORKER_PID}.log")
_log_file = open(log_path, "a", encoding="utf-8", buffering=1)
sys.stdout = _Tee(sys.stdout, _log_file)
sys.stderr = _Tee(sys.stderr, _log_file)

# ステータスファイル
STATUS_FILE = os.path.join(BASE_DIR, f"worker_status_{WORKER_PID}.txt")

# ブラウザ応答待ちファイル（メルカリ検索の1回の取得の間だけ存在する）。
# resp.json() などブラウザへの呼び出しが戻らなくなると、このワーカー自身は時間切れを判定できない。
# watchdog がこのファイルの開始時刻から一定時間（watchdog.BROWSER_HANG_SEC）経っても消えないのを見て、
# このワーカーが起動したブラウザだけを終了させる。止まっていた呼び出しはエラーで戻り、
# 既存の BROWSER_BROKEN（ブラウザ再作成・ジョブを pending へ戻す）に進む。
BROWSER_WAIT_FILE = os.path.join(BASE_DIR, f"worker_browserwait_{WORKER_PID}.txt")

# ログ削除（3日）
LOG_RETENTION_SEC = 3 * 24 * 60 * 60
for file in glob.glob(os.path.join(LOG_DIR, "worker_*.log")):
    if time.time() - os.path.getmtime(file) > LOG_RETENTION_SEC:
        os.remove(file)


# --manual-job で1ジョブだけ動かす時は True（statusファイルを書かない。watchdog の監視・回収の対象外にする）
MANUAL_MODE = False


def write_status(job_id, page):
    if MANUAL_MODE:
        return
    with open(STATUS_FILE, "w", encoding="utf-8") as f:
        f.write(f"pid={WORKER_PID}\n")
        f.write(f"job_id={job_id}\n")
        f.write(f"page={page}\n")
        f.write(f"updated_at={datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")


def remove_status_file():
    """statusファイルを消す。mouse では watchdog が読んでいる瞬間に消すと WinError 32 になるため、少し待って再試行する。
    消せなくてもジョブの結果（done 等）は確定済みなので例外にしない（2026-11-23 job 6371410 が done→error に上書きされた）。"""
    if MANUAL_MODE:
        return
    for i in range(5):
        try:
            os.remove(STATUS_FILE)
            return
        except FileNotFoundError:
            return
        except PermissionError as e:
            if i == 4:
                print(f"[STATUS FILE] 削除できず: {e}", flush=True)
                return
            time.sleep(0.2)


def begin_browser_wait(job_id):
    with open(BROWSER_WAIT_FILE, "w", encoding="utf-8") as f:
        f.write(f"pid={WORKER_PID}\n")
        f.write(f"job_id={job_id}\n")
        f.write(f"started={time.time():.3f}\n")


def end_browser_wait():
    try:
        os.remove(BROWSER_WAIT_FILE)
    except OSError:
        pass

JST = timezone(timedelta(hours=9))
def now_jst():
    return datetime.now(JST).replace(tzinfo=None)

POLL_SEC = 2
N = 1   # ★ 1 job ずつ

SIMULATE = (os.environ.get("SIMULATE") == "1")  # 本番は未設定/0

# --- debug toggles (temporary) ---
EXIT_AFTER_PRICE_UPDATE = False
EXIT_AFTER_DELETE = False

# ★ 対策(10): swap警告を出すか（Linuxのみ）
CHECK_SWAP = (os.environ.get("CHECK_SWAP", "1") == "1")

SOLD_MAX_PAGES = 2

# =========================
# メルカリ検索の取得方式（2026-11-04 VPS 210.131.209.232 で試験導入）
# =========================
# browser: 検索ページをブラウザで開き、ページが呼ぶ entities:search の応答を受け取る（従来）
# api    : entities:search を直接呼ぶ（apps.adapters.mercari_search_api）。ブラウザは起動しない
# .env は初期ブラウザ起動と単体呼び出し用。ジョブは mst.control で決定。
SEARCH_FETCH_MODE = os.environ.get("SEARCH_FETCH_MODE", "browser").strip().lower()
# api 方式で 401・403・429 を受けたら置く。このファイルがある間、このホストのワーカーはジョブを取らない
# （アクセス制限の可能性があるため、方式を問わずメルカリへのアクセスを止める）。人が確認して消すまで残る。
SEARCH_API_BLOCKED_FILE = os.path.join(BASE_DIR, "search_api_blocked.txt")
# api 方式の失敗（通信エラー・5xx・400・応答の形の違いなど）が1ワーカーで SEARCH_API_FALLBACK_AFTER 回
# 続いたら置く。このファイルがある間、このホストのワーカーは従来のブラウザ方式で取得する。
SEARCH_API_FALLBACK_FILE = os.path.join(BASE_DIR, "search_api_fallback.txt")
SEARCH_API_FALLBACK_AFTER = 5
_search_api_fail_streak = 0
# ブラウザ方式に戻っている間も、ファイルの更新時刻から SEARCH_API_PROBE_INTERVAL_SEC 経つごとに
# 1ページだけ api 方式で取得を試し、成功したらファイルを消して api 方式に戻す
# （2026-11-07 mouse は約8分の DNS 障害で戻り、人が消すまで2日間ブラウザ方式のままだった）。
# 試す前にファイルへ1行追記して更新時刻を進めるので、同じホストの他のワーカーは次の間隔まで試さない。
SEARCH_API_PROBE_INTERVAL_SEC = 1800


def use_search_api() -> bool:
    return SEARCH_FETCH_MODE == "api" and not os.path.exists(SEARCH_API_FALLBACK_FILE)


def _write_flag_file(path, reason):
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} pid={WORKER_PID} {reason}\n")
    except OSError as e:
        print(f"[SEARCH_API][FLAG WRITE ERROR] {path}: {e}", flush=True)

# ラクマ検索の一時的なHTTPエラー（503など）の再試行。
# ジョブを status='retry_wait' にし、locked_at に「次に取り出してよい時刻」を入れて待たせる。
# 2026-10-28 の fril.jp の503は約54分続いたため、10分間隔×6回（約1時間強）まで待つ。
# 複数ワーカーが同じ時刻に再試行しないよう、待ち時間にランダムな幅を足す。
RAKUMA_HTTP_RETRY_MAX = 6
RAKUMA_HTTP_RETRY_INTERVAL_SEC = 600
RAKUMA_HTTP_RETRY_JITTER_SEC = 120

PAUSE = 0.6
SIMULATE_DELETE = False

# browser寿命 この回数のjob処理したらrowserを作り直す
BROWSER_RESTART_EVERY = 25
# page寿命
PAGE_RESTART_EVERY = 10

FETCH_TIMEOUT_MS = 30000

# entities:search の応答本文の受信完了を待つ上限（"B: before json()" からの秒数）。
# resp.json() は受信完了イベント(loadingFinished/loadingFailed)を時間制限なしで待つため、
# それが届かないと永久に戻らない（各VPSで3日に十数回発生）。正常時の B→C は p99=1秒・最大21秒。
BODY_FINISH_TIMEOUT_SEC = 30
BODY_FINISH_POLL_MS = 100

# =========================
# SQL
# =========================
from apps.inventory import rakuma_lane as lane, source_methods as sm
from apps.adapters import web_transport
from contextlib import nullcontext

SQL_PICK_JOBS = f"""
UPDATE trx.scrape_job
SET
    status = 'running',
    worker_name = ?,
    locked_at = ?,
    error_message = NULL
OUTPUT
    inserted.job_id,
    inserted.job_kind,
    inserted.job_payload,
    inserted.current_page
WHERE job_id = (
    SELECT TOP (1) job_id
    FROM trx.scrape_job WITH (UPDLOCK, READPAST, ROWLOCK)
    WHERE NOT {lane.RESERVED}
      AND (status IN ('pending','pending2')
       OR (status = 'retry_wait' AND locked_at <= ?))
    ORDER BY created_at, job_id
);
"""

SQL_MARK_DONE = """
UPDATE trx.scrape_job
SET
    status = 'done',
    finished_at = ?,
    fetched_pages = ?,
    fetched_items = ?,
    current_page = NULL
WHERE job_id = ?;
"""

SQL_MARK_ERROR = """
UPDATE trx.scrape_job
SET
    status = 'error',
    finished_at = ?,
    error_message = ?
WHERE job_id = ?;
"""

# 自分が実行中（running）のジョブだけを再試行待ちに戻す。
# watchdog が先に pending へ戻していた場合などは0件更新となり、二重に投入されない。
SQL_MARK_RETRY_WAIT = """
UPDATE trx.scrape_job
SET
    status = 'retry_wait',
    locked_at = ?,
    job_payload = ?,
    error_message = ?
WHERE job_id = ?
  AND status = 'running'
  AND worker_name = ?;
"""

# =========================
# 対策(10): swapチェック（Linuxのみ）
# =========================
def warn_if_no_swap():
    if os.name != "posix":
        return
    try:
        # /proc/swaps が空なら swapなし
        with open("/proc/swaps", "r", encoding="utf-8") as f:
            lines = f.read().strip().splitlines()
        if len(lines) <= 1:
            print("[WARN] swap が有効ではありません（VPSでrenderer timeoutが出やすい）", flush=True)
        else:
            print("[INFO] swap 有効", flush=True)
    except Exception:
        # 読めない環境もあるので黙る
        pass


def get_vendor_item_prices_batch(conn, vendor_name: str, vendor_item_ids: List[str]) -> Dict[str, Optional[int]]:
    if not vendor_item_ids:
        return {}

    placeholders = ",".join("?" for _ in vendor_item_ids)
    sql = f"""
        SELECT vendor_item_id, price
        FROM [trx].[vendor_item]
        WHERE vendor_name = ? AND vendor_item_id IN ({placeholders})
    """
    params = [vendor_name] + vendor_item_ids
    out: Dict[str, Optional[int]] = {}

    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        for vid, price in cur.fetchall():
            out[str(vid)] = int(price) if price is not None else None
    finally:
        try:
            cur.close()
        except Exception:
            pass

    for v in vendor_item_ids:
        out.setdefault(v, None)
    return out


def get_vendor_item_dates_batch(conn, vendor_name: str, vendor_item_ids: List[str]) -> Dict[str, Tuple[Optional[datetime], Optional[datetime]]]:
    """
    既存の vendor_created_at / vendor_updated_at を取得する。
    ラクマの検索一覧にはこれらの日時情報が含まれないため、
    upsert_vendor_items() のMERGE（UPDATE時にCOALESCEせず直接上書きする仕様）で
    既存値がNULLに潰されないよう、再スクレイプ時は既存値をそのまま渡し戻す。
    """
    if not vendor_item_ids:
        return {}

    placeholders = ",".join("?" for _ in vendor_item_ids)
    sql = f"""
        SELECT vendor_item_id, vendor_created_at, vendor_updated_at
        FROM [trx].[vendor_item]
        WHERE vendor_name = ? AND vendor_item_id IN ({placeholders})
    """
    params = [vendor_name] + vendor_item_ids
    out: Dict[str, Tuple[Optional[datetime], Optional[datetime]]] = {}

    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        for vid, created, updated in cur.fetchall():
            out[str(vid)] = (created, updated)
    finally:
        try:
            cur.close()
        except Exception:
            pass

    for v in vendor_item_ids:
        out.setdefault(v, (None, None))
    return out


# =========================
# eBay side-effects
# =========================

def handle_price_change_side_effects(
    conn,
    sku: str,
    vendor_name: str,
    old_price: int,
    new_price_jpy: int,
    *,
    mode: str,
    low_usd_target: float,
    high_usd_target: float,
) -> None:

    # ─────────────────────────────
    # ① クリア前の状態取得
    # ─────────────────────────────
    try:
        with conn.cursor() as cursor:
            select_sql = """
            SELECT 出品状況, 出品状況詳細, last_updated_str, last_ng_at
            FROM trx.vendor_item
            WHERE vendor_name = ?
            AND vendor_item_id = ?
            """
            cursor.execute(select_sql, vendor_name, sku)
            row = cursor.fetchone()
    finally:
        try:
            cursor.close()
        except Exception:
            pass

    if row is None:
        raise RuntimeError(f"vendor_item not found: {vendor_name} / {sku}")

    before_status, before_detail, before_updated, before_ng = row

    # ─────────────────────────────
    # ② 古い更新の判定でクリア
    # メルカリ: last_updated_str に「○ヶ月前 / ○か月前 / 半年以上前」を含むかの文字列一致。
    # ラクマ: 表記も閾値もメルカリと異なる（1ヶ月前まではOK、2ヶ月前以上・年単位がNG）ため、
    #         同じ文字列一致を流用せず、既存の is_rakuma_update_too_old() 判定をそのまま使う。
    # ─────────────────────────────
    if before_updated is not None:
        s = str(before_updated)

        if vendor_name == "ラクマ":
            is_stale = bool(is_rakuma_update_too_old(s))
        else:
            is_stale = ("ヶ月前" in s) or ("か月前" in s) or ("半年以上前" in s)

        if is_stale:

            # 変更前状態を表示（デバッグ用）
            print(
                f"[CLEAR BEFORE] sku={sku} "
                f"出品状況={before_status} "
                f"出品状況詳細={before_detail} "
                f"last_updated_str={before_updated} "
                f"last_ng_at={before_ng}",
                flush=True,
            )

            update_sql = """
            UPDATE trx.vendor_item
            SET
                出品状況 = NULL,
                出品状況詳細 = NULL,
                last_updated_str = NULL,
                last_ng_at = NULL
            WHERE vendor_name = ?
            AND vendor_item_id = ?
            """
            with conn.cursor() as cursor:
                cursor.execute(update_sql, vendor_name, sku)
            conn.commit()

            print(f"[CLEAR DONE] sku={sku}", flush=True)


    # ─────────────────────────────
    # ③ USDレンジ計算
    # 範囲は出品しているアカウント自身の価格行（新規出品の範囲と同じ。2026-11-24）。
    # 引数の low/high_usd_target（収集範囲）は、その価格行が無い出品だけに使う。
    # ─────────────────────────────
    low_usd_target, high_usd_target, range_basis = listing_price_range(
        conn, vendor_name, sku, low_usd_target, high_usd_target,
    )
    price_options = {}
    if mode == "DDP_BAG":
        from apps.common.small_shoulder import stored_shipping
        price_options["bag_shipping_jpy"] = stored_shipping(conn, vendor_name, sku)
    usd = compute_start_price_usd(
        new_price_jpy,
        mode,
        low_usd_target,
        high_usd_target,
        **price_options,
    )

    # ─────────────────────────────
    # ④ 範囲外 → 削除
    # ─────────────────────────────
    if usd is None:
        print(
            f"[PRICE OUT] {sku}: {old_price} -> {new_price_jpy} JPY "
            f"(range=${low_usd_target}-{high_usd_target} {range_basis})",
            flush=True,
        )
        handle_listing_delete(conn, sku, vendor_name,"価格範囲外",)
        return

    # ─────────────────────────────
    # ⑤ 範囲内 → 価格更新
    # ─────────────────────────────
    print(
        f"[PRICE CHANGE] {sku}: "
        f"{old_price} -> {new_price_jpy} JPY / USD={usd} "
        f"(last_updated_str={before_updated})",
        flush=True,
    )


    handle_listing_price_update(conn, sku, vendor_name, usd)

    if EXIT_AFTER_PRICE_UPDATE:
        sys.exit(0)


# =========================
# vendor_item UPSERT
# =========================
def upsert_vendor_items(conn, rows: List[Dict[str, Any]], now) -> int:
    print(f"[UPSERT] begin rows={len(rows)} now={now}", flush=True)
    if not rows:
        return 0

    sql = """
MERGE [trx].[vendor_item] WITH (HOLDLOCK) AS T
USING (SELECT ? AS vendor_name, ? AS vendor_item_id) AS S
ON (T.[vendor_name] = S.vendor_name AND T.[vendor_item_id] = S.vendor_item_id)

WHEN MATCHED THEN
  UPDATE SET
    T.[status]          = ?,
    T.[preset]          = ?,
    T.[title_jp]        = ?,
    T.[last_checked_at] = ?,
    T.[prev_price] = CASE
                       WHEN (T.[price] <> ? OR
                            (T.[price] IS NULL AND ? IS NOT NULL) OR
                            (T.[price] IS NOT NULL AND ? IS NULL))
                         THEN T.[price]
                       ELSE T.[prev_price]
                     END,
    T.[price] = COALESCE(?, T.[price]),
    T.[vendor_created_at] = ?,
    T.[vendor_updated_at] = ?,
    T.[vendor_page] = COALESCE(?, T.[vendor_page]),
    T.[item_condition_id] = COALESCE(?, T.[item_condition_id])
WHEN NOT MATCHED THEN
  INSERT (
      [vendor_name],
      [vendor_item_id],
      [status],
      [preset],
      [title_jp],
      [vendor_page],
      [item_condition_id], 
      [created_at],
      [last_checked_at],
      [price],
      [prev_price],
      [vendor_created_at],
      [vendor_updated_at]
  )
  VALUES (
      ?, ?, ?, ?, ?,?,
      ?, ?, ?, ?, NULL,
      ?, ?
  );
"""

    MAX_RETRY = 3
    vendor_name_type = (pyodbc.SQL_WVARCHAR, 50, 0)
    vendor_item_id_type = (pyodbc.SQL_WVARCHAR, 100, 0)
    status_type = (pyodbc.SQL_WVARCHAR, 50, 0)
    preset_type = (pyodbc.SQL_WVARCHAR, 100, 0)
    title_type = (pyodbc.SQL_WVARCHAR, 255, 0)
    datetime_type = (pyodbc.SQL_TYPE_TIMESTAMP, 27, 7)
    integer_type = (pyodbc.SQL_INTEGER, 10, 0)
    # Keep all 26 ODBC declarations stable across different string lengths and NULLs.
    input_sizes = (
        vendor_name_type, vendor_item_id_type,
        # UPDATE
        status_type, preset_type, title_type, datetime_type,
        integer_type, integer_type, integer_type, integer_type,
        datetime_type, datetime_type, integer_type, integer_type,
        # INSERT
        vendor_name_type, vendor_item_id_type, status_type, preset_type, title_type,
        integer_type, integer_type, datetime_type, datetime_type, integer_type,
        datetime_type, datetime_type,
    )

    for attempt in range(1, MAX_RETRY + 1):

        cursor = conn.cursor()
        BATCH_SIZE = 25
        count = 0

        try:
            cursor.setinputsizes(input_sizes)
            for r in rows:
                params = (
                    r["vendor_name"],
                    r["vendor_item_id"],

                    # UPDATE
                    r["status"],
                    r["preset"],
                    r["title_jp"],
                    now,
                    r["price"], r["price"], r["price"],
                    r["price"],
                    r["vendor_created_at"],
                    r["vendor_updated_at"],
                    r.get("vendor_page"),  
                    r.get("item_condition_id"),   #
                    # INSERT
                    r["vendor_name"],
                    r["vendor_item_id"],
                    r["status"],
                    r["preset"],
                    r["title_jp"],
                    r.get("vendor_page"),
                    r.get("item_condition_id"),    
                    now,
                    now,
                    r["price"],
                    r["vendor_created_at"],
                    r["vendor_updated_at"],
                )

                cursor.execute(sql, params)
                count += 1

                if count % BATCH_SIZE == 0:
                    conn.commit()

            conn.commit()
            print(f"[UPSERT] done rows={len(rows)}", flush=True)
            return len(rows)

        except pyodbc.Error as e:
            if "1205" in str(e):
                print(f"[DEADLOCK RETRY] attempt={attempt}", flush=True)
                conn.rollback()
                time.sleep(0.5 * attempt)
                continue
            else:
                conn.rollback()
                raise
        finally:
            try:
                cursor.close()
            except Exception:
                pass


    raise RuntimeError("upsert_vendor_items failed after retries")

# ===== URLヘルパ =====
def add_or_replace_query(url: str, **params) -> str:
    u = urlparse(url)
    q = dict(parse_qsl(u.query, keep_blank_values=True))
    for k, v in params.items():
        if v is None:
            q.pop(k, None)
        else:
            q[k] = str(v)
    return urlunparse((u.scheme, u.netloc, u.path, u.params, urlencode(q, doseq=True), u.fragment))


def page_url(base_url: str, idx_zero_based: int) -> str:
    # 1ページ目＝そのまま、それ以降は page_token=v1:{n}
    return base_url if idx_zero_based == 0 else add_or_replace_query(base_url, page_token=f"v1:{idx_zero_based}")

def release_job(conn, job_id):
    cur = conn.cursor()
    try:
        sql = """
        UPDATE trx.scrape_job
        SET
            status = 'pending',
            worker_name = NULL,
            locked_at = NULL,
            finished_at = NULL,
            error_message = NULL
        WHERE job_id = ?
        """
        cur.execute(sql, job_id)
        conn.commit()
    finally:
        try:
            cur.close()
        except Exception:
            pass

def handle_rakuma_http_error(conn, job_id, payload: dict, e: RakumaHttpError):
    """
    ラクマ検索のHTTPエラーで止まったジョブを片付ける。
    一時的なエラー（503など）で再試行回数が残っていれば retry_wait にし、待ち時間の後に別ワーカーも含めて取り直す。
    再試行を使い切った場合と再試行対象外のステータスは error にする（inventory_loop がサイクル終了時に通知する）。
    再試行は1ページ目からやり直す（upsert・出品削除は同じ内容を再実行しても結果が変わらない）。
    再試行回数は job_payload の http_retry_count に持つ。
    """
    retry_count = int(payload.get("http_retry_count", 0))
    now = now_jst()
    cur = conn.cursor()
    try:
        if e.transient and retry_count < RAKUMA_HTTP_RETRY_MAX:
            payload["http_retry_count"] = retry_count + 1
            retry_at = now + timedelta(
                seconds=RAKUMA_HTTP_RETRY_INTERVAL_SEC + random.uniform(0.0, RAKUMA_HTTP_RETRY_JITTER_SEC)
            )
            msg = f"[RETRY_WAIT {retry_count + 1}/{RAKUMA_HTTP_RETRY_MAX}] {e}"
            cur.execute(
                SQL_MARK_RETRY_WAIT,
                retry_at, json.dumps(payload, ensure_ascii=False), msg[:4000], job_id, WORKER_NAME,
            )
            updated = cur.rowcount
            conn.commit()
            print(
                f"[JOB RETRY_WAIT] id={job_id} retry={retry_count + 1}/{RAKUMA_HTTP_RETRY_MAX} "
                f"retry_at={retry_at:%Y-%m-%d %H:%M:%S} updated={updated}",
                flush=True,
            )
        else:
            reason = "再試行を使い切った" if e.transient else "再試行対象外"
            msg = f"[{reason} retry={retry_count}/{RAKUMA_HTTP_RETRY_MAX}] {e}"
            cur.execute(SQL_MARK_ERROR, now, msg[:4000], job_id)
            conn.commit()
            print(f"[JOB ERROR] id={job_id} {msg}", flush=True)
    finally:
        try:
            cur.close()
        except Exception:
            pass

    # DB更新に失敗した場合は statusファイルを残し、watchdog の再投入に任せる（release_job と同じ考え方）
    remove_status_file()

def fetch_page_json_bk(page, url, conn, job_id):
    print("************* evaluate版2 *************", flush=True)

    page.add_init_script("""
    (function() {
        const origOpen = XMLHttpRequest.prototype.open;
        const origSend = XMLHttpRequest.prototype.send;

        XMLHttpRequest.prototype.open = function(method, url) {
            this._url = url;
            return origOpen.apply(this, arguments);
        };

        XMLHttpRequest.prototype.send = function() {
            this.addEventListener('load', function() {
                try {
                    if (this._url && this._url.includes('entities:search')) {
                        const json = JSON.parse(this.responseText);
                        window.__SEARCH_DATA__ = json;
                    }
                } catch (e) {}
            });
            return origSend.apply(this, arguments);
        };
    })();
    """)

    try:
        page.goto(url, wait_until="commit", timeout=FETCH_TIMEOUT_MS)
    except Exception:
        raise RuntimeError("BROWSER_BROKEN")
    page.wait_for_timeout(1000)


    data = None
    for _ in range(20):
        data = page.evaluate("() => window.__SEARCH_DATA__")
        if data:
            break
        page.wait_for_timeout(500)

    if not data:
        raise RuntimeError("FETCH_TIMEOUT")

    return data

def fetch_page_json_new(page, url, conn, job_id):

    json_data = fetch_json_core(
        page,
        url,
        lambda r: "entities:search" in r.url
    )

    return json_data

def fetch_page_json_api(url, job_id):
    """
    api 方式の1ページ取得。失敗はすべて RuntimeError("FETCH_TIMEOUT: ...") にして呼び出し元へ送出する。
    これはブラウザ方式の取得失敗と同じ扱いで、ジョブは pending へ戻り（release_job）、
    そのページの結果を「0件」「売り切れなし」として使うことはない。
    """
    global _search_api_fail_streak
    from apps.adapters.mercari_search_api import fetch_search_json, SearchApiBlocked, SearchApiError

    begin_browser_wait(job_id)  # 呼び出しが戻らない場合の watchdog の記録用（api 方式ではブラウザは無い）
    try:
        sm.note(sm.REQUESTS)
        json_data = fetch_search_json(url)
    except SearchApiBlocked as e:
        sm.failure(e, url, search_api_block.status_from_message(str(e)))
        _write_flag_file(SEARCH_API_BLOCKED_FILE, f"job={job_id} {e}")
        print(f"[SEARCH_API][BLOCKED] {e} → {SEARCH_API_BLOCKED_FILE} を置き、M/MS検索を停止", flush=True)
        # 全台で停止を共有し、15分後から1台が自動確認する（apps/adapters/search_api_block.py。2026-11-22）。
        # 記録に失敗しても、待機中の on_blocked_wait が記録し直す
        try:
            print(f"[SEARCH_API][BLOCKED] 停止の記録: {search_api_block.register_block(search_api_block.status_from_message(str(e)))}",
                  flush=True)
        except Exception as db_e:
            print(f"[SEARCH_API][BLOCKED] 停止の記録に失敗（待機中に記録し直す）: {db_e}", flush=True)
        raise RuntimeError(f"FETCH_TIMEOUT: SEARCH_API_BLOCKED {e}")
    except SearchApiError as e:
        if sm.SEARCH_METHOD.get() == sm.REQUESTS:
            raise ValueError(f"REQUESTS固定の検索失敗: {e}") from e
        _search_api_fail_streak += 1
        print(f"[SEARCH_API][ERROR] streak={_search_api_fail_streak} {e}", flush=True)
        if _search_api_fail_streak >= SEARCH_API_FALLBACK_AFTER:
            _write_flag_file(SEARCH_API_FALLBACK_FILE, f"job={job_id} 連続{_search_api_fail_streak}回失敗 {e}")
            print(f"[SEARCH_API][FALLBACK] {SEARCH_API_FALLBACK_FILE} を置き、ブラウザ方式に戻す", flush=True)
        raise RuntimeError(f"FETCH_TIMEOUT: SEARCH_API_ERROR {e}")
    finally:
        end_browser_wait()

    _search_api_fail_streak = 0
    return json_data


def _probe_search_api() -> bool:
    """停止の自動確認: 検索APIを1回だけ呼ぶ（ファイルは置かない）。200 で items のある応答なら True。"""
    from apps.adapters.mercari_search_api import fetch_search_json
    try:
        fetch_search_json(search_api_block.PROBE_URL)
        return True
    except Exception as e:
        print(f"[SEARCH_API][PROBE] 応答NG: {type(e).__name__}: {str(e)[:200]}", flush=True)
        return False


def _search_api_probe_due() -> bool:
    try:
        return time.time() - os.path.getmtime(SEARCH_API_FALLBACK_FILE) >= SEARCH_API_PROBE_INTERVAL_SEC
    except FileNotFoundError:
        return False


def try_return_to_search_api(url, job_id):
    """
    ブラウザ方式に戻っているホストで、api 方式の1ページ取得を試す。
    成功したら search_api_fallback.txt を消して取得結果を返す（以後このホストは api 方式）。
    失敗したら None を返し、呼び出し元はそのままブラウザ方式で取得する。
    401・403・429 は fetch_page_json_api と同じく search_api_blocked.txt を置いて例外を送出する。
    """
    _write_flag_file(SEARCH_API_FALLBACK_FILE, f"job={job_id} api方式への復帰を確認")
    try:
        json_data = fetch_page_json_api(url, job_id)
    except RuntimeError as e:
        if "SEARCH_API_BLOCKED" in str(e):
            raise
        print(f"[SEARCH_API][RETURN_NG] api方式はまだ使えないためブラウザ方式を続ける: {e}", flush=True)
        return None
    try:
        os.remove(SEARCH_API_FALLBACK_FILE)
    except FileNotFoundError:
        pass  # 同じ時刻に復帰を確認した他のワーカーが先に消した
    except OSError as e:
        # mouse では他プロセスが開いているファイルの削除が WinError 32 になる（worker_status で実績あり）。
        # 取得結果は使い、ファイルは次の確認時刻に消し直す
        print(f"[SEARCH_API][RETURN] {SEARCH_API_FALLBACK_FILE} を消せない（次回の確認で再試行）: {e}", flush=True)
        return json_data
    print(f"[SEARCH_API][RETURN] api方式で取得できたため {SEARCH_API_FALLBACK_FILE} を消し、api方式に戻す", flush=True)
    return json_data


def fetch_page_json(page, url, conn, job_id):
    method = sm.SEARCH_METHOD.get()
    # 常駐ワーカーはジョブ取得時のSQL設定を優先。従来の単体呼び出しだけ.envを参照。
    auto = method == sm.AUTO or (method is None and SEARCH_FETCH_MODE == "api")
    if method == sm.REQUESTS or (auto and not os.path.exists(SEARCH_API_FALLBACK_FILE)):
        return fetch_page_json_api(url, job_id)
    if auto and _search_api_probe_due():
        json_data = try_return_to_search_api(url, job_id)
        if json_data is not None:
            return json_data
    if page is None:
        # api 方式で動いていたワーカーが、途中でブラウザ方式に戻った（search_api_fallback.txt）。
        # ブラウザを起動させるため BROWSER_BROKEN として扱う（ジョブは pending へ戻る）
        raise RuntimeError("BROWSER_BROKEN: ブラウザ未起動（api 方式からブラウザ方式へ切り替え）")

    # 受信完了（成功・失敗とも）したリクエストを記録し、完了を確認してから resp.json() を呼ぶ
    sm.note(sm.PLAYWRIGHT)
    finished_requests = set()
    def on_request_done(request):  # page.on は組み込みメソッド(set.add)を受け付けない
        finished_requests.add(request)
    page.on("requestfinished", on_request_done)
    page.on("requestfailed", on_request_done)
    try:
        return _fetch_page_json_attempts(page, url, finished_requests, job_id)
    finally:
        page.remove_listener("requestfinished", on_request_done)
        page.remove_listener("requestfailed", on_request_done)

def _fetch_page_json_attempts(page, url, finished_requests, job_id=None):

    for attempt in range(2):
        # 1回の取得（最長: 応答待ち30秒＋本文の受信完了待ち30秒＋json）の間だけ応答待ちファイルを置く
        begin_browser_wait(job_id)
        try:
            print(f"A: expect_response start {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            # 1. 応答を待機する「入れ物」だけ用意
            with page.expect_response(
                lambda r: r.request.method == "POST" and "entities:search" in r.url,
                timeout=FETCH_TIMEOUT_MS
            ) as resp_info:
                page.goto(url, wait_until="domcontentloaded", timeout=FETCH_TIMEOUT_MS)

                # 2. withを抜けてからレスポンスオブジェクトを取り出す　→　これはやめる
                # ↓をwithの中にいれる
                resp = resp_info.value

                if resp.status in sm.BLOCK_CODES:
                    sm.observe(resp.status, url, resp.headers)
                    raise PermissionError(f"Mercari API status={resp.status}")
                if resp.status != 200:
                    raise RuntimeError(f"Mercari API status={resp.status}")
                                
                print(f"B: before json() (Fetch Start) {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                deadline = time.time() + BODY_FINISH_TIMEOUT_SEC
                while resp.request not in finished_requests:
                    if time.time() > deadline:
                        raise RuntimeError(f"BODY_TIMEOUT: 応答本文が{BODY_FINISH_TIMEOUT_SEC}秒以内に受信完了しない")
                    page.wait_for_timeout(BODY_FINISH_POLL_MS)
                # json_data = resp.json(timeout=10000)
                json_data = resp.json()
                print(f"C: after json() {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

                # 3. body() ではなく json() を直接使い、かつ変数を分離
                # json_data = resp.json() 
                print(f"D: after body {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
                return json_data
 
        except PermissionError:
            raise
        except Exception as e:
            print(f"D: exception {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {type(e)} {e}")
            if attempt == 1:
                raise RuntimeError("BROWSER_BROKEN")
        finally:
            end_browser_wait()


def extract_items_from_json(json_data):

    rows = []

    items = json_data.get("items", [])

    for item in items:

        item_id = item.get("id")
        title = item.get("name")
        price = item.get("price")
        seller = item.get("sellerId")

        created = item.get("created")
        updated = item.get("updated")

        if created is not None:
            created = datetime.fromtimestamp(int(created), JST)

        if updated is not None:
            updated = datetime.fromtimestamp(int(updated), JST)

        if price is not None:
            price = int(price)

        item_condition_id = item.get("itemConditionId")
        if item_condition_id is not None:
            item_condition_id = int(item_condition_id)

        rows.append((item_id, title, price, seller, created, updated, item_condition_id))

    return rows


def search_has_next_page(json_data) -> bool:
    """
    entities:search の応答に次のページがあるか。
    meta.nextPageToken が空文字のときだけ False（最後のページ）。
    meta・キーが無い、または文字列でない値（None など）の応答は判断できないので True とし、
    従来どおり次のページを取得して0件で終わる。
    取得の失敗は呼び出し元で例外になるため、ここに来るのは正常な応答だけ。
    """
    meta = json_data.get("meta") if isinstance(json_data, dict) else None
    if not isinstance(meta, dict) or "nextPageToken" not in meta:
        print("[NEXT_PAGE] meta.nextPageToken が無い応答 → 次のページを取得して確認する", flush=True)
        return True
    token = meta["nextPageToken"]
    if not isinstance(token, str):
        print(f"[NEXT_PAGE] nextPageToken が文字列でない({token!r}) → 次のページを取得して確認する", flush=True)
        return True
    return token != ""


def validate_sold_page(data, vendor):
    # ページ全体を先に検証。途中で不整合が見つかっても先頭の出品を取り消さない。
    expected = "ITEM_TYPE_BEYOND" if vendor == "メルカリshops" else "ITEM_TYPE_MERCARI"
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        raise ValueError("売り切れ検索の応答不正")
    for item in data["items"]:
        if (not item.get("id") or item.get("status") not in ("STATUS_SOLD_OUT", "STATUS_TRADING")
                or item.get("itemType", expected) != expected):
            raise ValueError("売り切れ検索に対象外の商品があります")


def run_fetch_sold_ebay(page, start_page, payload: dict, job_id: int) -> Tuple[int, int]:

    preset_name = payload["preset"]
    vendor_name = payload["vendor_name"]
    brand_id = payload["brand_id"]
    category_id = payload["category_id"]
    mode = payload.get("mode", "DDP")
    # 検索（収集）の範囲。low/high_usd_target は既存出品の終了判定の範囲（fetch_active_ebay.py 参照）
    low_usd_target = payload["search_low_usd_target"]
    high_usd_target = payload["search_high_usd_target"]

    print(
        f"[SCRAPE START][SOLD] preset='{preset_name}' "
        f"vendor='{vendor_name}' mode='{mode}'",
        flush=True
    )

    fetched_pages = 0
    fetched_items = 0

    base_url = make_search_url(
        vendor_name=vendor_name,
        brand_id=brand_id,
        category_id=category_id,
        status="sold_out|trading",
        mode=mode,
        low_usd_target=low_usd_target,
        high_usd_target=high_usd_target,
    )

    print(f"[URL] {base_url}", flush=True)

    page_idx = start_page if start_page is not None else 0
    seen_ids: set[str] = set()
    conn = get_sql_server_connection()

    try:
        while True:
            write_status(job_id, page_idx + 1)
            if page_idx >= SOLD_MAX_PAGES:
                print(f"[STOP] reached SOLD_MAX_PAGES={SOLD_MAX_PAGES}", flush=True)
                break

            target_url = page_url(base_url, page_idx)
            print(f"[PAGE {page_idx+1}] GET {target_url}", flush=True)

            # --- ここからページ単位の try ---
            is_last_page = False
            try:
                json_data = fetch_page_json(page, target_url, conn, job_id)
                validate_sold_page(json_data, vendor_name)
                items = extract_items_from_json(json_data)
                print(f"[PAGE {page_idx+1}] scraped={len(items)}", flush=True)
                fetched_pages += 1

                if not items:
                    break

                # 次のページが無い（nextPageToken が空）なら、このページの処理後に終了する
                is_last_page = not search_has_next_page(json_data)

                rows = []

                for iid, title, price, seller, created, updated, item_condition_id in items:
                    iid = (iid or "").strip()
                    if not iid or iid in seen_ids:
                        continue
                    seen_ids.add(iid)
                    fetched_items += 1

                    rows.append({
                        "vendor_name": vendor_name,
                        "vendor_item_id": iid,
                        "status": "売り切れ",
                        "preset": preset_name,
                        "title_jp": title,
                        "price": None,
                        "vendor_created_at": created,
                        "vendor_updated_at": updated,
                    })
                    handle_listing_delete(conn, iid, vendor_name,"売り切れ")

                if rows:
                    upsert_vendor_items(conn, rows, now_jst())

            except Exception:
                # エラーのページを飛ばして成功扱いにしない。
                raise

            # ★ 3. ここでの conn.close() は削除（finallyブロックは外側に移動）

            page_idx += 1
            time.sleep(1)

            if is_last_page:
                print(f"[STOP] nextPageToken なし（最終ページ={page_idx}）", flush=True)
                break

    finally:
        # ★ 4. 全ページ終わったら（またはエラー時に）ここで確実に閉じる
        if conn:
            try:
                conn.close()
                print(f"[DB] sold_ebay connection closed.", flush=True)
            except Exception:
                pass

    print(
        f"[SCRAPE END][SOLD] preset='{preset_name}' "
        f"pages={fetched_pages} items={fetched_items}",
        flush=True
    )

    return fetched_pages, fetched_items


# ============================================================
# fetch_active_ebay scrape 本体（1 preset 分）
# ============================================================
def run_fetch_active_ebay(page, start_page, payload: dict, job_id: int) -> Tuple[int, int]:
    print(f"[ENV] host={socket.gethostname()} pid={os.getpid()} SIMULATE={SIMULATE}", flush=True)

    preset = payload["preset"]
    vendor_name = payload["vendor_name"]
    mode = payload["mode"]
    low_usd_target = float(payload["low_usd_target"])
    high_usd_target = float(payload["high_usd_target"])

    print(f"[SCRAPE START] preset={preset} vendor={vendor_name} mode={mode}", flush=True)

    total_items = 0

    # 検索は収集の範囲（search_*）。low/high_usd_target は既存出品を「価格範囲外」で終了する
    # 判定だけに使う（収集範囲を狭めても既存出品を終了させないため。fetch_active_ebay.py 参照）
    base_url = make_search_url(
        vendor_name=vendor_name,
        brand_id=payload["brand_id"],
        category_id=payload["category_id"],
        status="on_sale",
        mode=mode,
        low_usd_target=float(payload["search_low_usd_target"]),
        high_usd_target=float(payload["search_high_usd_target"]),
    )
    print(f"[URL] {base_url}", flush=True)

    page_idx = start_page if start_page is not None else 0
    conn = get_sql_server_connection()

    try:
        while True:
            write_status(job_id, page_idx + 1)
            page_start = time.time()
            url = page_url(base_url, page_idx)
            print(f"[PAGE] {page_idx+1} {url}", flush=True)

            json_data = fetch_page_json(page, url, conn, job_id)
            items = extract_items_from_json(json_data)

            print(f"[PAGE {page_idx+1}] items={len(items)}", flush=True)

            if not items:
                break

            # 次のページが無い（nextPageToken が空）なら、このページの処理後に終了する
            is_last_page = not search_has_next_page(json_data)

            total_items += len(items)

            item_ids = [iid for iid, _, _, _, _, _, _ in items]
            print(f"[F] old_price select start n={len(item_ids)}", flush=True)
            old_price_map = get_vendor_item_prices_batch(conn, vendor_name, item_ids)
            print(f"[F] old_price select done got={len(old_price_map)}", flush=True)

            cnt_skip = 0
            cnt_changed = 0
            cnt_unchanged = 0
            price_retry = {}

            for iid, title, price, seller, created, updated, item_condition_id in items:
                if price is None:
                    cnt_skip += 1
                    continue

                old_price = old_price_map.get(iid)
                if old_price is not None and old_price != price:
                    cnt_changed += 1
                    try:
                        handle_price_change_side_effects(
                            conn,
                            iid,
                            vendor_name,
                            old_price,
                            price,
                            mode=mode,
                            low_usd_target=low_usd_target,
                            high_usd_target=high_usd_target,
                        )
                    except RuntimeError as e:
                        # eBay価格更新失敗。vendor_item.price を旧価格のまま残し、次回の取得で再試行する
                        # （以前はジョブごと異常終了し、以降のページが処理されなかった）。
                        print(f"[PRICE_RETRY_PENDING] sku={iid} {old_price} -> {price} JPY: {e}", flush=True)
                        price_retry[iid] = old_price
                else:
                    cnt_unchanged += 1

            rows = [{
                "vendor_name": vendor_name,
                "vendor_item_id": iid,
                "status": "販売中",
                "preset": preset,
                "title_jp": title,
                "vendor_page": page_idx+1,
                "price": price_retry.get(iid, price),
                "vendor_created_at": created,
                "vendor_updated_at": updated,
                "item_condition_id": item_condition_id,
            } for iid, title, price, seller, created, updated, item_condition_id in items]

            now = now_jst()
            print(f"[G] upsert start rows={len(rows)} now={now}", flush=True)
            upsert_vendor_items(conn, rows, now)
            print("[G] upsert done", flush=True)

            print(
                f"[PAGE {page_idx+1} RESULT] "
                f"upserted={len(rows)} skip={cnt_skip} changed={cnt_changed} unchanged={cnt_unchanged}",
                flush=True
            )

            elapsed = time.time() - page_start
            TARGET = 8.0
            if elapsed < TARGET:
                time.sleep((TARGET - elapsed) + random.uniform(0.0, 5.0))

            page_idx += 1
            time.sleep(1)

            if is_last_page:
                print(f"[STOP] nextPageToken なし（最終ページ={page_idx}）", flush=True)
                break

    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    print(f"[SCRAPE END] preset={preset}", flush=True)
    return page_idx, total_items




# ============================================================
# fetch_active_rakuma scrape 本体（1 preset 分）
# Playwright/Selenium不使用: 検索結果ページをHTTP GETするのみ。
# 商品詳細ページへはアクセスしない（購入申請あり/なし判定もしない）。
# ============================================================
def run_fetch_active_rakuma(payload: dict, job_id: int) -> Tuple[int, int]:
    print(f"[ENV] host={socket.gethostname()} pid={os.getpid()} SIMULATE={SIMULATE}", flush=True)

    preset = payload["preset"]
    vendor_name = payload["vendor_name"]
    mode = payload["mode"]
    low_usd_target = float(payload["low_usd_target"])
    high_usd_target = float(payload["high_usd_target"])

    print(f"[SCRAPE START][RAKUMA] preset={preset} vendor={vendor_name} mode={mode}", flush=True)

    total_items = 0

    # 検索は収集の範囲（search_*）。low/high_usd_target は既存出品を「価格範囲外」で終了する
    # 判定だけに使う（収集範囲を狭めても既存出品を終了させないため。fetch_active_ebay.py 参照）
    base_url = make_search_url(
        vendor_name=vendor_name,
        brand_id=payload["brand_id"],
        category_id=payload["category_id"],
        status="on_sale",
        mode=mode,
        low_usd_target=float(payload["search_low_usd_target"]),
        high_usd_target=float(payload["search_high_usd_target"]),
    )
    print(f"[URL] {base_url}", flush=True)

    page_idx = 0
    conn = get_sql_server_connection()

    try:
        while True:
            write_status(job_id, page_idx + 1)
            page_start = time.time()
            url = rakuma_page_url(base_url, page_idx)
            print(f"[PAGE] {page_idx+1} {url}", flush=True)

            html = fetch_rakuma_search_html(url)
            items = extract_items_from_rakuma_html(html) if html is not None else []

            print(f"[PAGE {page_idx+1}] items={len(items)}", flush=True)

            if not items:
                break

            total_items += len(items)

            item_ids = [it["vendor_item_id"] for it in items]
            existing_dates = get_vendor_item_dates_batch(conn, vendor_name, item_ids)

            # 価格変化の検知 → 既存メルカリと同じ handle_price_change_side_effects() を流用。
            # last_updated_str に「ヶ月前」等が入っている（=前回heavy時点で古い更新扱いだった）
            # 商品の価格が変わっていれば、出品者が商品を動かしたとみなして
            # 出品状況/出品状況詳細/last_updated_str/last_ng_at をクリアし、
            # 次回の候補抽出・heavy_check_detailで再評価できる状態に戻す。
            old_price_map = get_vendor_item_prices_batch(conn, vendor_name, item_ids)
            cnt_changed = 0
            cnt_unchanged = 0
            price_retry = {}
            for it in items:
                iid = it["vendor_item_id"]
                price = it["price"]
                if price is None:
                    continue
                old_price = old_price_map.get(iid)
                if old_price is not None and old_price != price:
                    cnt_changed += 1
                    try:
                        handle_price_change_side_effects(
                            conn, iid, vendor_name, old_price, price,
                            mode=mode, low_usd_target=low_usd_target, high_usd_target=high_usd_target,
                        )
                    except RuntimeError as e:
                        # eBay価格更新失敗。vendor_item.price を旧価格のまま残し、次回の取得で再試行する。
                        print(f"[PRICE_RETRY_PENDING] sku={iid} {old_price} -> {price} JPY: {e}", flush=True)
                        price_retry[iid] = old_price
                else:
                    cnt_unchanged += 1
            print(f"[PAGE {page_idx+1}] price changed={cnt_changed} unchanged={cnt_unchanged}", flush=True)

            rows = []
            for it in items:
                iid = it["vendor_item_id"]
                existing_created, existing_updated = existing_dates.get(iid, (None, None))
                rows.append({
                    "vendor_name": vendor_name,
                    "vendor_item_id": iid,
                    "status": "販売中",
                    "preset": preset,
                    "title_jp": it["title_jp"],
                    "vendor_page": page_idx + 1,
                    "price": price_retry.get(iid, it["price"]),
                    # 検索一覧からは取得不可。既存行があれば既存値を保持し、
                    # 新規行はNULLのまま（publish時の詳細取得で埋まる想定）。
                    "vendor_created_at": existing_created,
                    "vendor_updated_at": existing_updated,
                    "item_condition_id": None,
                })

            now = now_jst()
            print(f"[G] upsert start rows={len(rows)} now={now}", flush=True)
            upsert_vendor_items(conn, rows, now)
            print("[G] upsert done", flush=True)

            print(f"[PAGE {page_idx+1} RESULT] upserted={len(rows)}", flush=True)

            elapsed = time.time() - page_start
            TARGET = 8.0
            if elapsed < TARGET:
                time.sleep((TARGET - elapsed) + random.uniform(0.0, 5.0))

            page_idx += 1
            time.sleep(1)

    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    print(f"[SCRAPE END][RAKUMA] preset={preset}", flush=True)
    return page_idx, total_items


# ============================================================
# fetch_sold_rakuma scrape 本体（1 preset 分）
# Playwright/Selenium不使用: 検索結果ページをHTTP GETするのみ。
# 商品詳細ページへはアクセスしない。
# ============================================================
def run_fetch_sold_rakuma(payload: dict, job_id: int) -> Tuple[int, int]:
    preset_name = payload["preset"]
    vendor_name = payload["vendor_name"]
    brand_id = payload["brand_id"]
    category_id = payload["category_id"]
    mode = payload.get("mode", "DDP")
    # 検索（収集）の範囲。low/high_usd_target は既存出品の終了判定の範囲（fetch_active_ebay.py 参照）
    low_usd_target = payload["search_low_usd_target"]
    high_usd_target = payload["search_high_usd_target"]

    print(
        f"[SCRAPE START][SOLD][RAKUMA] preset='{preset_name}' "
        f"vendor='{vendor_name}' mode='{mode}'",
        flush=True
    )

    fetched_pages = 0
    fetched_items = 0

    base_url = make_search_url(
        vendor_name=vendor_name,
        brand_id=brand_id,
        category_id=category_id,
        status="sold",
        mode=mode,
        low_usd_target=low_usd_target,
        high_usd_target=high_usd_target,
    )
    print(f"[URL] {base_url}", flush=True)

    page_idx = 0
    seen_ids: set[str] = set()
    conn = get_sql_server_connection()

    try:
        while True:
            write_status(job_id, page_idx + 1)
            if page_idx >= SOLD_MAX_PAGES:
                print(f"[STOP] reached SOLD_MAX_PAGES={SOLD_MAX_PAGES}", flush=True)
                break

            target_url = rakuma_page_url(base_url, page_idx)
            print(f"[PAGE {page_idx+1}] GET {target_url}", flush=True)

            # 取得の失敗はジョブの失敗としてそのまま送出する（再試行・error はジョブ側で扱う）。
            # 以前は下の try で握りつぶしてジョブを done にしており、取得できなかったページの
            # 売り切れを検知できないまま「正常に0件」と区別がつかなかった。
            # 404（ページ範囲外）は None が返り、正常な0件として終了する。
            html = fetch_rakuma_search_html(target_url)
            items = extract_items_from_rakuma_html(html) if html is not None else []
            print(f"[PAGE {page_idx+1}] scraped={len(items)}", flush=True)
            fetched_pages += 1

            if not items:
                break

            try:
                new_ids = []
                for it in items:
                    iid = (it["vendor_item_id"] or "").strip()
                    if not iid or iid in seen_ids:
                        continue
                    seen_ids.add(iid)
                    new_ids.append((iid, it))

                fetched_items += len(new_ids)

                existing_dates = get_vendor_item_dates_batch(
                    conn, vendor_name, [iid for iid, _ in new_ids]
                )

                rows = []
                for iid, it in new_ids:
                    existing_created, existing_updated = existing_dates.get(iid, (None, None))
                    rows.append({
                        "vendor_name": vendor_name,
                        "vendor_item_id": iid,
                        "status": "売り切れ",
                        "preset": preset_name,
                        "title_jp": it["title_jp"],
                        "price": None,
                        "vendor_created_at": existing_created,
                        "vendor_updated_at": existing_updated,
                    })
                    handle_listing_delete(conn, iid, vendor_name, "売り切れ")

                if rows:
                    upsert_vendor_items(conn, rows, now_jst())

            except Exception as e:
                print(f"[WARN] page error page={page_idx+1}: {e}", flush=True)

            page_idx += 1
            time.sleep(1)

    finally:
        if conn:
            try:
                conn.close()
                print(f"[DB] sold_rakuma connection closed.", flush=True)
            except Exception:
                pass

    print(
        f"[SCRAPE END][SOLD][RAKUMA] preset='{preset_name}' "
        f"pages={fetched_pages} items={fetched_items}",
        flush=True
    )

    return fetched_pages, fetched_items


# ============================================================
# Yahoo!フリマ（vendor_name='ＰａｙＰａｙフリマ'）1 preset 分
# Playwright/Selenium不使用: 検索APIをHTTP GETするのみ（apps/adapters/yahoo_fleamarket.py）。
# 検索の brandIds は子ブランドも返すため、保存する preset は商品のブランドから決める
# （resolve_item_preset。親ブランドの検索で見つかった Grand Seiko は グランドセイコーの preset で保存する）。
# preset の決まらない商品（FURLA配下のALBA など）は保存しない。
# ============================================================
YAHOO_PAGE_TARGET_SEC = 8.0


def load_yahoo_preset_map(conn) -> Tuple[Dict[Tuple[int, int], str], Dict[int, str]]:
    """
    mst.presets_lookup の ＰａｙＰａｙフリマ 分から
    ({(Yahoo!フリマのブランドID, カテゴリーID): preset}, {カテゴリーID: カテゴリーグループ})。
    Yahoo!フリマのカテゴリーIDは1つのグループにだけ属する（腕時計・レンズ・製図用品などの判定を選ぶのに使う）。
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT brand_id, category_id, preset, category_group FROM mst.presets_lookup WITH (NOLOCK) WHERE vendor_name = ?",
            yahoo.VENDOR_NAME,
        )
        rows = cur.fetchall()
    return ({(int(b), int(c)): p for b, c, p, _ in rows},
            {int(c): g for _, c, _, g in rows})


def _yahoo_resolve_page(items, category_id: int, preset_map, job_preset: str, search_brand_id: int,
                        category_group: Optional[str]):
    """商品ごとに preset を決める。(保存する商品と preset の組の一覧, 付け替え件数, 保存しない件数)"""
    kept = []
    moved = 0
    skipped = 0
    for it in items:
        preset, reason = yahoo.resolve_item_preset(
            it["brand_id"], it["title_jp"], category_id, preset_map, search_brand_id, category_group
        )
        if preset is None:
            skipped += 1
            print(f"[YAHOO SKIP] {it['vendor_item_id']} {reason} brand={it['brand_name']} title={(it['title_jp'] or '')[:40]}", flush=True)
            continue
        if preset != job_preset:
            moved += 1
            print(f"[YAHOO PRESET] {it['vendor_item_id']} {job_preset} → {preset} ({reason}) brand={it['brand_name']}", flush=True)
        kept.append((it, preset))
    return kept, moved, skipped


def run_fetch_active_yahoo(payload: dict, job_id: int) -> Tuple[int, int]:
    print(f"[ENV] host={socket.gethostname()} pid={os.getpid()} SIMULATE={SIMULATE}", flush=True)

    preset = payload["preset"]
    vendor_name = payload["vendor_name"]
    mode = payload["mode"]
    low_usd_target = float(payload["low_usd_target"])
    high_usd_target = float(payload["high_usd_target"])
    category_id = int(payload["category_id"])
    # 検索は収集の範囲（search_*）。low/high_usd_target は価格変化時の終了判定だけに使う
    min_cost, max_cost = compute_cost_range_jpy_from_usd_range(
        mode=mode,
        low_usd_target=float(payload["search_low_usd_target"]),
        high_usd_target=float(payload["search_high_usd_target"]),
    )

    print(f"[SCRAPE START][YAHOO] preset={preset} vendor={vendor_name} mode={mode} price={min_cost}〜{max_cost}", flush=True)

    total_items = 0
    page_idx = 0
    conn = get_sql_server_connection()

    try:
        preset_map, group_by_category = load_yahoo_preset_map(conn)
        category_group = group_by_category.get(category_id)
        while True:
            offset = page_idx * yahoo.SEARCH_PAGE_SIZE
            if offset >= yahoo.SEARCH_OFFSET_LIMIT:
                print(f"[STOP] offset上限 {yahoo.SEARCH_OFFSET_LIMIT}", flush=True)
                break
            write_status(job_id, page_idx + 1)
            page_start = time.time()
            params = yahoo.search_params(
                brand_id=payload["brand_id"], category_id=category_id, status="open",
                min_price=min_cost, max_price=max_cost, offset=offset,
            )
            items, total = yahoo.fetch_search_page(params)
            print(f"[PAGE {page_idx+1}] offset={offset} items={len(items)} total={total}", flush=True)

            if not items:
                break

            total_items += len(items)
            kept, moved, skipped = _yahoo_resolve_page(items, category_id, preset_map, preset, int(payload["brand_id"]),
                                                       category_group)

            item_ids = [it["vendor_item_id"] for it, _ in kept]
            existing_dates = get_vendor_item_dates_batch(conn, vendor_name, item_ids)

            # 価格変化の検知（ラクマと同じく handle_price_change_side_effects を流用）
            old_price_map = get_vendor_item_prices_batch(conn, vendor_name, item_ids)
            cnt_changed = 0
            price_retry = {}
            for it, _ in kept:
                iid = it["vendor_item_id"]
                price = it["price"]
                old_price = old_price_map.get(iid)
                if price is not None and old_price is not None and old_price != price:
                    cnt_changed += 1
                    try:
                        handle_price_change_side_effects(
                            conn, iid, vendor_name, old_price, price,
                            mode=mode, low_usd_target=low_usd_target, high_usd_target=high_usd_target,
                        )
                    except RuntimeError as e:
                        print(f"[PRICE_RETRY_PENDING] sku={iid} {old_price} -> {price} JPY: {e}", flush=True)
                        price_retry[iid] = old_price

            rows = []
            for it, item_preset in kept:
                iid = it["vendor_item_id"]
                existing_created, existing_updated = existing_dates.get(iid, (None, None))
                rows.append({
                    "vendor_name": vendor_name,
                    "vendor_item_id": iid,
                    "status": "販売中",
                    "preset": item_preset,
                    "title_jp": it["title_jp"],
                    "vendor_page": page_idx + 1,
                    "price": price_retry.get(iid, it["price"]),
                    # 検索結果に更新日時は無い。既存行の値を保持し、新規行は出品時の詳細取得で埋める（ラクマと同じ）
                    "vendor_created_at": existing_created,
                    "vendor_updated_at": existing_updated,
                    "item_condition_id": it["item_condition_id"],
                })

            now = now_jst()
            upsert_vendor_items(conn, rows, now)
            print(
                f"[PAGE {page_idx+1} RESULT] upserted={len(rows)} preset付け替え={moved} 保存しない={skipped} "
                f"price changed={cnt_changed}",
                flush=True,
            )

            page_idx += 1
            if len(items) < yahoo.SEARCH_PAGE_SIZE:
                break

            elapsed = time.time() - page_start
            if elapsed < YAHOO_PAGE_TARGET_SEC:
                time.sleep((YAHOO_PAGE_TARGET_SEC - elapsed) + random.uniform(0.0, 5.0))

    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    print(f"[SCRAPE END][YAHOO] preset={preset}", flush=True)
    return page_idx, total_items


def run_fetch_sold_yahoo(payload: dict, job_id: int) -> Tuple[int, int]:
    preset_name = payload["preset"]
    vendor_name = payload["vendor_name"]
    mode = payload.get("mode", "DDP")
    category_id = int(payload["category_id"])
    min_cost, max_cost = compute_cost_range_jpy_from_usd_range(
        mode=mode,
        low_usd_target=float(payload["search_low_usd_target"]),
        high_usd_target=float(payload["search_high_usd_target"]),
    )

    print(f"[SCRAPE START][SOLD][YAHOO] preset='{preset_name}' vendor='{vendor_name}' mode='{mode}'", flush=True)

    fetched_pages = 0
    fetched_items = 0
    conn = get_sql_server_connection()

    try:
        preset_map, group_by_category = load_yahoo_preset_map(conn)
        category_group = group_by_category.get(category_id)
        for page_idx in range(SOLD_MAX_PAGES):
            write_status(job_id, page_idx + 1)
            params = yahoo.search_params(
                brand_id=payload["brand_id"], category_id=category_id, status="sold",
                min_price=min_cost, max_price=max_cost, offset=page_idx * yahoo.SEARCH_PAGE_SIZE,
            )
            # 取得の失敗はジョブの失敗としてそのまま送出する（error はサイクル終了時に通知される）
            items, total = yahoo.fetch_search_page(params)
            fetched_pages += 1
            print(f"[PAGE {page_idx+1}] scraped={len(items)} total={total}", flush=True)
            if not items:
                break

            kept, _, _ = _yahoo_resolve_page(items, category_id, preset_map, preset_name, int(payload["brand_id"]),
                                             category_group)
            fetched_items += len(kept)

            existing_dates = get_vendor_item_dates_batch(conn, vendor_name, [it["vendor_item_id"] for it, _ in kept])
            rows = []
            for it, item_preset in kept:
                iid = it["vendor_item_id"]
                existing_created, existing_updated = existing_dates.get(iid, (None, None))
                rows.append({
                    "vendor_name": vendor_name,
                    "vendor_item_id": iid,
                    "status": "売り切れ",
                    "preset": item_preset,
                    "title_jp": it["title_jp"],
                    "price": None,
                    "vendor_created_at": existing_created,
                    "vendor_updated_at": existing_updated,
                })
                handle_listing_delete(conn, iid, vendor_name, "売り切れ")
            if rows:
                upsert_vendor_items(conn, rows, now_jst())

            if len(items) < yahoo.SEARCH_PAGE_SIZE:
                break
            time.sleep(1)

    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    print(f"[SCRAPE END][SOLD][YAHOO] preset='{preset_name}' pages={fetched_pages} items={fetched_items}", flush=True)
    return fetched_pages, fetched_items


# メルカリ処理（ブラウザ・メルカリ検索API）へ渡してよい仕入先。これ以外の未知の仕入先はジョブを error にする
# =========================
# Yahoo!ショッピング（YS）
# 公開 Web のストア内検索だけを使う（Yahoo! の API は商用利用の規約確認中のため使わない）。
# 2026-12-07 川島×スカーフメンズ×turuya783 で本番開始（定期の fetch_active が status=manual のジョブを
#   scrape_worker --manual-job で直列に実行）。2026-12-08 から店を指定しないカテゴリー横断の検索
#   （ys_collect_category_items。保存する店はインボイス登録あり・キャンセル率5%未満）。
#   - 複数選択肢は候補から除外。納期・選択肢の不明な商品は詳細で判定する。
#   - fetch_sold は YS を積まない。check_remaining は check_remaining_ebay.check_ys_item_status。

# =========================
YS_VENDOR_NAME = "Yahoo!ショッピング"
YS_VENDOR_CODE = "YS"
YS_STORE_BASE = "https://store.shopping.yahoo.co.jp"
YS_WEB_INTERVAL_SEC = 3.5    # 公開 Web へのアクセスは3秒以上あける
YS_PAGE_SIZE = 30            # ストア内検索の1ページの件数
YS_RESULT_LIMIT = 1500       # ストア内検索は50ページ（1,500件）まで（51ページ目以降は50ページ目と同じ内容が返る）
YS_SORT_PRICE_ASC = "2"      # 並び順を固定（ページをまたいだ重複・漏れを防ぐ）
YS_SORT_RECOMMENDED = None   # X を付けない一覧＝おすすめ順（1円の範囲で1,500件超のときだけ。2026-12-17 公開ページで確認）
YS_LEAD_DAYS_MAX = ys.MAX_DAYS
# 一覧の labels → item_condition_id（メルカリの 1〜6 と同じ意味。2026-12-05 に商品ページの usedCondition と13件一致）。
# hasUsed0・中古の印なしは一覧で状態を確定しない（商品ページの usedCondition で照合する）。
YS_USED_LABEL_CONDITIONS = (("hasUsed10", 2), ("hasUsed20", 3), ("hasUsed40", 4), ("hasUsed60", 5), ("hasUsed80", 6))
YS_PAGE_CONDITIONS = {"BrandNew": 1, "NearMint": 2, "Excellent": 3, "VeryGood": 4, "Good": 5, "Normal": 6}
YS_CONDITION_OK_MAX = 4      # 他の仕入先と同じ 1〜4（他は検索条件で 5・6 を除いている）
# 在庫なし・取り寄せ・受注・受注生産・予約・発売前の印
YS_UNAVAILABLE_LABELS = ("hasNoStock", "hasBackOrder", "hasOrder", "hasMadeToOrder", "hasReservation", "hasPreRelease")
_ys_last_access = 0.0


def ys_get(url: str, *, invoice=False) -> requests.Response:
    """公開 Web を1件取る（前回のアクセスから YS_WEB_INTERVAL_SEC 以上あける）。"""
    global _ys_last_access
    # インボイスの店舗情報だけ全端末で確認。商品詳細・キャンセル率は従来どおりmouseのみ。
    if invoice and not re.fullmatch(re.escape(YS_STORE_BASE) + r"/[a-zA-Z0-9_-]+/info[.]html", url):
        raise ValueError("YS店舗IDの形式が違う")
    if url.startswith(YS_STORE_BASE + "/") and not invoice and socket.gethostname().casefold() != "mouse":
        raise requests.RequestException("YS店舗ページはmouseで確認")
    wait = YS_WEB_INTERVAL_SEC - (time.time() - _ys_last_access)
    if wait > 0:
        time.sleep(wait)
    if invoice:
        pause = Path(LOG_DIR) / "ys_invoice_489.flag"
        last, retry = ys.access_pauses(pause)
        _, shared_retry = ys.access_pauses(Path(LOG_DIR) / "ys_remaining_last_489.flag")
        if time.time() < max(retry, shared_retry) or (last and
                datetime.fromtimestamp(last, timezone(timedelta(hours=9))).date() == ys.jst_today()):
            raise requests.RequestException("YSインボイス確認停止中")
    try:
        r = web_transport.get(url, headers={"User-Agent": yahoo.USER_AGENT}, timeout=30,
                         allow_redirects=not invoice)
        sm.observe(r.status_code, url, r.headers)
        if invoice:
            ys.record_access_pause(pause, r, remaining_489=(r.status_code == 489))
            if r.status_code == 489:
                print(f"[YS INVOICE 489] {socket.gethostname()} {url}", flush=True)
            if 300 <= r.status_code < 400:
                raise requests.RequestException("YS店舗情報の転送は保留")
    finally:
        _ys_last_access = time.time()
    r.raise_for_status()
    return r


def ys_next_data(html: str) -> dict:
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', html, re.S)
    if not m:
        raise ValueError("YS: ページに __NEXT_DATA__ がない")
    return json.loads(m.group(1))


def ys_search_url(seller_id: str, category_id: int, min_price: int, max_price: int, start: int) -> str:
    """ストア内検索。状態（中古の段階・新品/中古）は条件にしない（結果の labels で判定する）。"""
    q = {"cid": category_id, "pf": min_price, "pt": max_price, "X": YS_SORT_PRICE_ASC}
    if start > 1:
        q["b"] = start
    return f"{YS_STORE_BASE}/{seller_id}/search.html?{urlencode(q)}"


# 検索0件の応答: bff.searchResults が null、bff.searchError.errorCode が zeroMatchCategory、画面は
# 「検索条件に一致する商品が見つかりませんでした」（2026-12-16 カテゴリー一覧で実測。HTTP 200）。
YS_ZERO_MATCH_CODE = "zeroMatchCategory"


def ys_is_zero_match(bff) -> bool:
    """searchResults が明示的に null で、searchError.errorCode が zeroMatchCategory の時だけ True。"""
    if not isinstance(bff, dict) or "searchResults" not in bff or bff["searchResults"] is not None:
        return False
    error = bff.get("searchError")
    return isinstance(error, dict) and error.get("errorCode") == YS_ZERO_MATCH_CODE


def ys_parse_search_page(html: str, allow_zero_match: bool = False) -> Tuple[List[dict], Optional[int]]:
    """(商品の一覧, 総件数)。総件数は PAGER の total（結果0件でブロックが無ければ None）。
    allow_zero_match（各価格範囲の1ページ目だけ True）: 検索0件の応答（ys_is_zero_match）を ([], 0) にする。
    それ以外の null・キー欠落・別の errorCode、2ページ目以降の0件の応答は従来どおり例外。"""
    bff = ys_next_data(html)["props"]["initialState"]["bff"]
    if allow_zero_match and ys_is_zero_match(bff):
        return [], 0
    pages = bff["searchResults"]["items"]
    items, total = [], None
    for blocks in pages.values():
        for b in blocks or []:
            content = b.get("content") or {}
            if b.get("type") == "PAGER":
                total = content.get("total")
            elif b.get("type") == "RESULT":
                items.extend(content.get("items") or [])
    return items, total


def ys_shipping_days(texts: List[str], today=None) -> Tuple[Optional[int], str]:
    """一覧は到着日か、発送上限＋国内配送2日で仮判定。"""
    text = " / ".join(unicodedata.normalize("NFKC", x) for x in texts if x)
    days = ys.estimate_days(text, today)
    return (days, text) if days is not None else (None, "納期未確定")


def ys_mark_excluded(conn, seen):
    """古い候補も止める。掲載中の在庫statusは触らず、残存確認に委ねる。"""
    blocked = []
    for iid, (item, _) in seen.items():
        if len(iid) > ys.MAX_SKU_LENGTH:
            continue
        count = ys.option_count(item)
        if count is not None and count > 1:
            blocked.append((iid, "NG(バリエーション商品)", f"一覧選択肢={count}"))
            continue
        texts = [x.get("content") for x in (item.get("delivery") or {}).get("texts") or []]
        days, _ = ys_shipping_days(texts)
        if days is not None and days > YS_LEAD_DAYS_MAX:
            blocked.append((iid, "配送条件NG", f"一覧到着見込={days}日"))
    if not blocked:
        return
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE v SET 出品状況=b.reason, 出品状況詳細=b.detail
            FROM trx.vendor_item v
            JOIN OPENJSON(?) WITH (sku nvarchar(200) '$[0]', reason nvarchar(50) '$[1]',
                                   detail nvarchar(100) '$[2]') b ON b.sku=v.vendor_item_id
            WHERE v.vendor_name=? AND (ISNULL(v.出品状況,N'') IN (N'',N'NG(バリエーション商品)',N'配送条件NG')
                  OR v.出品状況 IN (N'出品', N'保留(SKU確認)', N'保留(納期不明)'))
              AND ISNULL(v.出品状況詳細,N'')<>b.detail
              AND NOT EXISTS (SELECT 1 FROM trx.listings l WHERE l.vendor_name=v.vendor_name
                  AND l.vendor_item_id=v.vendor_item_id AND l.is_deleted=0)
        """, json.dumps(blocked, ensure_ascii=False), YS_VENDOR_NAME)
    conn.commit()


def ys_check_list_item(it: dict, seller_id: str, category_id: int, min_price: int, max_price: int):
    """
    一覧の1商品を判定する。(保存する行の元 or None, 除外理由 or None, 詳細)。
    行の item_condition_id が None なら、商品ページで状態を照合する必要がある。
    """
    iid = it.get("itemId") or ""
    if not iid.startswith(seller_id + "_"):
        return None, "別ストアの商品", iid
    if len(iid) > ys.MAX_SKU_LENGTH:
        return None, f"商品ID{ys.MAX_SKU_LENGTH}文字超", f"{len(iid)}文字"
    price = it.get("price")
    if price is None or not (min_price <= int(price) <= max_price):
        return None, "価格範囲外", str(price)
    m = re.search(r"(?:^|;)catid:(\d+)", it.get("dataBeacon") or "")
    # モール全体のカテゴリー一覧では catid が最上位のジャンル（13457 等）で、商品のジャンルの経路は categoryIds
    # （例 "13457,2495,1695,22701"）にある（2026-12-08 実測）。どちらかで一致すればそのジャンルの商品とする
    path_ids = [c for c in str(it.get("categoryIds") or "").split(",") if c]
    if int(category_id) in goods.SEARCH_TO_ITEM:
        if not goods.matches_list_category(int(category_id), path_ids, it):
            return None, "ジャンル不一致", "メンズ革小物の種類・性別を確認できない"
    elif not ((m and int(m.group(1)) == int(category_id)) or str(int(category_id)) in path_ids):
        return None, "ジャンル不一致", (m.group(1) if m else "catid なし") + f" categoryIds={','.join(path_ids)}"
    labels = it.get("labels") or {}
    bad = [k for k in YS_UNAVAILABLE_LABELS if labels.get(k)]
    if bad:
        return None, "在庫なし・取り寄せ・予約", ",".join(bad)
    if not (it.get("freeCondition") == "FREE" and it.get("shippingCode") == 2):
        # 送料別の商品は送料を保存する列が無く、原価（商品価格＋送料）を決められないので今回は保存しない
        return None, "送料無料以外", f"freeCondition={it.get('freeCondition')} shippingCode={it.get('shippingCode')}"
    texts = [x.get("content") for x in ((it.get("delivery") or {}).get("texts") or [])]
    count = ys.option_count(it)
    if count is not None and count > 1:
        return None, "複数選択肢", str(count)
    days, text = ys_shipping_days(texts)
    if days is None:
        text = " / ".join(t for t in texts if t)
        if any(k in text for k in ("入荷", "取り寄せ", "予約", "受注")):
            return None, "取り寄せ・予約の表示", text
    if days is not None and days > YS_LEAD_DAYS_MAX:
        return None, f"到着{YS_LEAD_DAYS_MAX}日超", text
    condition = next((cid for key, cid in YS_USED_LABEL_CONDITIONS if labels.get(key)), None)
    return {
        "vendor_item_id": iid,
        "title_jp": it.get("name"),
        "price": int(price),
        "item_condition_id": condition,
        "shipping_days": text[:64],
        "ys_lt": ys.handling_days(days),
        "ys_count": count,
    }, None, ""


def ys_page_condition(seller_id: str, vendor_item_id: str) -> Optional[int]:
    """商品ページの usedCondition（一覧で状態を確定できない商品だけ）。読めなければ None。"""
    code = vendor_item_id[len(seller_id) + 1:]
    item = ys_next_data(ys_get(f"{YS_STORE_BASE}/{seller_id}/{code}.html").text)["props"]["pageProps"].get("item") or {}
    return YS_PAGE_CONDITIONS.get(item.get("usedCondition"))


def ys_seller_id_from_preset(conn, preset: str, category_id: int) -> str:
    """
    旧形式の preset 名（カテゴリー名＋(men)＋ショップID＋YS。2026-12-08 までの daily_check.generate_preset_rows の 4)）
    からショップIDを取り出し（payload に ys_seller_id が無い旧形式のジョブだけ）、
    mst.seller に Yahoo!ショッピングのショップとしてあることを確かめる。
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT DISTINCT pc.category_name_ja, pc.department
              FROM mst.presets_categories AS pc
              INNER JOIN mst.vendors AS v ON v.vendor_group = pc.vendor_group
             WHERE v.vendor_code = ? AND pc.category_id = ? AND pc.is_active = 1
        """, YS_VENDOR_CODE, int(category_id))
        prefixes = {(name or "") + ("men" if dept == "Men" else "") for name, dept in cur.fetchall()}
        found = [
            preset[len(p):-len(YS_VENDOR_CODE)] for p in prefixes
            if preset.startswith(p) and preset.endswith(YS_VENDOR_CODE) and len(preset) > len(p) + len(YS_VENDOR_CODE)
        ]
        if len(found) != 1:
            raise ValueError(f"YS: preset {preset!r} からショップIDを決められない（候補 {found}）")
    return ys_require_seller(conn, found[0])


def ys_require_seller(conn, seller_id: str) -> str:
    """mst.seller に Yahoo!ショッピングのショップとして1行あることを確かめる（無ければ ValueError）。"""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM mst.seller WHERE seller_id = ? AND vendor_name = ?", seller_id, YS_VENDOR_NAME)
        if cur.fetchone()[0] != 1:
            raise ValueError(f"YS: mst.seller に {YS_VENDOR_NAME} のショップ {seller_id!r} がない")
    return seller_id


def ys_collect(seller_id: str, category_id: int, min_price: int, max_price: int, job_id=None):
    """
    ストア内検索を全ページ読み、商品ごとに判定する（DB には書かない）。
    戻り値: (読んだページ数, 総件数, 一覧で見た商品数, 保存する行の list, {除外理由: 件数})
    """
    seen: Dict[str, Tuple[dict, int]] = {}
    pages, total, start = 0, None, 1
    while True:
        write_status(job_id, pages + 1)
        url = ys_search_url(seller_id, category_id, min_price, max_price, start)
        items, page_total = ys_parse_search_page(ys_get(url).text, allow_zero_match=(start == 1))
        pages += 1
        print(f"[YS PAGE {pages}] start={start} items={len(items)} total={page_total} {url}", flush=True)
        if total is None:
            total = int(page_total or 0)
            if total > YS_RESULT_LIMIT:
                # 条件の自動分割は未実装。上限を超えた分は取れないので、途中まで保存せずにエラーにする
                raise ValueError(f"YS: 検索結果 {total} 件がストア内検索の上限 {YS_RESULT_LIMIT} 件を超える（条件の分割は未実装）")
        for it in items:
            seen.setdefault(it.get("itemId") or "", (it, pages))
        start += YS_PAGE_SIZE
        if len(items) < YS_PAGE_SIZE or start > total:
            break
    if len(seen) != total:
        print(f"[YS WARN] 総件数 {total} と取得した商品数 {len(seen)} が違う（取得中の増減の可能性）", flush=True)

    rows, excluded = [], {}
    for iid, (it, page_no) in seen.items():
        row, reason, detail = ys_check_list_item(it, seller_id, category_id, min_price, max_price)
        if row is not None and (row["item_condition_id"] or 0) > YS_CONDITION_OK_MAX:
            row, reason, detail = None, "状態5・6", str(row["item_condition_id"])
        if row is not None and row["item_condition_id"] is None:
            cond = ys_page_condition(seller_id, iid)
            print(f"[YS PAGE CHECK] {iid} 一覧で状態未確定 → 商品ページ item_condition_id={cond}", flush=True)
            if cond is None:
                row, reason, detail = None, "状態不明", "商品ページの usedCondition を読めない"
            elif cond > YS_CONDITION_OK_MAX:
                row, reason, detail = None, "状態5・6", str(cond)
            else:
                row["item_condition_id"] = cond
        if row is None:
            excluded[reason] = excluded.get(reason, 0) + 1
            print(f"[YS SKIP] {iid} {reason} {detail} title={(it.get('name') or '')[:40]}", flush=True)
            continue
        row["vendor_page"] = page_no
        rows.append(row)
    return pages, total, len(seen), rows, excluded


# ----- カテゴリー横断の検索（2026-12-08 ユーザー承認: スカーフmenYS を店の指定なしで検索）-----
# モール全体のカテゴリー一覧 https://shopping.yahoo.co.jp/category/{cid}/list/?pf=&pt=&X=2&b=
# （ストア内検索と同じ __NEXT_DATA__ の searchResults。商品ごとに storeId・categoryIds がある。2026-12-08 実測）。
# 店は商品ごとに mst.seller の Yahoo!ショッピングの行で判定する: インボイス登録あり（T＋13桁）かつ
# キャンセル率（%）が YS_CANCEL_RATIO_MAX 未満。行が無い店は、店舗情報ページ（info.html の bcpf.registrationNo・
# seller.name・ratingCount）と商品ページ（pageProps.seller.cancelRatio）を1回ずつ読んで行を作る（以後は DB の値を使う。
# 定期の更新は未実装）。読めない店・別の仕入先と同じ ID の店は保留（行を作らず、その店の商品は保存しない）。
YS_MALL_BASE = "https://shopping.yahoo.co.jp"
YS_SEARCH_CATEGORY = "category"   # fetch_active_ebay が payload の ys_search に入れる値
YS_CANCEL_RATIO_MAX = 5           # キャンセル率 5% 未満（0% も対象）
_YS_INVOICE_RE = re.compile(r"T\d{13}")
YS_SHOP_OK, YS_SHOP_NG, YS_SHOP_HOLD = "OK", "対象外", "保留"


def ys_category_search_url(category_id: int, min_price: int, max_price: int, start: int, brand_id: int = 0,
                           sort=YS_SORT_PRICE_ASC) -> str:
    # brand_id > 0 はブランドで絞った一覧（2026-12-16 川島・貴文・谷川③・谷川④ のカテゴリー×ブランドの preset。
    # brand_id は Yahoo!ショッピングのブランドID）。0 は従来のカテゴリー一覧。価格・並び順・ページの指定は同じ。
    # sort=YS_SORT_RECOMMENDED（None）は X を付けない（おすすめ順）。既定は従来どおり価格の安い順（X=2）。
    q = {"pf": min_price, "pt": max_price}
    if int(category_id) in (47735, 47734, 19801, 49429, 2465, 68074, 68086, 2420):
        q["used"] = 1
    if sort is not None:
        q["X"] = sort
    if start > 1:
        q["b"] = start
    url = ys.category_list_url(YS_MALL_BASE, category_id, brand_id, urlencode(q))
    if int(category_id) == 2420:
        if int(brand_id or 0) not in card_games.YS_GAMES:
            raise ValueError("YSカードのゲームが未設定")
        url = url.replace("/?", "/kspec-E366813/?", 1)
    if goods.SEARCH_TO_ITEM.get(int(category_id)) in goods.SHARED:
        url = url.replace("/?", "/kspec-E413/?", 1)
    return url


# 検索ページ単位の再取得（2026-12-17）。job 9350592（ネックレスYS 16ページ目 b=451 で searchResults が null）と
# job 9351063（b=1441 で HTTP 500）は、同じ URL を後で取り直すとどちらも正常（30件）だった。
# 対象は2つだけ: 途中ページ（start>1）の明示的な searchResults=null、検索ページの HTTP 500。同じ URL だけを
# YS_PAGE_REFETCH_WAIT_SEC 秒後に1回だけ取り直す（ys_get の間隔制御はそのまま）。成功すればそのページから続ける
# （それまでのページはそのまま。同じページを2回数えない）。取り直しても失敗したら従来どおりジョブの error
# （不完全な成功にしない）。1ページ目の zeroMatchCategory（正常0件）・その他の解析エラー・489 など 500 以外の
# HTTP エラー・通信エラーは従来どおり（取り直さない）。YS のジョブ・ys_get には他の再試行は無い。
YS_PAGE_REFETCH_WAIT_SEC = 3


def _ys_null_results_code(html: str):
    """searchResults が明示的に null なら (True, searchError.errorCode か None)。それ以外・解析できない時は (False, None)。"""
    try:
        bff = ys_next_data(html)["props"]["initialState"]["bff"]
    except Exception:
        return False, None
    if not isinstance(bff, dict) or "searchResults" not in bff or bff["searchResults"] is not None:
        return False, None
    error = bff.get("searchError")
    return True, (error.get("errorCode") if isinstance(error, dict) else None)


def _ys_refetch_reason(start: int, exc: Optional[BaseException] = None, html: Optional[str] = None) -> Optional[str]:
    """取り直す理由（対象外なら None）。"""
    if exc is not None:
        if isinstance(exc, requests.HTTPError) and getattr(exc.response, "status_code", None) == 500:
            return "HTTP 500"
        return None
    if start > 1:
        is_null, code = _ys_null_results_code(html)
        if is_null:
            return f"searchResults=null errorCode={code}"
    return None


def ys_fetch_search_page(fetch, url: str, start: int):
    """カテゴリー一覧の1ページ → (html, 商品の一覧, 総件数)。対象の失敗だけ同じ URL を1回だけ取り直す。"""
    reason = None
    for attempt in (1, 2):
        if attempt == 2:
            print(f"[YS REFETCH] start={start} 理由={reason} → {YS_PAGE_REFETCH_WAIT_SEC}秒後に同じURLを1回だけ取り直す {url}",
                  flush=True)
            time.sleep(YS_PAGE_REFETCH_WAIT_SEC)
        try:
            html = fetch(url)
        except Exception as exc:
            why = _ys_refetch_reason(start, exc=exc)
            if attempt == 1 and why:
                reason = why
                continue
            if attempt == 2:
                print(f"[YS REFETCH NG] start={start} 取り直しも失敗: {why or type(exc).__name__} {url}", flush=True)
            raise
        why = _ys_refetch_reason(start, html=html)
        if why and attempt == 1:
            reason = why
            continue
        if why:
            print(f"[YS REFETCH NG] start={start} 取り直しも失敗: {why} {url}", flush=True)
        # 取り直しても null なら ys_parse_search_page が従来どおり例外にする
        items, page_total = ys_parse_search_page(html, allow_zero_match=(start == 1))
        if attempt == 2:
            print(f"[YS REFETCH OK] start={start} items={len(items)} total={page_total}", flush=True)
        return html, items, page_total


class YsSplitRequired(Exception):
    """最初のページの総件数が上限を超えたため、親は保存せず子を登録する。"""


# 同一価格で 1,500件超の範囲をおすすめ順で上限まで読み終え、重複を除いた件数が上限からこの件数以内しか減っていなければ
# 想定内の部分取得（[YS INCOMPLETE] のまま記録し、ログ・日次集計・check_remaining への回し方は変えないが、
# inventory_loop の都度メールは送らない）。2026-12-15〜19 の価格順の実績は 1,497〜1,500 件（1ページ分 = 30 件を許容）。
YS_CAPPED_UNIQUE_SHORTFALL_MAX = YS_PAGE_SIZE
YS_CAPPED_EXPECTED_MARK = ys.YS_CAPPED_EXPECTED_MARK


class YsCappedRange(tuple):
    """不完全な範囲 (lo, hi, 総件数)。通常のタプルと等しい。おすすめ順で上限の位置まで読み終えた範囲だけ
    recommended_unique にその範囲で新たに見た商品数（重複除く）が入る（それ以外は None）。"""
    recommended_unique = None


def ys_capped_as_expected(incomplete) -> bool:
    """不完全な範囲がすべて「同一価格をおすすめ順で上限まで正常に読んだ」ものか（想定内の部分取得）。"""
    return bool(incomplete) and all(
        r[0] == r[1] and getattr(r, "recommended_unique", None) is not None
        and r.recommended_unique >= YS_RESULT_LIMIT - YS_CAPPED_UNIQUE_SHORTFALL_MAX
        for r in incomplete)


def ys_collect_category(category_id: int, min_price: int, max_price: int, job_id=None, fetch=None, *, distributed=False,
                        brand_id: int = 0):
    """
    モール全体のカテゴリー一覧を全ページ読む（DB には書かない）。1つの価格範囲の総件数が上限（1,500件）を超えたら
    価格を [lo, mid]・[mid+1, hi] に分けて読み直す（分ける範囲の1ページ目の商品は使わず、子の範囲で読み直す）。
    1円の範囲でも超えるときは、価格順の1ページ目の商品は使わず、同じカテゴリー・ブランド・価格のおすすめ順（X なし）で
    先頭から上限まで読み、その範囲を不完全として返す（全件を取れたとは扱わない。2026-12-17）。
    戻り値: (読んだページ数, 最初の範囲の総件数, {itemId: (商品, ページ番号)}, 読んだ範囲 [(lo, hi, 総件数)], 不完全な範囲)
    """
    fetch = fetch or (lambda url: ys_get(url).text)
    seen: Dict[str, Tuple[dict, int]] = {}
    pages, root_total, leaves, incomplete = 0, None, [], []
    todo = [(int(min_price), int(max_price), YS_SORT_PRICE_ASC)]
    while todo:
        lo, hi, sort = todo.pop(0)
        start, total = 1, None
        seen_before = len(seen)
        while True:
            write_status(job_id, pages + 1)
            url = ys_category_search_url(category_id, lo, hi, start, brand_id, sort=sort)
            html, items, page_total = ys_fetch_search_page(fetch, url, start)
            if brand_id:
                # ブランドの一覧には子ブランドの商品も入る。そのページの絞り込みに出た子ブランドの商品に印を付ける（照合で使う）
                children = ys.child_brand_ids(html)
                for it in items:
                    it["ysChildBrand"] = it.get("brandId") in children
            pages += 1
            print(f"[YS PAGE {pages}] 価格 {lo}〜{hi} start={start} items={len(items)} total={page_total} {url}", flush=True)
            if distributed and page_total is None and (items or start > 1):
                raise ValueError("YS: 一覧の総件数を取得できません")
            if distributed and lo < hi and (page_total or 0) > YS_RESULT_LIMIT:
                raise YsSplitRequired(lo, hi, page_total, pages)
            # 1円の範囲で上限超え（2026-12-17）: 価格順の1ページ目の商品は使わず、同じカテゴリー・ブランド・価格の
            # おすすめ順（X なし）で b=1 から上限まで読み直す。以後は従来どおり [YS INCOMPLETE]（全件ではない）。
            if start == 1 and lo == hi and sort == YS_SORT_PRICE_ASC and int(page_total or 0) > YS_RESULT_LIMIT:
                if root_total is None:
                    root_total = int(page_total)
                todo.insert(0, (lo, hi, YS_SORT_RECOMMENDED))
                print(f"[YS RECOMMEND] 価格 {lo}〜{hi} 総件数 {page_total} > {YS_RESULT_LIMIT}（1円の範囲）"
                      f" → 価格順の1ページ目は使わず、同じカテゴリー・ブランド・価格のおすすめ順で先頭 {YS_RESULT_LIMIT} 件まで読む",
                      flush=True)
                break
            # 価格順で 1,500件超だった範囲のおすすめ順の1ページ目が0件（zeroMatchCategory 等）は、0件の完全な範囲として
            # 扱わない（その価格の商品を全部見失う）。分散・非分散ともエラーにする（2026-12-19）。
            if start == 1 and sort is YS_SORT_RECOMMENDED and not int(page_total or 0):
                raise ValueError(f"YS: おすすめ順の1ページ目が0件 price={lo}〜{hi}（価格順では {YS_RESULT_LIMIT} 件超）")
            if total is None:
                total = int(page_total or 0)
                if root_total is None:
                    root_total = total
                if total > YS_RESULT_LIMIT:
                    if lo < hi:
                        mid = (lo + hi) // 2
                        todo[:0] = [(lo, mid, YS_SORT_PRICE_ASC), (mid + 1, hi, YS_SORT_PRICE_ASC)]
                        print(f"[YS SPLIT] 価格 {lo}〜{hi} 総件数 {total} > {YS_RESULT_LIMIT} → {lo}〜{mid} / {mid + 1}〜{hi}", flush=True)
                        break  # 分ける範囲の1ページ目の商品は使わない（子の範囲で読み直す）
                    incomplete.append((lo, hi, total))
                    print(f"[YS INCOMPLETE] 価格 {lo}〜{hi} 総件数 {total} は1円の範囲で上限 {YS_RESULT_LIMIT} を超える"
                          f"（おすすめ順で上限まで読む。全件ではない）", flush=True)
            for it in items:
                seen.setdefault(it.get("itemId") or "", (it, pages))
            # 取得中も販売・追加で件数が動く。最終ページの期待件数と次ページの有無は同じ応答で判定。
            if distributed:
                total = int(page_total or 0)
            if distributed and total > YS_RESULT_LIMIT and not incomplete:
                incomplete.append((lo, hi, page_total))
            if distributed and len(items) < min(YS_PAGE_SIZE, min(total, YS_RESULT_LIMIT) - start + 1):
                raise ValueError(f"YS: 一覧が途中で終了 price={lo}〜{hi} start={start} total={total}")
            start += YS_PAGE_SIZE
            if len(items) < YS_PAGE_SIZE or start > min(total, YS_RESULT_LIMIT):
                leaves.append((lo, hi, total))
                # おすすめ順で上限の位置まで読み終えた同一価格の範囲は、見た商品数を残す（想定内の部分取得の判定用）
                if sort is YS_SORT_RECOMMENDED and start - 1 >= YS_RESULT_LIMIT:
                    for i, r in enumerate(incomplete):
                        if (r[0], r[1]) == (lo, hi):
                            capped = YsCappedRange(r)
                            capped.recommended_unique = len(seen) - seen_before
                            incomplete[i] = capped
                break
    leaf_total = sum(t for _, _, t in leaves)
    if leaf_total != root_total:
        print(f"[YS WARN] 分けた範囲の総件数の合計 {leaf_total} と最初の総件数 {root_total} が違う（取得中の増減か価格の境界）", flush=True)
    return pages, root_total or 0, seen, leaves, incomplete


def ys_shop_judge(invoice_no, cancel_ratio) -> Tuple[str, str]:
    """mst.seller の値から店の判定。インボイスが無い（NULL＝未登録）・キャンセル率 5% 以上は対象外、率が不明は保留。"""
    if not invoice_no or not _YS_INVOICE_RE.fullmatch(str(invoice_no)):
        return YS_SHOP_NG, "インボイス登録なし"
    if cancel_ratio is None:
        return YS_SHOP_HOLD, "キャンセル率不明"
    if float(cancel_ratio) >= YS_CANCEL_RATIO_MAX:
        return YS_SHOP_NG, f"キャンセル率 {cancel_ratio}%"
    return YS_SHOP_OK, ""


def ys_fetch_invoice(seller_id: str):
    pp = ys_next_data(ys_get(f"{YS_STORE_BASE}/{seller_id}/info.html", invoice=True).text)["props"]["pageProps"]
    seller, bcpf = pp.get("seller") or {}, pp.get("bcpf")
    if seller.get("id") != seller_id or not isinstance(bcpf, dict) or "registrationNo" not in bcpf:
        raise ValueError("店舗IDまたはインボイス項目を確認できない")
    reg = bcpf["registrationNo"]
    if reg is not None and not _YS_INVOICE_RE.fullmatch(str(reg)):
        raise ValueError("インボイス番号の形式が違う")
    return seller, reg


def ys_fetch_cancel_ratio(seller_id: str, item_code: str):
    pp = ys_next_data(ys_get(f"{YS_STORE_BASE}/{seller_id}/{item_code}.html").text)["props"]["pageProps"]
    item, seller = pp.get("item") or {}, pp.get("seller") or {}
    if pp.get("error") or seller.get("id") != seller_id or item.get("srid") != item_code:
        raise ValueError("店舗IDまたは商品コードを確認できない")
    ratio = float(seller["cancelRatio"])
    if not 0 <= ratio <= 100:
        raise ValueError("キャンセル率が範囲外")
    return round(ratio, 3), YS_PAGE_CONDITIONS.get(item.get("usedCondition"))


def ys_shop_check(conn, seller_id: str, representative: dict) -> Tuple[str, str]:
    """値と確認日は、対応するページで確認できたときだけ更新する。"""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT vendor_name, invoice_registration_no, cancel_ratio,
                   CASE WHEN invoice_checked_at > DATEADD(day, -30, SYSDATETIME()) THEN 1 ELSE 0 END,
                   CASE WHEN cancel_ratio_checked_at > DATEADD(day, -30, SYSDATETIME()) THEN 1 ELSE 0 END
              FROM mst.seller WHERE seller_id = ? OR seller_id2 = ?
        """, seller_id, seller_id)
        found = cur.fetchall()
    if len(found) > 1 or (found and found[0][0] != YS_VENDOR_NAME):
        return YS_SHOP_HOLD, "mst.seller で店舗IDが重複"
    _, invoice, ratio, invoice_fresh, ratio_fresh = found[0] if found else (None, None, None, False, False)
    if not invoice and not invoice_fresh:
        try:
            seller, invoice = ys_fetch_invoice(seller_id)
        except (requests.RequestException, ValueError, KeyError, TypeError) as e:
            return YS_SHOP_HOLD, f"インボイス取得失敗 {type(e).__name__}"
        with conn.cursor() as cur:
            if found:
                cur.execute("""
                    UPDATE mst.seller SET invoice_registration_no = ?, invoice_checked_at = SYSDATETIME()
                     WHERE vendor_name = ? AND (seller_id = ? OR seller_id2 = ?)
                       AND invoice_registration_no IS NULL
                """, invoice, YS_VENDOR_NAME, seller_id, seller_id)
            else:
                cur.execute("""
                    INSERT INTO mst.seller (seller_id, vendor_name, seller_name, rating_count, is_ng, last_checked_at,
                                            allow_new_items, is_furima_ng, invoice_registration_no, invoice_checked_at)
                    SELECT ?, ?, ?, ?, 0, SYSDATETIME(), 0, 0, ?, SYSDATETIME()
                     WHERE NOT EXISTS (SELECT 1 FROM mst.seller WITH (UPDLOCK, HOLDLOCK)
                                        WHERE seller_id = ? OR seller_id2 = ?)
                """, seller_id, YS_VENDOR_NAME, seller.get("name"), seller.get("ratingCount"),
                            invoice, seller_id, seller_id)
            written = cur.rowcount
        conn.commit()
        if written != 1:
            return YS_SHOP_HOLD, "店舗レコードが同時に更新された"

    if invoice and (ratio is None or not ratio_fresh):
        try:
            code = representative["vendor_item_id"][len(seller_id) + 1:]
            new_ratio, condition = ys_fetch_cancel_ratio(seller_id, code)
        except (requests.RequestException, ValueError, KeyError, TypeError) as e:
            print(f"[YS SHOP RETRY] {seller_id} キャンセル率取得失敗 {type(e).__name__}", flush=True)
        else:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE mst.seller SET cancel_ratio = ?, cancel_ratio_checked_at = SYSDATETIME()
                     WHERE vendor_name = ? AND (seller_id = ? OR seller_id2 = ?)
                """, new_ratio, YS_VENDOR_NAME, seller_id, seller_id)
            conn.commit()
            ratio = new_ratio
            if representative["item_condition_id"] is None:
                representative["item_condition_id"] = condition
    return ys_shop_judge(invoice, ratio)


def ys_shared_shop_check(conn, seller_id, representative):
    # 同じ店を別の価格帯でも取得する。先行workerが確認日を書いた後で判定をやり直す。
    resource = f"YS:seller:{seller_id}"
    with conn.cursor() as cur:
        cur.execute("""
            DECLARE @result int;
            EXEC @result = sys.sp_getapplock @Resource=?, @LockMode='Exclusive',
                 @LockOwner='Session', @LockTimeout=90000;
            SELECT @result;
        """, resource)
        if cur.fetchall()[0][0] < 0:
            raise TimeoutError(f"YS 店舗確認ロック失敗: {seller_id}")
        try:
            return ys_shop_check(conn, seller_id, representative)
        finally:
            cur.execute("EXEC sys.sp_releaseapplock @Resource=?, @LockOwner='Session'", resource)


def ys_collect_category_items(conn, category_id: int, min_price: int, max_price: int, job_id=None, *, distributed=False,
                              brand_id: int = 0):
    """
    カテゴリー横断で読み、商品ごとに既存の条件（ys_check_list_item）→ 店の判定 → 状態の照合をする。
    brand_id > 0 はブランドで絞った一覧を読み、商品の brandId がそのブランドでなければ保存しない（取得ブランドの照合）。
    戻り値: (ページ数, 総件数, 一覧で見た商品数, 保存する行, {除外理由: 件数}, {店ID: 判定}, 不完全な範囲)
    行には seller_id（商品の storeId）が入る。
    """
    pages, total, seen, _leaves, incomplete = ys_collect_category(
        category_id, min_price, max_price, job_id, distributed=distributed, brand_id=brand_id)
    if conn is not None and not SIMULATE:
        ys_mark_excluded(conn, seen)
    allowed = None
    if int(category_id) in goods.SEARCH_TO_ITEM:
        allowed = goods.brands(conn) if conn is not None else {}
        if not allowed:
            raise ValueError("YS革小物: 対象ブランドを取得できません")
    check_shop = ys_shared_shop_check if distributed else ys_shop_check
    candidates = {}
    shops: Dict[str, Tuple[str, str]] = {}
    rows, excluded = [], {}
    for iid, (it, page_no) in seen.items():
        sid = it.get("storeId") or ""
        row, reason, detail = (ys_check_list_item(it, sid, category_id, min_price, max_price)
                               if sid else (None, "店ID なし", iid))
        if row is not None and allowed is not None and not goods.list_brand(it, allowed):
            row, reason, detail = None, "革小物ブランド対象外", str(it.get("brandId"))
        if row is not None:
            mismatch = ys.brand_mismatch(it, brand_id, {it.get("brandId")} if it.get("ysChildBrand") else ())
            if mismatch:
                row, reason, detail = None, "ブランド不一致", mismatch
        if row is None:
            excluded[reason] = excluded.get(reason, 0) + 1
            print(f"[YS SKIP] {iid} {reason} {detail} title={(it.get('name') or '')[:40]}", flush=True)
            continue
        row["vendor_page"] = page_no
        row["seller_id"] = sid
        candidates.setdefault(sid, []).append(row)

    for sid, seller_rows in candidates.items():
        representative = next((r for r in seller_rows if r["item_condition_id"] is None), seller_rows[0])
        status, why = check_shop(conn, sid, representative)
        shops[sid] = (status, why)
        if status != YS_SHOP_OK:
            reason = f"店{status}（{why}）"
            excluded[reason] = excluded.get(reason, 0) + len(seller_rows)
            print(f"[YS SHOP {status}] {sid} {why}", flush=True)
            continue
        rows.extend(seller_rows)
    ok_count = sum(r["item_condition_id"] in (2, 3, 4) for r in rows)
    ng_count = sum(r["item_condition_id"] is not None for r in rows) - ok_count
    print(f"[YS CONDITION] job_id={job_id} OK={ok_count} NG={ng_count} NULL={len(rows) - ok_count - ng_count}", flush=True)
    return pages, total, len(seen), rows, excluded, shops, incomplete


SQL_YS_EXISTING_BRAND_PRESETS = """
SELECT v.vendor_item_id, v.preset
FROM trx.vendor_item v
JOIN OPENJSON(?) j ON j.value = v.vendor_item_id
JOIN mst.presets_lookup pl ON pl.preset = v.preset AND pl.vendor_name = v.vendor_name
WHERE EXISTS (SELECT 1 FROM trx.listings l WHERE l.vendor_name=v.vendor_name
              AND l.vendor_item_id=v.vendor_item_id AND l.is_deleted=0)
  AND v.vendor_name = ? AND v.preset <> ? AND pl.brand_id <> 0 AND ISNULL(pl.default_brand_en, N'') <> N''
  AND pl.category_group = (SELECT TOP (1) category_group FROM mst.presets_lookup WHERE preset = ?)
"""


def ys_existing_brand_presets(conn, vendor_name: str, job_preset: str, item_ids) -> Dict[str, str]:
    """
    未終了の出品だけ旧Bの参照を維持する。未出品の商品は再収集時にAへ移す。
    """
    found: Dict[str, str] = {}
    if not item_ids or SIMULATE:
        return found
    with conn.cursor() as cur:
        for start in range(0, len(item_ids), 1500):
            batch = item_ids[start:start + 1500]
            cur.execute(SQL_YS_EXISTING_BRAND_PRESETS, json.dumps(batch, ensure_ascii=False),
                        vendor_name, job_preset, job_preset)
            found.update({r[0]: r[1] for r in cur.fetchall()})
    return found


def run_fetch_active_yahoo_shopping(payload: dict, job_id: int) -> Tuple[int, int]:
    print(f"[ENV] host={socket.gethostname()} pid={os.getpid()} SIMULATE={SIMULATE}", flush=True)
    preset = payload["preset"]
    vendor_name = payload["vendor_name"]
    mode = payload["mode"]
    category_id = int(payload["category_id"])
    low_usd_target = float(payload["low_usd_target"])
    high_usd_target = float(payload["high_usd_target"])
    distributed = payload.get("ys_distributed") == 1
    # ブランド別の preset のジョブだけ fetch_active_ebay が ys_brand_id（Yahoo!ショッピングのブランドID）を入れる。
    # 無い（従来のブランドなしの preset・旧形式のジョブ）は 0 = カテゴリー一覧。
    # 価格で分けた子ジョブも親の payload を写すので同じブランドで読む（ys_finish_job）。
    brand_id = int(payload.get("ys_brand_id") or 0)
    if distributed and "ys_min_price" in payload:
        min_cost, max_cost = int(payload["ys_min_price"]), int(payload["ys_max_price"])
        if min_cost < 0 or min_cost > max_cost:
            raise ValueError("YS: 価格範囲が不正です")
    else:
        min_cost, max_cost = compute_cost_range_jpy_from_usd_range(
            mode=mode,
            low_usd_target=float(payload["search_low_usd_target"]),
            high_usd_target=float(payload["search_high_usd_target"]),
        )

    conn = get_sql_server_connection()
    try:
        shops, incomplete = {}, []
        if payload.get("ys_search") == YS_SEARCH_CATEGORY:
            # 2026-12-08 から定期の fetch_active は店を指定しないカテゴリー横断の検索（店は商品ごとに判定）
            print(f"[SCRAPE START][YS] preset={preset} 店指定なし category={category_id} brand={brand_id or 'なし'}"
                  f" price={min_cost}〜{max_cost}", flush=True)
            pages, total, seen, kept, excluded, shops, incomplete = ys_collect_category_items(
                conn, category_id, min_cost, max_cost, job_id, distributed=distributed, brand_id=brand_id)
        else:
            # 店を指定するジョブ（payload の ys_seller_id、無ければ旧形式の preset 名 カテゴリー名＋(men)＋ショップID＋YS）
            if payload.get("ys_seller_id"):
                seller_id = ys_require_seller(conn, str(payload["ys_seller_id"]))
            else:
                seller_id = ys_seller_id_from_preset(conn, preset, category_id)
            print(f"[SCRAPE START][YS] preset={preset} seller={seller_id} category={category_id} price={min_cost}〜{max_cost}", flush=True)
            pages, total, seen, kept, excluded = ys_collect(seller_id, category_id, min_cost, max_cost, job_id)
            for r in kept:
                r["seller_id"] = seller_id

        # 前回のLTが不明・変化・一覧の選択肢が不明なら、販売中で上書きせず
        # check_remaining の詳細確認へ。SKUはJSONで渡してパラメータ上限を避ける。
        listed = {}
        if kept:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT l.vendor_item_id, l.ys_handling_days
                    FROM trx.listings l JOIN OPENJSON(?) j ON j.value=l.vendor_item_id
                    WHERE l.is_deleted=0 AND l.vendor_name=?
                """, json.dumps([r["vendor_item_id"] for r in kept], ensure_ascii=False), vendor_name)
                listed = {v: lt for v, lt in cur.fetchall()}
        before = len(kept)
        kept = [r for r in kept if r["vendor_item_id"] not in listed or (
            r.get("ys_lt") is not None and r["ys_lt"] == listed[r["vendor_item_id"]]
            and r.get("ys_count") is not None)]
        if before != len(kept):
            print(f"[YS LT] 詳細確認へ {before-len(kept)}件", flush=True)
        item_ids = [r["vendor_item_id"] for r in kept]
        existing_dates, old_price_map = {}, {}
        for start in range(0, len(item_ids), 1500):
            batch = item_ids[start:start+1500]
            existing_dates.update(get_vendor_item_dates_batch(conn, vendor_name, batch))
            old_price_map.update(get_vendor_item_prices_batch(conn, vendor_name, batch))
        price_retry = {}
        cnt_changed = 0
        for r in kept:
            iid = r["vendor_item_id"]
            old_price = old_price_map.get(iid)
            if old_price is not None and old_price != r["price"]:
                cnt_changed += 1
                if iid not in listed:
                    continue
                try:
                    handle_price_change_side_effects(
                        conn, iid, vendor_name, old_price, r["price"],
                        mode=mode, low_usd_target=low_usd_target, high_usd_target=high_usd_target,
                    )
                except RuntimeError as e:
                    print(f"[PRICE_RETRY_PENDING] sku={iid} {old_price} -> {r['price']} JPY: {e}", flush=True)
                    price_retry[iid] = old_price

        brand_presets = ys_existing_brand_presets(conn, vendor_name, preset, item_ids) if brand_id <= 0 else {}
        if brand_presets:
            print(f"[YS PRESET] ブランド別の preset を残す {len(brand_presets)}件（このジョブはブランドなし）", flush=True)
        rows = []
        for r in kept:
            iid = r["vendor_item_id"]
            existing_created, existing_updated = existing_dates.get(iid, (None, None))
            rows.append({
                "vendor_name": vendor_name,
                "vendor_item_id": iid,
                "status": "販売中",
                "preset": ys.preset_to_write(preset, brand_id > 0, brand_presets.get(iid), iid in brand_presets),
                "title_jp": r["title_jp"],
                "vendor_page": r["vendor_page"],
                "price": price_retry.get(iid, r["price"]),
                # 検索結果に出品日時・更新日時は無い（既存行の値を保持）
                "vendor_created_at": existing_created,
                "vendor_updated_at": existing_updated,
                "item_condition_id": r["item_condition_id"],
            })
        upsert_vendor_items(conn, rows, now_jst())

        # upsert_vendor_items（全仕入先共通）は seller_id・発送日数を書かないので、YS の行だけ別に書く
        if kept:
            with conn.cursor() as cur:
                for r in kept:
                    cur.execute(
                        """UPDATE v SET seller_id = ?, shipping_days = ?,
                               出品状況 = CASE WHEN reset_ng.ok=1 THEN NULL ELSE v.出品状況 END,
                               出品状況詳細 = CASE WHEN reset_ng.ok=1 THEN NULL ELSE v.出品状況詳細 END
                           FROM trx.vendor_item v
                           CROSS APPLY (SELECT CASE WHEN
                             (v.出品状況=N'NG(バリエーション商品)' AND
                                (v.出品状況詳細=N'variants=1' OR v.出品状況詳細 LIKE N'一覧選択肢=%'))
                             OR (v.出品状況=N'配送条件NG' AND
                                (v.出品状況詳細 LIKE N'最短のお届けまで%5日以内だけ%' OR v.出品状況詳細 LIKE N'一覧到着見込=%'))
                             THEN 1 ELSE 0 END AS ok) reset_ng
                           WHERE v.vendor_name = ? AND v.vendor_item_id = ?""",
                        r["seller_id"], r["shipping_days"], vendor_name, r["vendor_item_id"],
                    )
            conn.commit()

        reasons = "、".join(f"{k} {v}" for k, v in sorted(excluded.items(), key=lambda kv: -kv[1])) or "なし"
        shop_text = ""
        if shops:
            cnt = {s: sum(1 for v in shops.values() if v[0] == s) for s in (YS_SHOP_OK, YS_SHOP_NG, YS_SHOP_HOLD)}
            shop_text = (f" 店の判定={len(shops)}（OK {cnt[YS_SHOP_OK]}・対象外 {cnt[YS_SHOP_NG]}・保留 {cnt[YS_SHOP_HOLD]}）"
                         f" 保存した店={len({r['seller_id'] for r in kept})}")
        print(
            f"[YS RESULT] preset={preset} 検索の総件数={total} 一覧で見た商品={seen} 保存={len(rows)} "
            f"価格変化={cnt_changed}（うち出品中 {len(listed)}） 保存しない={sum(excluded.values())}（{reasons}）{shop_text}"
            + (f" 取得は不完全（全件ではない）: {incomplete}" if incomplete else ""),
            flush=True,
        )
    finally:
        try:
            conn.close()
        except Exception:
            pass

    if distributed and incomplete:
        lo, hi, count = incomplete[0]
        mark = f" {YS_CAPPED_EXPECTED_MARK}" if ys_capped_as_expected(incomplete) else ""
        raise YsIncomplete(f"[YS INCOMPLETE] {lo}〜{hi}円 総件数={count} 取得={seen} 保存={len(rows)}{mark}", pages, seen)
    print(f"[SCRAPE END][YS] preset={preset}", flush=True)
    return pages, seen


class YsIncomplete(Exception):
    """同一価格で上限を超えた。取得分は保存し、個別確認と通知の対象にする。"""


YS_JOB_TIMEOUT_SEC = 30 * 60


def ys_part_process(sender, payload, job_id, method=sm.REQUESTS):
    # watchdog用の状態ファイルはジョブを取得した常駐workerが管理する。
    global MANUAL_MODE
    MANUAL_MODE = True
    with sender:
        try:
            pages, items = run_selected("fetch_active_ebay", payload, None, 0, job_id, method)
            sender.send((pages, items, None, None))
        except YsSplitRequired as exc:
            lo, hi, total, pages = exc.args
            print(f"[YS SPLIT] job={job_id} {lo}〜{hi}円 {total}件", flush=True)
            sender.send((pages, 0, (lo, hi), None))
        except YsIncomplete as exc:
            message, pages, items = exc.args
            sender.send((pages, items, None, message))
        except Exception:
            sender.send((None, None, None, traceback.format_exc()[-4000:]))


def ys_run_with_timeout(payload, job_id, method=sm.REQUESTS):
    """Web取得やDBが応答しない場合も、担当workerが子を停止して結果を確定する。"""
    ctx = multiprocessing.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    process = ctx.Process(target=ys_part_process, args=(sender, payload, job_id, method), daemon=True)
    deadline = time.monotonic() + YS_JOB_TIMEOUT_SEC
    with receiver, sender:
        write_status(job_id, 1)
        process.start()
        sender.close()
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None, None, None, f"[YS TIMEOUT] {YS_JOB_TIMEOUT_SEC}秒で打ち切り"
                if receiver.poll(min(30, remaining)):
                    return receiver.recv()
                write_status(job_id, 1)
        finally:
            process.join(timeout=1)
            if process.is_alive():
                process.kill()
                process.join()
            process.close()


def ys_finish_job(conn, job_id, locked_at, payload, pages, items, split, error):
    """担当が変わっていない場合だけ親を確定し、分割した子も同じトランザクションで追加する。"""
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trx.scrape_job
                   SET status=?, finished_at=?, fetched_pages=?, fetched_items=?, error_message=?, current_page=NULL
                OUTPUT inserted.created_at
                 WHERE job_id=? AND status='running' AND worker_name=? AND locked_at=?
            """, "error" if error else "done", now_jst(), pages, items, error, job_id, WORKER_NAME, locked_at)
            owner = cur.fetchone()
            if owner is None:
                conn.rollback()
                print(f"[YS] job={job_id} 担当変更済み", flush=True)
                return
            if split:
                lo, hi = split
                mid = (lo + hi) // 2
                for lower, upper in ((lo, mid), (mid + 1, hi)):
                    child = dict(payload, ys_min_price=lower, ys_max_price=upper, parent_job_id=job_id)
                    cur.execute("""
                        INSERT INTO trx.scrape_job (job_kind, job_payload, status, created_at)
                        VALUES ('fetch_active_ebay', ?, 'pending', ?)
                    """, json.dumps(child, ensure_ascii=False), owner[0])
        conn.commit()
    except Exception:
        conn.rollback()
        raise


MERCARI_VENDOR_NAMES = ("メルカリ", "メルカリshops")


def run_selected(kind, payload, page, start, job_id, method):
    vendor = payload["vendor_name"]
    op = kind.removesuffix("_ebay")
    if not method or method not in sm.OPTIONS.get((sm.CODES.get(vendor), op), ()):
        raise ValueError("停止中または未対応の取得は実行できません")
    if method == sm.PLAYWRIGHT and page is None:
        # 手動ジョブ・YS子プロセス。常駐側は既存のPlaywrightを再利用。
        with sync_playwright() as pw:
            browser = launch_browser(pw)
            try:
                return run_selected(kind, payload, browser.new_page(), start, job_id, method)
            finally:
                browser.close()
    token = sm.SEARCH_METHOD.set(method)
    try:
        transport = method == sm.PLAYWRIGHT and vendor not in MERCARI_VENDOR_NAMES
        with sm.attempt(vendor, op, method), web_transport.browser_transport(page) if transport else nullcontext():
            if vendor not in MERCARI_VENDOR_NAMES:
                sm.note()
            return dispatch_job(kind, payload, page, start, job_id)
    finally:
        sm.SEARCH_METHOD.reset(token)


def selected_method(conn, kind, payload, job_id):
    op = kind.removesuffix("_ebay")
    method = sm.search_modes(conn, op).get(payload["vendor_name"])
    if payload["vendor_name"] in MERCARI_VENDOR_NAMES and os.path.exists(SEARCH_API_BLOCKED_FILE):
        method = sm.STOP
    if method is None:
        raise ValueError(f"未対応: {op} {payload['vendor_name']}")
    if method == sm.STOP:
        # 取得後に停止された待機ジョブ。成功・失敗に混ぜず次サイクルから再投入。
        conn.cursor().execute("""UPDATE trx.scrape_job SET status='stopped',finished_at=SYSDATETIME(),
            error_message=N'取得設定または障害による停止' WHERE job_id=? AND status='running'""", job_id)
    conn.commit()
    return method


def dispatch_job(job_kind: str, payload: dict, page, start_page, job_id: int) -> Tuple[int, int]:
    """ジョブ種別・仕入先ごとの処理に振り分ける（常駐ループと --manual-job で共通）。(ページ数, 件数)"""
    job_vendor = payload.get("vendor_name")
    if job_kind in ("fetch_active_ebay", "fetch_sold_ebay") and job_vendor not in (
        "ラクマ", yahoo.VENDOR_NAME, YS_VENDOR_NAME, *MERCARI_VENDOR_NAMES
    ):
        raise ValueError(f"未対応の仕入先: {job_vendor!r}（メルカリ処理には流さない）")

    if job_kind == "fetch_active_ebay":
        if job_vendor == "ラクマ":
            lane.require_search_enabled()
            return run_fetch_active_rakuma(payload, job_id)
        elif job_vendor == yahoo.VENDOR_NAME:
            return run_fetch_active_yahoo(payload, job_id)
        elif job_vendor == YS_VENDOR_NAME:
            return run_fetch_active_yahoo_shopping(payload, job_id)
        else:
            return run_fetch_active_ebay(page, start_page, payload, job_id)
    elif job_kind == "fetch_sold_ebay":
        if job_vendor == "ラクマ":
            lane.require_search_enabled()
            return run_fetch_sold_rakuma(payload, job_id)
        elif job_vendor == yahoo.VENDOR_NAME:
            return run_fetch_sold_yahoo(payload, job_id)
        elif job_vendor == YS_VENDOR_NAME:
            raise ValueError("Yahoo!ショッピングの fetch_sold は未対応")
        else:
            return run_fetch_sold_ebay(page, start_page, payload, job_id)
    raise ValueError(f"unknown job_kind: {job_kind}")


# =========================
# ブラウザ
# =========================
# 初回の起動も、25ジョブごと・異常時の作り直しも、同じ設定で起動する
BROWSER_LAUNCH_ARGS = [
    "--disable-dev-shm-usage",  # 共有メモリ不足によるクラッシュを防止
    "--disable-gpu",            # 不要なGPUプロセスの排除
    "--no-sandbox",             # VPS環境での安定性向上
]


def launch_browser(p):
    return p.chromium.launch(headless=True, args=BROWSER_LAUNCH_ARGS)


def open_browser_if_needed(p):
    """ブラウザ方式ならブラウザと検索ページを開く。api 方式では起動しない（None, None）。"""
    if use_search_api():
        return None, None
    browser = launch_browser(p)
    return browser, open_search_page(browser)


def open_search_page(browser):
    page = browser.new_page()
    page.set_default_timeout(10000)
    page.on("request", lambda r: "entities:search" in r.url and print("REQ:", r.url, flush=True))
    page.on("response", lambda r: "entities:search" in r.url and print("RES:", r.url, flush=True))
    return page


# =========================
# 手動ジョブ（--manual-job）
# =========================
# fetch_active_ebay.py --vendor で積んだ status='manual' のジョブを1件だけ、このプロセスで処理する。
# 常駐ワーカー（SQL_PICK_JOBS）は manual を取らないので、他のPC・VPS のワーカーに流れない。
# worker_name はホスト名＋"-manual"（watchdog はホスト名のジョブだけを pending に戻すので回収されない）。
# ブラウザが要る仕入先（メルカリ・メルカリshops）は対象外。
SQL_SELECT_MANUAL_JOB = "SELECT job_kind, job_payload FROM trx.scrape_job WHERE job_id = ? AND status = 'manual'"
SQL_PICK_MANUAL_JOB = """
UPDATE trx.scrape_job
SET status = 'running', worker_name = ?, locked_at = ?, error_message = NULL
OUTPUT inserted.job_kind, inserted.job_payload, inserted.current_page
WHERE job_id = ? AND status = 'manual';
"""


def run_manual_job(job_id: int) -> int:
    global MANUAL_MODE
    MANUAL_MODE = True
    worker = f"{WORKER_NAME}-manual"
    conn = get_sql_server_connection()
    conn.autocommit = False
    try:
        cur = conn.cursor()
        row = cur.execute(SQL_SELECT_MANUAL_JOB, job_id).fetchone()
        if row is None:
            print(f"[MANUAL] job_id={job_id} は status='manual' ではない（処理しない）", flush=True)
            return 2
        if json.loads(row[1]).get("vendor_name") in MERCARI_VENDOR_NAMES:
            print(f"[MANUAL] job_id={job_id} はブラウザが要る仕入先のため対象外", flush=True)
            return 2
        cur.execute(SQL_PICK_MANUAL_JOB, worker, now_jst(), job_id)
        picked = cur.fetchone()
        conn.commit()
        if picked is None:
            print(f"[MANUAL] job_id={job_id} を取得できなかった（他で処理済み）", flush=True)
            return 2
        job_kind, job_payload, current_page = picked
        print(f"[MANUAL JOB START] id={job_id} kind={job_kind} worker={worker}", flush=True)
        try:
            payload = json.loads(job_payload)
            method = selected_method(conn, job_kind, payload, job_id)
            if not method:
                return 2
            fetched_pages, fetched_items = run_selected(job_kind, payload, None, current_page, job_id, method)
        except Exception:
            err = traceback.format_exc()
            print(err, flush=True)
            cur.execute(SQL_MARK_ERROR, now_jst(), err[-4000:], job_id)
            conn.commit()
            return 1
        cur.execute(SQL_MARK_DONE, now_jst(), fetched_pages, fetched_items, job_id)
        conn.commit()
        print(f"[MANUAL JOB DONE] id={job_id} pages={fetched_pages} items={fetched_items}", flush=True)
        return 0
    finally:
        conn.close()


# =========================
# Worker main loop
# =========================
def main():
    print(f"[WORKER START] {WORKER_NAME}", flush=True)

    if CHECK_SWAP:
        warn_if_no_swap()

    print(f"[SEARCH MODE] mst.control優先 (初期ブラウザ設定={SEARCH_FETCH_MODE})", flush=True)

    # Playwright は worker lifetime で1回だけ起動
    with sync_playwright() as p:
        browser, page = open_browser_if_needed(p)
        browser_job_count = 0
        page_job_count = 0
        last_blocked_log = 0.0
        next_block_check = 0.0

        while True:
            # 検索APIの共有停止中はM/MSの検索を止め、他の仕入先は処理する。
            # 解除は、全台で1ワーカーだけが間隔を空けて検索APIを1回試し、200 だったとき（または手動。
            # apps/adapters/search_api_block.py。2026-11-22 は全8台が約2.5時間、人が消すまで止まっていた）
            if time.monotonic() >= next_block_check and os.path.exists(SEARCH_API_BLOCKED_FILE):
                next_block_check = time.monotonic() + 60
                if time.time() - last_blocked_log >= 600:
                    print(f"[SEARCH_API][BLOCKED] {SEARCH_API_BLOCKED_FILE} があるためM/MS検索を停止", flush=True)
                    last_blocked_log = time.time()
                try:
                    if search_api_block.on_blocked_wait(SEARCH_API_BLOCKED_FILE, _probe_search_api) == "removed":
                        continue
                except Exception as e:
                    print(f"[SEARCH_API][BLOCKED] 自動復旧の確認に失敗（1分後に再試行）: {type(e).__name__}: {e}", flush=True)
                # 制限中は該当の検索を保留し、他仕入先の処理は継続する。

            conn = get_sql_server_connection()
            conn.autocommit = False
            from apps.inventory import source_recovery
            source_recovery.poll(conn, p)
            cur = None
            try:
                cur = conn.cursor()
                # locked_at は datetime2(0)。完了時にもこの取得時刻で担当を照合する。
                locked_at = now_jst().replace(microsecond=0)
                cur.execute(SQL_PICK_JOBS, WORKER_NAME, locked_at, locked_at)
                jobs = cur.fetchall()
                conn.commit()
                print(f"[PICK] fetched jobs={len(jobs)} committed", flush=True)
            except Exception:
                conn.rollback()
                traceback.print_exc()
                time.sleep(POLL_SEC)
                continue
            finally:
                if cur:
                    try:
                        cur.close()
                    except Exception:
                        pass


            if not jobs:
                time.sleep(POLL_SEC)
                continue

            for job_id, job_kind, job_payload, current_page in jobs:
                print(f"[JOB START] id={job_id} kind={job_kind}", flush=True)
                cur2 = None

                try:
                    payload = json.loads(job_payload)
                    method = selected_method(conn, job_kind, payload, job_id)
                    if not method:
                        remove_status_file()
                        if os.environ.get("ONESHOT") == "1":
                            return
                        continue
                except Exception:
                    conn.rollback()
                    with conn.cursor() as invalid:
                        invalid.execute(SQL_MARK_ERROR, now_jst(), traceback.format_exc()[-4000:], job_id)
                    conn.commit()
                    continue

                if (job_kind == "fetch_active_ebay" and payload.get("vendor_name") == YS_VENDOR_NAME
                        and payload.get("ys_distributed") == 1):
                    try:
                        result = ys_run_with_timeout(payload, job_id, method)
                    except Exception:
                        result = (None, None, None, traceback.format_exc()[-4000:])
                    ys_finish_job(conn, job_id, locked_at, payload, *result)
                    remove_status_file()
                    print(f"[YS END] id={job_id} result={result}", flush=True)
                    if os.environ.get("ONESHOT") == "1":
                        return
                    continue

                try:
                    start_page = current_page

                    if method == sm.PLAYWRIGHT and page is None:
                        browser = launch_browser(p)
                        page = open_search_page(browser)
                    fetched_pages, fetched_items = run_selected(job_kind, payload, page, start_page, job_id, method)

                    cur2 = conn.cursor()
                    now = now_jst()
                    cur2.execute(SQL_MARK_DONE, now, fetched_pages, fetched_items, job_id)
                    conn.commit()
                    remove_status_file()
                    print(f"[JOB DONE] id={job_id}", flush=True)

                except RakumaHttpError as e:
                    try:
                        handle_rakuma_http_error(conn, job_id, payload, e)
                    except Exception:
                        conn.rollback()
                        traceback.print_exc()

                except RuntimeError as e:
                    if "FETCH_TIMEOUT" in str(e) or "BROWSER_BROKEN" in str(e):
                        print(f"[BROWSER RESTART: {e}]", flush=True)

                        try:
                            page.close()
                        except Exception:
                            pass
                        try:
                            browser.close()
                        except Exception:
                            pass

                        browser, page = open_browser_if_needed(p)

                        # statusファイルは release_job() 成功後に消す。先に消すと、release_job() が
                        # DB接続断(08S01)で失敗してワーカーが落ちた際、ジョブが running のまま
                        # watchdog の監視対象からも外れて取り残される（2026-10-06〜10-16 に5件発生）。
                        release_job(conn, job_id)

                        remove_status_file()
                        continue

                    with conn.cursor() as failed:
                        failed.execute(SQL_MARK_ERROR, now_jst(), traceback.format_exc()[-4000:], job_id)
                    conn.commit()
                    remove_status_file()

                except Exception:
                    err = traceback.format_exc()
                    print(err.encode("utf-8", errors="ignore").decode("utf-8"), flush=True)
                    try:
                        cur2 = conn.cursor()
                        now = now_jst()
                        cur2.execute(SQL_MARK_ERROR, now, err[-4000:], job_id)
                        conn.commit()
                        remove_status_file()
                    except Exception:
                        conn.rollback()
                        traceback.print_exc()

                finally:
                    if cur2:
                        try:
                            cur2.close()
                        except Exception:
                            pass 

                browser_job_count += 1
                page_job_count += 1            

                if page_job_count >= PAGE_RESTART_EVERY:

                    print("[PAGE RESTART]", flush=True)

                    try:
                        page.close()
                    except Exception:
                        pass

                    page = open_search_page(browser) if browser is not None else None

                    page_job_count = 0

                if browser_job_count >= BROWSER_RESTART_EVERY:

                    print("[BROWSER RESTART]", flush=True)

                    try:
                        page.close()
                    except Exception:
                        pass

                    try:
                        browser.close()
                    except Exception:
                        pass

                    browser, page = open_browser_if_needed(p)

                    browser_job_count = 0
                    page_job_count = 0

                if os.environ.get("ONESHOT") == "1":
                    return

if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--manual-job":
        sys.exit(run_manual_job(int(sys.argv[2])))
    main()
