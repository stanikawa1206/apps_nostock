# ============================================
# 改善方針メモ（2026-03-21）
# ============================================

# ■目的
# パフォーマンス改善（原因切り分け優先）
# 一度に複数変更は行わない

# ----------------------------
# ■やること（今回）
# ----------------------------
# ③ pullバッチ化
# - pull_one_remaining_target を複数件取得に変更（TOP(5) or TOP(10)）
# - UPDATE + OUTPUT のロック方式は維持
# - Python側はループ処理に変更

# ----------------------------
# ■やらないこと（今回は触らない）
# ----------------------------
# ② 並列化（worker内並列）
# - メモリ増加・不安定化リスクのため保留

# ① ページアクセス最適化（API化など）
# - 影響範囲が大きいため後回し

# ④ Selenium整理
# - 現状維持（shops対応のため）

# ----------------------------
# ■想定効果
# ----------------------------
# ・DBアクセス回数削減
# ・lock競合軽減
# ・1.5〜2倍程度の速度改善を期待

# ----------------------------
# ■注意点
# ----------------------------
# ・SELECT → 後UPDATE は禁止（競合発生）
# ・必ず UPDATE + OUTPUT で一括取得する
# ・既存ロック設計は絶対に崩さない

# ----------------------------
# ■次の判断
# ----------------------------
# ・③適用後の速度を確認
# ・まだ遅い場合のみ②（並列化）を検討
# ============================================



from __future__ import annotations

import glob
import os
import random
import re
import socket
import sys
import time
import unicodedata
from urllib.parse import urljoin
from datetime import datetime


def disable_console_quick_edit():
    # LOCAL_CHECK は親とは別のコンソール。選択中は通常処理と監視の print が両方止まる。
    if os.name != "nt":
        return
    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    try:
        # 標準入力がリダイレクトされていても、自分のコンソールだけを変更する。
        with open("CONIN$", "rb+", buffering=0) as console:
            handle = wintypes.HANDLE(msvcrt.get_osfhandle(console.fileno()))
            mode = wintypes.DWORD()
            if not kernel.GetConsoleMode(handle, ctypes.byref(mode)):
                raise ctypes.WinError(ctypes.get_last_error())
            flags = (mode.value & ~0x0040) | 0x0080  # QuickEdit OFF, ExtendedFlags ON
            if not kernel.SetConsoleMode(handle, flags):
                raise ctypes.WinError(ctypes.get_last_error())
    except OSError as exc:
        print(f"[CONSOLE] QuickEdit 無効化をスキップ: {exc}", file=sys.stderr)


if __name__ == "__main__":
    disable_console_quick_edit()

import pyodbc
import requests
from pathlib import Path
from typing import Optional

from selenium import webdriver  # 型注釈用
from playwright.sync_api import sync_playwright

# ===== プロジェクトルートを sys.path に追加（最初にやる）=====
PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# ===== その後で apps を import =====
from apps.adapters.mercari_item_status import (
    Status,
    apply_default_route_filter,
    detect_status_from_mercari,
    detect_status_from_mercari_shops,
    fetch_shops_product_json,
    shops_api_out_of_stock,
    handle_listing_delete,
    handle_listing_price_update,
)
from apps.adapters.mercari_scraper import build_driver
from apps.inventory import ops_stats
from apps.common.utils import get_sql_server_connection, compute_start_price_usd
from apps.common.process_watchdog import kill_own_descendants, playwright_driver_monitor, start_watchdog
from apps.adapters.rakuma_item_status import check_browser_stock, check_rakuma_item_status, RakumaItemUnavailableError, RakumaHttpError
from apps.adapters import yahoo_fleamarket as yahoo
from apps.common import yahoo_shopping as ys

# 1回の繰り返し（10件ごとのブラウザ再起動・対象取得・1商品の処理）の上限秒数。これを超えたら
# 子孫を kill して exit 2 で自己終了し、check_remaining_ebay.sh がこの実行だけを片付けて再起動する。
# 2026-09-30 の実測（1,670件）は1件の処理 p50=2.9秒 / p99=16秒 / p99.9=25秒 / 最大26秒、
# 取得間隔（ブラウザ再起動込み）最大82秒。1件の中の各通信にはそれぞれ上限があり
# （Playwright: goto 10秒・items/get 待ち10秒・スクロール5秒・削除マーカー2秒×4 を最大2回、
#   eBay 削除 API: GET 30秒 + DELETE 30秒、Selenium: ページ読込30秒・HTTP 読取120秒）、
# 全部が上限まで掛かっても数分で終わる。10分はそれを上回り、実測最大の7倍以上。
CHECK_ITEM_WATCHDOG_TIMEOUT_SEC = 10 * 60

# 判定不可の後回し再取得（2026-11-27）。1回目の判定不可（取得の中の1秒後の retry も失敗）では status を書かず、
# remaining_check_by にこの印を入れて後回しにし、後続の商品を先に処理する。未処理の商品が無くなってから、
# 最後の失敗から RETRY_WAIT_SEC 秒以上たった商品をもう一度取得する（別の台・ワーカーが取ることもある）。
# 2回目も判定不可の時だけ、従来どおり status='判定不可'（出品維持）にして異常明細に記録する。
# 印は reset_remaining_flags（サイクルの開始）が remaining_check_by ごと消す。
RETRY_WAIT_MARK = "retry_wait"
YS_WAIT_LT = "retry_ys_lt"
YS_WAIT_404 = "retry_ys_404"
RAKUMA_WAIT_404 = "retry_r_404"
# 2026-12-17: YS の納期不明・同じストアの休止も、後回しの再取得で同じ原因の時だけ終了する（下の YS_CONFIRM_STATUSES）
YS_WAIT_NOLT = "retry_ys_nolt"
YS_WAIT_SUSPEND = "retry_ys_susp"
YS_NOLT_STATUS, YS_SUSPEND_STATUS = "納期不明", "ストア休止"
# 2026-12-18: 明確な複数バリエーション（有効で異なる skuId が2つ以上。別ページの選択肢は対象外）も同じく再取得で確認して終了
YS_WAIT_MULTI = "retry_ys_mult"   # 列の長さが未確認のため既存の印（最長13文字）を超えない
YS_MULTI_STATUS = "複数バリエーション"
# 2026-12-19: 別ページ型のバリエーション（同じストアの別の商品ページに色違い等がある）も、自分と別の商品ページへの参照を
# 商品データから確かめられた時だけ、同じく再取得で確認して終了（_ys_link_variants）。複数SKU とは状態・印を分ける。
YS_WAIT_LINKV = "retry_ys_link"   # 既存の印の最長（13文字）を超えない
YS_LINKV_STATUS = "別ページ選択肢"
YS_PERIOD_STATUS, YS_WAIT_PERIOD = "販売期間終了", "retry_ys_end"
YS_BEFORE_STATUS, YS_WAIT_BEFORE = "販売期間開始前", "retry_ys_pre"
YS_CONFIRM_STATUSES = {YS_NOLT_STATUS: YS_WAIT_NOLT, YS_SUSPEND_STATUS: YS_WAIT_SUSPEND, YS_MULTI_STATUS: YS_WAIT_MULTI,
                       YS_LINKV_STATUS: YS_WAIT_LINKV, YS_PERIOD_STATUS: YS_WAIT_PERIOD,
                       YS_BEFORE_STATUS: YS_WAIT_BEFORE}
RETRY_MARKS = (RETRY_WAIT_MARK, RAKUMA_WAIT_404, YS_WAIT_LT, YS_WAIT_404, *YS_CONFIRM_STATUSES.values())
RETRY_MARKS_SQL = ", ".join(f"N'{m}'" for m in RETRY_MARKS)
RETRY_WAIT_SEC = 60
# 1回目の判定不可の実績（trx.inventory_ops_stats の kind）。在庫チェックの件数・成功率には入れず、
# 広範囲な障害の監視（ops_alerts）の失敗には数える（全面停止の時に、後回しの再取得を待たずに気付くため）。
RETRY_WAIT_KIND = ops_stats.CHECK_RETRY_WAIT_KIND

# ===== UTF-8 出力の強制（絵文字/日本語の安全化） =====
if os.name == "nt" and hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
        sys.stderr.reconfigure(encoding="utf-8", line_buffering=True)
    except Exception:
        pass

# ===== ログ保存（コンソール出力はそのまま維持しつつファイルにも保存） =====
# 既存の print() / 判定ロジックには一切手を入れず、stdout/stderr を tee するだけ。
# ログ保存に失敗しても在庫管理処理自体は止めない（_Tee / セットアップ全体を try/except で保護）。
class _Tee:
    def __init__(self, *streams):
        self._streams = streams

    def write(self, data):
        for s in self._streams:
            try:
                s.write(data)
            except Exception:
                pass

    def flush(self):
        for s in self._streams:
            try:
                s.flush()
            except Exception:
                pass

try:
    # テストでは apps/tests/__init__.py が一時ディレクトリを NOSTOCK_LOG_DIR に入れる（本番ログに書かない）
    LOG_DIR = os.environ.get("NOSTOCK_LOG_DIR") or os.path.join(str(PROJECT_ROOT), "logs")
    os.makedirs(LOG_DIR, exist_ok=True)

    _CHECK_REMAINING_PID = os.getpid()
    _log_path = os.path.join(LOG_DIR, f"check_remaining_{_CHECK_REMAINING_PID}.log")
    _log_file = open(_log_path, "a", encoding="utf-8", buffering=1)
    sys.stdout = _Tee(sys.stdout, _log_file)
    sys.stderr = _Tee(sys.stderr, _log_file)

    # 30日を超えた check_remaining_*.log のみ起動時に削除（他プログラムのログには触れない）
    _LOG_RETENTION_SEC = 30 * 24 * 60 * 60
    for _f in glob.glob(os.path.join(LOG_DIR, "check_remaining_*.log")):
        try:
            if time.time() - os.path.getmtime(_f) > _LOG_RETENTION_SEC:
                os.remove(_f)
        except Exception:
            pass
except Exception:
    pass

# ===== 軽量ロガー & セーフクローズ =====
from datetime import datetime

def safe_quit(driver: Optional[webdriver.Chrome]) -> None:
    """Selenium driver を安全終了"""
    if driver is None:
        return
    try:
        driver.quit()
    except Exception:
        pass

# ===== パス設定 & インポート =====
from apps.common.utils import get_sql_server_connection, compute_start_price_usd
from apps.adapters.mercari_scraper import build_driver

# ===================== 設定 =====================
TEST_MODE =False
TEST_URLS = ["m29108294683"]

HEADLESS = True

RATE = {
    "detail": (2.5, 5.0),
    "cooldown_every": 60,
    "cooldown_sleep": (45, 90),
    "retry_waits": [1.0, 2.0, 4.0],
}


# ===================== Yahoo!ショッピング（YS。2026-12-07 試験） =====================
# 2026-12-07 本番開始: 定期の在庫確認（pull_remaining_targets・count_total_remaining）の仕入先に YS を入れた。
# YS の出品は川島×スカーフメンズ×turuya783 だけ（新規出品は候補関数で止めてあり、手動の publish_ebay --one-sku のみ）。
# --dry-run-one は、明示した1件を書き込みなしで既存の判定（process_status_and_sync）に通す確認用。
YS_VENDOR_NAME = "Yahoo!ショッピング"
YS_STORE_HOST = "store.shopping.yahoo.co.jp"
YS_WEB_INTERVAL_SEC = 3.5   # 公開 Web へのアクセスは3秒以上あける
_ys_last_access = 0.0


# 商品ページの応答の分類（_ys_classify）。2026-12-07 実測:
#   在庫ありの商品（turuya783/316792）: HTTP 200・pageProps.item あり（srid=商品コード）
#   在庫なしの商品（turuya783/325564）: HTTP 200・item あり・stock.isAvailable=false・quantity=0
#     （shippingType=Waiting・isBackOrder=true・isOnSale=true のまま）
#   存在しない商品コード（turuya783/zz9999999999）: HTTP 404・リダイレクトなし・pageProps.error={"errorType":"notfound"}・item なし
# 削除された実在商品の応答はまだ実測していない。そのため 404 だけでは削除にせず、
#   ① 同じ回の中で 404（notfound）が2回続く（YS_WEB_INTERVAL_SEC 以上あける）
#   ② 同じストアの既知の別商品（trx.vendor_item の販売中）が正常（200・item あり・同じ商品コード・営業中）
#      2026-12-16 追加: その別商品が DB に1件も無い時だけ、代わりに同じストアのトップページが正規の営業ページ
#      （_ys_store_top_ok: 200・転送なし・Next.js の page がストアトップ・sellerid/seller.id が同じ・営業中）でも可。
#      単なる 200・エラー/制限（489 等）・他店や notfound への転送は不可。対照商品があって正常でない時は従来どおり不可。
# の両方を満たした時だけ「削除」とする。さらに process_status_and_sync で、後回しの再取得（2回目の取得）で
# もう一度 ①② を満たすまでは判定不可（出品維持）にする（初回の 404 では終了しない）。
# 対照もnotfoundならストアトップを確認し、同店の休店案内への転送だけは「ストア休止」として再確認する。
# その他のリダイレクト（3xx）・404 で notfound でない・5xx・429・通信エラー・解析できない・対照が正常でない は 判定不可。
YS_OK, YS_NOTFOUND, YS_UNKNOWN = "ok", "notfound", "unknown"
YS_SUSPENDED = "suspended"   # 同じストアの休止ページへの転送（2026-12-17）


YS_REMAINING_COOLDOWN_SEC = 3600


class YsRemainingPaused(Exception):
    pass


def _ys_last_489_path():
    return PROJECT_ROOT / "logs" / "ys_remaining_last_489.flag"


def _ys_remaining_paused():
    last_489, retry_until = ys.access_pauses(_ys_last_489_path())
    now = time.time()
    if now < retry_until:
        return True
    cycle_start = os.environ.get("YS_REMAINING_CYCLE_START")
    if cycle_start:
        return last_489 >= float(cycle_start)
    return (socket.gethostname().casefold() != "mouse"
            and now - last_489 < YS_REMAINING_COOLDOWN_SEC)


def _ys_get(url: str) -> requests.Response:
    """公開 Web を1件取る（前回のアクセスから YS_WEB_INTERVAL_SEC 以上あける。リダイレクトは追わない）。"""
    global _ys_last_access
    wait = YS_WEB_INTERVAL_SEC - (time.time() - _ys_last_access)
    if wait > 0:
        time.sleep(wait)
    if _ys_remaining_paused():
        raise YsRemainingPaused(url)
    host = socket.gethostname().casefold()
    try:
        resp = web_transport.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=30, allow_redirects=False)
    except requests.RequestException as exc:
        print(f"[YS REMAINING HTTP] {datetime.now().astimezone().isoformat()} host={host} error={type(exc).__name__} {url}", flush=True)
        raise
    finally:
        _ys_last_access = time.time()
    print(f"[YS REMAINING HTTP] {datetime.now().astimezone().isoformat()} host={host} status={resp.status_code} {url}", flush=True)
    sm.observe(resp.status_code, url, resp.headers)
    remaining_489 = resp.status_code == 489 and host != "mouse"
    ys.record_access_pause(_ys_last_489_path(), resp, remaining_489=remaining_489)
    if remaining_489:
        raise YsRemainingPaused(url)
    resp.encoding = "utf-8"
    return resp


def _ys_url_parts(url: str) -> tuple[str, str]:
    m = re.fullmatch(r"https://" + re.escape(YS_STORE_HOST) + r"/([^/]+)/([^/]+)\.html", url)
    if not m:
        raise ValueError(f"YS の商品 URL でない: {url}")
    return m.group(1), m.group(2)


def _ys_suspend_redirect(resp, url: str, seller_id: str) -> bool:
    """同じストアの休店案内に直接転送された時だけ。別店舗・別ホストには追従しない。"""
    loc = resp.headers.get("Location")
    if resp.status_code not in (301, 302, 303, 307, 308) or not loc:
        return False
    try:
        return urljoin(url, loc) == f"https://{YS_STORE_HOST}/{seller_id}/suspend.html"
    except ValueError:
        return False


def _ys_classify(url: str) -> tuple[str, dict, str]:
    """(YS_OK / YS_NOTFOUND / YS_SUSPENDED / YS_UNKNOWN, pageProps, 説明)。通信エラーも YS_UNKNOWN。"""
    seller_id, code = _ys_url_parts(url)
    try:
        resp = _ys_get(url)
    except requests.RequestException as e:
        return YS_UNKNOWN, {}, f"{type(e).__name__}: {str(e)[:100]}"
    if resp.is_redirect or 300 <= resp.status_code < 400:
        loc = resp.headers.get("Location")
        # 2026-12-17: 同じストアの休止ページ（https://store.shopping.yahoo.co.jp/<同じストアID>/suspend.html。
        # 12/17 a-little は Location=/a-little/suspend.html）への転送だけをストア休止とする。転送は追わない。
        if _ys_suspend_redirect(resp, url, seller_id):
            return YS_SUSPENDED, {}, f"HTTP {resp.status_code} リダイレクト Location={loc}"
        return YS_UNKNOWN, {}, f"HTTP {resp.status_code} リダイレクト Location={loc}"
    if resp.status_code not in (200, 404):
        return YS_UNKNOWN, {}, f"HTTP {resp.status_code}"
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resp.text, re.S)
    if not m:
        return YS_UNKNOWN, {}, f"HTTP {resp.status_code} __NEXT_DATA__ なし"
    import json
    try:
        nd = json.loads(m.group(1))
    except ValueError as e:
        return YS_UNKNOWN, {}, f"HTTP {resp.status_code} __NEXT_DATA__ 解析失敗 {e}"
    # 2026-12-17: 型の壊れた __NEXT_DATA__ も例外にせず判定不可にする
    props = nd.get("props") if isinstance(nd, dict) else None
    pp = (props.get("pageProps") if isinstance(props, dict) else None) or {}
    if not isinstance(pp, dict) or not isinstance(pp.get("item") or {}, dict) or \
            not isinstance(pp.get("seller") or {}, dict):
        return YS_UNKNOWN, {}, f"HTTP {resp.status_code} __NEXT_DATA__ の形式が不正"
    err = pp.get("error")
    it = pp.get("item") or {}
    if resp.status_code == 404:
        if isinstance(err, dict) and err.get("errorType") == "notfound" and not it and not pp.get("redirect"):
            return YS_NOTFOUND, pp, "HTTP 404 errorType=notfound"
        return YS_UNKNOWN, pp, f"HTTP 404 だが notfound でない error={str(err)[:80]}"
    seller = pp.get("seller") or {}
    if (err or not it or str(it.get("srid") or "") != code or str(seller.get("id") or "") != seller_id
            or pp.get("redirect")):
        return YS_UNKNOWN, pp, (f"HTTP 200 だが商品を確認できない error={str(err)[:60]} srid={it.get('srid')} "
                                f"seller={seller.get('id')}")
    return YS_OK, pp, "HTTP 200"


def _ys_control_url(seller_id: str, exclude_code: str) -> Optional[str]:
    """同じストアの既知の別商品（trx.vendor_item の販売中で、最後に確認した日時が新しいもの）の URL。SELECT のみ。"""
    conn = get_sql_server_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT TOP 1 vendor_item_id FROM trx.vendor_item
             WHERE vendor_name = ? AND seller_id = ? AND vendor_item_id <> ? AND status = N'販売中'
               AND vendor_item_id LIKE ? ESCAPE '\\'
             ORDER BY last_checked_at DESC
        """, YS_VENDOR_NAME, seller_id, f"{seller_id}_{exclude_code}",
                    seller_id.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") + "\\_%")
        row = cur.fetchone()
    finally:
        conn.close()
    if not row:
        return None
    code = row[0].split("_", 1)[1] if "_" in row[0] else None
    return f"https://{YS_STORE_HOST}/{seller_id}/{code}.html" if code else None


YS_STORE_TOP_PAGE = "/storefront/[sellerid]/top"   # ストアトップの Next.js の page（2026-12-16 実測）


def _ys_store_top_ok(seller_id: str) -> tuple[bool, str]:
    """
    同じストアのトップページ（https://store.shopping.yahoo.co.jp/<ストアID>/）が正規の営業ページか。(可否, 説明)。
    2026-12-16 実測: 営業中のストア（j-field）は HTTP 200・page=/storefront/[sellerid]/top・query.sellerid と
    seller.id がストアID・isOpen=true・isSuspend/isClose=false・error/redirect なし。存在しないストアは
    302 で https://shopping.yahoo.co.jp/err/notfound.html へ転送。リダイレクトは追わず、全条件を満たす時だけ True。
    """
    url = f"https://{YS_STORE_HOST}/{seller_id}/"
    try:
        resp = _ys_get(url)
    except requests.RequestException as e:
        return False, f"ストアトップ取得失敗 {type(e).__name__}"
    if resp.status_code != 200 or resp.is_redirect:
        return False, f"ストアトップ HTTP {resp.status_code} Location={resp.headers.get('Location')}"
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resp.text, re.S)
    if not m:
        return False, "ストアトップ __NEXT_DATA__ なし"
    import json
    try:
        nd = json.loads(m.group(1))
    except ValueError:
        return False, "ストアトップ __NEXT_DATA__ 解析失敗"
    pp = (nd.get("props") or {}).get("pageProps") or {}
    seller = pp.get("seller") or {}
    query = nd.get("query") or {}
    if nd.get("page") != YS_STORE_TOP_PAGE or str(query.get("sellerid") or "") != seller_id:
        return False, f"ストアトップでない page={nd.get('page')} sellerid={query.get('sellerid')}"
    if pp.get("error") or pp.get("redirect"):
        return False, f"ストアトップ error={str(pp.get('error'))[:60]} redirect={str(pp.get('redirect'))[:60]}"
    if str(seller.get("id") or "") != seller_id:
        return False, f"ストアトップの seller が違う {seller.get('id')}"
    if seller.get("isOpen") is not True or seller.get("isSuspend") is not False or seller.get("isClose") is not False:
        return False, (f"ストアが営業中でない isOpen={seller.get('isOpen')} isSuspend={seller.get('isSuspend')} "
                       f"isClose={seller.get('isClose')}")
    return True, f"ストアトップ {url} は営業中"


# 納期不明（2026-12-17 合意）: 商品情報を正常に取得できた同じ商品（在庫品・在庫あり・価格あり・販売中・ストア営業中）で、
# 配送データの形式が正しく、到着日を決められない時。次のどちらかなら 納期不明（後回しの再取得でも同じ時に終了）:
#   - 納期の表示が空・なし（実例: 5980watch「発送日情報なし」・最短到着日なし）
#   - 読み取れるが日数が特定できない文言（実例: a-little「発売して0〜2日後に発送予定」、入荷次第発送・受注生産 等）
# 終了しない（判定不可・メールは従来どおり）: 配送データの形式の異常・項目の欠け・到着日の形式の異常、否定・在庫ありの語
# （予約商品ではありません・入荷済・在庫あり・発売中・即納）、確定した日付・日数が未確定の出来事（入荷・発売・予約・
# 取り寄せ・受注）に結び付かずに書かれている（実例: branddepot「12時までの注文で12/14までに発送予定」・3営業日以内に発送）。
YS_NOLT_EMPTY_TEXTS = ("", "ー", "-", "－", "―", "なし", "無し", "未定")
YS_NOLT_NEGATION_RE = re.compile(
    r"(?:入荷|予約|取り?寄せ|取寄|受注)\s*(?:の\s*)?(?:商品|品|生産)?\s*(?:は|の)?\s*(?:ではありません|ではございません|ではない|じゃない|不要|無し|なし|済)"
    r"|発売中|発売済|在庫あり|在庫有|即納")
YS_NOLT_DEFINITE_RE = re.compile(
    r"\d{1,2}\s*/\s*\d{1,2}|\d{1,2}\s*月\s*\d{1,2}\s*日|\d+\s*(?:[〜~\-]\s*\d+\s*)?(?:営業)?日"
    r"|\d+\s*(?:週間|ヶ月|ケ月|か月|カ月)|即日|当日|本日|今日|翌日|翌営業日|明日|明後日|最短")
YS_NOLT_UNKNOWN_EVENT_RE = re.compile(r"発売|入荷|予約|取り?寄せ|取寄|受注")
YS_NOLT_IMMEDIATE_RE = re.compile(r"即日|当日|本日|今日|翌日|翌営業日|明日|最短")


def _ys_delivery_schema_error(it: dict) -> Optional[str]:
    """商品ページの配送データ（item.delivery）の型が壊れていれば説明（ys.detail_days の前に見る）。"""
    d = it.get("delivery")
    if not isinstance(d, dict):
        return "delivery が無い・形式不正"
    if d.get("messageText") is not None and not isinstance(d["messageText"], str):
        return "messageText の形式不正"
    ml = d.get("methodList")
    if ml is not None and not (isinstance(ml, list) and all(isinstance(m, dict) for m in ml)):
        return "methodList の形式不正"
    if any(m.get("shortestDate") is not None and not isinstance(m["shortestDate"], (str, int)) for m in ml or []):
        return "shortestDate の形式不正"
    if d.get("holidayList") is not None and not isinstance(d["holidayList"], list):
        return "holidayList の形式不正"
    return None


def _ys_nolt_reason(it: dict, text: str) -> Optional[str]:
    """
    ys.detail_days が到着日を返さなかった商品（配送データの型は _ys_delivery_schema_error で確認済み）について、
    納期不明（終了してよい）なら None、終了してはいけないならその説明を返す。上のコメント参照。
    """
    if text in ("到着日形式不明", "到着日不正", "到着日要再確認"):
        return f"到着日の形式が不正 {text}"
    delivery = it.get("delivery") or {}
    if "messageText" not in delivery or not isinstance(delivery.get("methodList"), list):
        return "配送データの項目が欠けている"
    if any(m.get("shortestDate") for m in delivery["methodList"]):
        return "最短到着日があるのに決められない"
    msg = unicodedata.normalize("NFKC", delivery.get("messageText") or "").strip()
    if msg in YS_NOLT_EMPTY_TEXTS:
        return None
    if YS_NOLT_NEGATION_RE.search(msg):
        return f"納期の表示に否定・在庫ありの語 {msg[:40]}"
    if YS_NOLT_DEFINITE_RE.search(msg) and (not YS_NOLT_UNKNOWN_EVENT_RE.search(msg) or YS_NOLT_IMMEDIATE_RE.search(msg)):
        return f"納期が書かれているのに決められない {msg[:40]}"
    return None


# 明示的に仕入対象外の配送区分（isBackOrder=true と両方そろった時だけ。check_ys_item_status の最後）
# 2026-12-20: 入荷待ち（Waiting）も追加。実例: 谷川④ 138016813027 10keiya_169707（isAvailable=True quantity=28
# shippingType=Waiting isBackOrder=True）。在庫数量が正でも仕入対象外（売り切れ・isOnSale/isBackOrder の確認は従来どおり）。
YS_UNSOURCEABLE_SHIPPING = {"BackOrder": "取り寄せ", "MadeToOrder": "受注生産", "Waiting": "入荷待ち"}


def _ys_variant_detail(it: dict) -> str:
    """
    ys.variant_reason が空でなかった時の内訳（2026-12-18。ログ用）。在庫数量は使わない・出さない。
    実例: 川島 237248662683 redrose_31ck190002 は理由がログに残らず、どの条件か分からなかった。
    """
    variants = it.get("individualItemList")
    mv = it.get("multipleVariations")   # 別ページの選択肢（件数だけ。リストでなければ有無）
    parts = [f"multipleVariations={len(mv) if isinstance(mv, list) else bool(mv)}"
             + (f"(keys={','.join(sorted(map(str, mv))[:12])})" if isinstance(mv, dict) else ""),
             f"individualItemList={'list' if isinstance(variants, list) else type(variants).__name__}"
             f"({len(variants) if isinstance(variants, list) else '-'})"]
    if isinstance(variants, list) and variants and isinstance(variants[0], dict):
        sku = variants[0]
        stock = sku.get("stock") if isinstance(sku.get("stock"), dict) else {}
        d = sku.get("delivery") if isinstance(sku.get("delivery"), dict) else {}
        parts += [f"skuId={'あり' if sku.get('skuId') else 'なし'}", f"sku.isAvailable={stock.get('isAvailable')}",
                  f"isReserveOverdraft={stock.get('isReserveOverdraft')}", f"isPreOrder={sku.get('isPreOrder')}",
                  f"needsReload={sku.get('needsReload')}", f"sku.shippingType={d.get('shippingType')}",
                  f"sku.isBackOrder={d.get('isBackOrder')}", f"sku.price={sku.get('price')}",
                  f"applicablePrice={it.get('applicablePrice')}"]
    return " ".join(parts)


def _ys_definite_multi(it: dict, reason: str) -> Optional[str]:
    """
    明確な複数バリエーションならその説明、そうでなければ None（2026-12-18）。
      - 複数SKU: individualItemList が dict だけの list で、skuId が空でない文字列・全て異なり、2件以上
        （実例: redrose_31ck190002 12/18 [YS_VARIANT] 理由=複数SKU individualItemList=list(2)）
    skuId の欠け・重複・形式不正は None（判定不可のまま。終了しない）。
    別ページの選択肢（multipleVariations）はここでは扱わない（2026-12-19 から _ys_link_variants。axisCount は軸の数で
    選択肢の数とは限らないため、axisCount・真偽値だけでは終了しない）。
    """
    if reason == "複数SKU":
        skus = it.get("individualItemList")
        if not isinstance(skus, list) or len(skus) < 2 or not all(isinstance(s, dict) for s in skus):
            return None
        ids = [s.get("skuId") for s in skus]
        if not all(isinstance(i, str) and i.strip() for i in ids):
            return None
        ids = [i.strip() for i in ids]
        if len(set(ids)) != len(ids):
            return None
        return f"複数SKU {len(ids)}件"
    return None


# 2026-12-19: 別ページ型のバリエーション（item.multipleVariations。色違い等が同じストアの別の商品ページ）。
# 実例: 谷川④ 138014460692 joshin_4549526303180-51-57677（2色）・138014452743 joshin_4549526415593-51-57677（5色）は
# [YS_VARIANT] 理由=別ページの選択肢あり multipleVariations=True individualItemList=list(0) で判定不可が続いていた
# （multipleVariations=True はログの要約で、list でない値を bool にしたもの）。公開の商品ページの色の選択欄は、自分を含む
# 同じストアの商品ページ（https://store.shopping.yahoo.co.jp/joshin/<商品コード>.html）へのリンクだった（12/19 確認）。
# 12/19 の実測（probe_joshin.py を2回）: multipleVariations.isDisplayMultipleVariations=true・variationItems=list(2/5)・
# currentVariationItem.variations[0].values[*].targetVariationItemUrl が同じストアの商品ページの URL（自分を含む）。
# multipleVariations の中の商品の参照（同じストアの商品ページの URL・パス、キー srid の商品コード）を集め、次の全部を
# 満たす時だけ「別ページ選択肢」とする:
#   - isDisplayMultipleVariations が true（実測どおり。ページに選択欄を表示する時だけ）
#   - 自分の商品コードがあり、自分と別の商品コードが1つ以上ある
#   - このページの individualItemList が空の list（実例と同じ。このページの SKU と区別できない時は扱わない）
#   - 他のストアの商品ページへの参照・形式の壊れた参照（srid が文字列でない・空 等）・大きすぎる/深すぎる構造が無い
# axisCount・真偽値・件数だけ、参照が自分だけ・自分が無い、は終了しない（従来どおり判定不可）。
YS_LINKV_REASON = "別ページの選択肢あり"   # ys.variant_reason の戻り値
YS_LINKV_URL_RE = re.compile(r"(?:https:)?//" + re.escape(YS_STORE_HOST) + r"/([^/?#\s]+)/([^/?#\s]+)\.html(?:[?#]\S*)?")
YS_LINKV_PATH_RE = re.compile(r"/([^/?#\s]+)/([^/?#\s]+)\.html(?:[?#]\S*)?")
YS_LINKV_CODE_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
YS_LINKV_MAX_DEPTH, YS_LINKV_MAX_NODES = 8, 5000


def _ys_link_variants(it: dict, reason: str, seller_id: str, code: str) -> tuple[Optional[str], str]:
    """(別ページ選択肢の説明 または None, 終了しない理由)。上のコメント参照。在庫数量は使わない。"""
    if reason != YS_LINKV_REASON:
        return None, f"別ページの選択肢でない（{reason}）"
    mv = it.get("multipleVariations")
    if not isinstance(mv, dict) or not mv:
        return None, f"multipleVariations の形式が不正（{type(mv).__name__}）"
    if mv.get("isDisplayMultipleVariations") is not True:
        return None, "isDisplayMultipleVariations が true でない"
    skus = it.get("individualItemList")
    if not isinstance(skus, list) or skus:
        return None, "このページの SKU 一覧が空でない・不明（複数SKUと区別できない）"
    refs, other_stores, nodes = set(), set(), 0
    stack = [(mv, 0, None)]
    while stack:
        node, depth, key = stack.pop()
        nodes += 1
        if nodes > YS_LINKV_MAX_NODES or depth > YS_LINKV_MAX_DEPTH:
            return None, "multipleVariations が大きすぎる・深すぎる"
        if key == "srid":
            s = node.strip() if isinstance(node, str) else ""
            if not YS_LINKV_CODE_RE.fullmatch(s):
                return None, f"srid の形式が不正（{type(node).__name__}）"
            refs.add(s)
        elif isinstance(node, dict):
            stack.extend((v, depth + 1, k) for k, v in node.items())
        elif isinstance(node, list):
            stack.extend((v, depth + 1, None) for v in node)
        elif isinstance(node, str):
            s = node.strip()
            m = YS_LINKV_URL_RE.fullmatch(s) or YS_LINKV_PATH_RE.fullmatch(s)
            if not m:
                continue
            if not YS_LINKV_CODE_RE.fullmatch(m.group(2)):
                return None, "商品ページの参照の形式が不正"
            if m.group(1) == seller_id:
                refs.add(m.group(2))
            else:
                other_stores.add(m.group(1))
    if other_stores:
        return None, f"他のストアの商品ページへの参照がある（{len(other_stores)}店）"
    if code not in refs:
        return None, f"自分の商品ページが選択肢に無い（参照 {len(refs)}件）"
    if len(refs) < 2:
        return None, "自分以外の商品ページが無い"
    return f"別ページの選択肢 {len(refs)}商品（自分を含む・同じストア {seller_id}）", ""


def _ys_hold(url: str, cause: str) -> tuple[Status, Optional[int]]:
    print(f"[YS] {url} {cause} → 判定不可（出品維持）", flush=True)
    ops_stats.note_cause(f"YS {cause[:80]}")
    return "判定不可", None


def _ys_reload_signature(it):
    """単一の選択可能なSKUと商品本体が同じ価格・納期で仕入れ可能な場合のみ比較用の値を返す。"""
    variants = it.get("individualItemList")
    if not isinstance(variants, list) or len(variants) != 1 or not isinstance(variants[0], dict):
        return None
    sku = variants[0]
    sid = sku.get("skuId")
    if not isinstance(sid, str) or not sid.strip() or type(sku.get("needsReload")) is not bool:
        return None
    stock, delivery = sku.get("stock"), sku.get("delivery")
    base, ship = it.get("stock"), it.get("delivery")
    if not all(isinstance(x, dict) for x in (stock, delivery, base, ship)):
        return None
    price = it.get("applicablePrice")
    if (it.get("isOnSale") is not True or it.get("isNormalPurchaseDisable") is not False
            or it.get("isAfterSalePeriod") or it.get("isBeforeSalePeriod") or it.get("multipleVariations")
            or base.get("isAvailable") is not True or base.get("isReserveOverdraft")
            or (base.get("quantity") is not None and base["quantity"] != stock.get("quantity"))
            or stock.get("isAvailable") is not True or stock.get("isReserveOverdraft") is not False
            or type(stock.get("quantity")) is not int or stock["quantity"] <= 0
            or sku.get("isPreOrder") is not False or type(price) is not int or price <= 0
            or "price" not in sku or sku["price"] not in (None, price)
            or any(d.get("shippingType") != "InStock" or d.get("isBackOrder") is not False for d in (delivery, ship))
            or not delivery.get("messageText") or delivery["messageText"] != ship.get("messageText")
            or _ys_delivery_schema_error(it) or ys.preorder_release_date(it) is not None):
        return None
    # SKU価格がnullの時は、唯一の選択肢に追加料金がないことも確認する。
    opts = it.get("individualItemOptionList")
    if not isinstance(opts, list) or len(opts) != 1 or not isinstance(opts[0], dict):
        return None
    choices = opts[0].get("choiceList")
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        return None
    choice = choices[0]
    name, value = opts[0].get("name"), choice.get("name")
    if (not name or not value or choice.get("isSelectable") is not True or choice.get("charge", -1) not in (None, 0)
            or sku.get("optionList") != [{"name": name, "choiceName": value}]
            or it.get("skuIdList") != [{sid: [{"choiceName": value}]}]):
        return None
    days, _ = ys.detail_days(it)
    if days is None or not 0 <= days <= ys.MAX_DAYS:
        return None
    return sid, name, value, price, days, delivery["messageText"]


def _ys_confirm_single_sku(url, it):
    try:
        sig = _ys_reload_signature(it)
        if not sig or it["individualItemList"][0]["needsReload"] is not True:
            return False
        kind, pp, _ = _ys_classify(url)  # 同じ店舗・同じ商品。既存のアクセス間隔・489停止を守る
        seller = pp.get("seller") or {}
        return (kind == YS_OK and seller.get("isOpen") is True and not seller.get("isSuspend")
                and not seller.get("isClose") and _ys_reload_signature(pp["item"]) == sig)
    except (TypeError, ValueError, KeyError, AttributeError):
        return False


def check_ys_item_status(url: str, *, detail=None) -> tuple[Status, Optional[int]]:
    """
    (status, price_jpy)。
    商品全体の stock.isAvailable が false なら売り切れ。在庫数量は使わない。
    販売中は 在庫品（delivery.shippingType=InStock・isBackOrder=false）・在庫あり・価格あり の時だけ。
    削除は、404（notfound）が2回続き、同じストアの既知の別商品が正常な時だけ（別商品が DB に無い時だけ
    ストアトップが正規の営業ページでも可。上のコメント）。
    明示的な取り寄せ（shippingType=BackOrder かつ isBackOrder=true）は 納期超過（2026-12-16）。
    明示的な受注生産（shippingType=MadeToOrder かつ isBackOrder=true）も 納期超過（2026-12-18）。
    明示的な入荷待ち（shippingType=Waiting かつ isBackOrder=true）も 納期超過（2026-12-20）。
    明示的な予約商品（ys.preorder_release_date: 配送方法が予約商品だけ・未来の発売予定日）も 納期超過（2026-12-17）。
    対照商品も notfound の場合、同じストアのトップが休店案内に転送される時だけストア休止。
    それ以外（不明なリダイレクト・その他の HTTP・通信エラー・解析できない・予約・
    購入不可の理由が分からない・対照が無い/正常でない）は 判定不可（出品維持・次回再確認）。
    delivery.inventoryMessage（在庫ありでも「入荷待ち」が入る）は見ない。
    """
    try:
        seller_id, code = _ys_url_parts(url)
    except ValueError as e:
        return _ys_hold(url, str(e))
    kind, pp, why = _ys_classify(url)
    if kind == YS_NOTFOUND:
        kind2, _, why2 = _ys_classify(url)
        if kind2 != YS_NOTFOUND:
            return _ys_hold(url, f"404 の後の再取得が {kind2}（{why2}）")
        try:
            control = _ys_control_url(seller_id, code)
        except Exception as e:
            return _ys_hold(url, f"404×2 だが対照商品を DB から取れない {type(e).__name__}")
        if not control:
            # 2026-12-16: 対照商品が DB に無い時だけ、ストアトップが正規の営業ページなら削除にする
            top_ok, top_why = _ys_store_top_ok(seller_id)
            if not top_ok:
                return _ys_hold(url, f"404×2 だが同じストアの対照商品が無く、{top_why}")
            print(f"[YS_NOTFOUND] {url} 404(notfound)×2・対照商品なし・{top_why} → 削除", flush=True)
            return "削除", None
        ckind, cpp, cwhy = _ys_classify(control)
        if ckind == YS_NOTFOUND:
            # ニッセンの一時休店時は全商品が404で、トップだけが休店案内へ転送された。
            # トップが営業中でも、対照商品が正常でなければ削除の根拠にはしない。
            top = f"https://{YS_STORE_HOST}/{seller_id}/"
            try:
                resp = _ys_get(top)
            except requests.RequestException as exc:
                return _ys_hold(url, f"404×2・対照も404、ストアトップ取得失敗 {type(exc).__name__}")
            if _ys_suspend_redirect(resp, top, seller_id):
                print(f"[YS_SUSPEND] {url} 対照も404・ストアトップから休店案内に転送", flush=True)
                return YS_SUSPEND_STATUS, None
            return _ys_hold(url, f"404×2・対照も404、ストアトップで休店未確認 HTTP {resp.status_code}")
        cseller = cpp.get("seller") or {}
        if ckind != YS_OK or not cseller.get("isOpen") or cseller.get("isSuspend") or cseller.get("isClose"):
            return _ys_hold(url, f"404×2 だが対照 {control} が正常でない（{ckind} {cwhy}）")
        print(f"[YS_NOTFOUND] {url} 404(notfound)×2・対照 {control} は正常 → 削除", flush=True)
        return "削除", None
    if kind == YS_SUSPENDED:
        print(f"[YS_SUSPEND] {url} 同じストアの休止ページへの転送（{why}）→ ストア休止", flush=True)
        return YS_SUSPEND_STATUS, None
    if kind != YS_OK:
        return _ys_hold(url, why)
    it = pp.get("item") or {}
    seller = pp.get("seller") or {}
    stock = it.get("stock")
    stock = stock if isinstance(stock, dict) else {}
    available = stock.get("isAvailable")
    delivery = it.get("delivery")
    delivery = delivery if isinstance(delivery, dict) else {}   # 2026-12-17: 壊れた配送データで例外にしない（判定不可）
    qty = stock.get("quantity")
    price = it.get("applicablePrice")
    print(f"[YS_STOCK] {url} isOnSale={it.get('isOnSale')} isAvailable={available} "
          f"quantity={qty} shippingType={delivery.get('shippingType')} isBackOrder={delivery.get('isBackOrder')} "
          f"isNormalPurchaseDisable={it.get('isNormalPurchaseDisable')} store_open={seller.get('isOpen')} "
          f"applicablePrice={price}", flush=True)
    if not it or pp.get("error"):
        ops_stats.note_cause("YS 商品情報なし")
        return "判定不可", None
    if not seller.get("isOpen") or seller.get("isSuspend") or seller.get("isClose"):
        # 2026-12-17: 同じ商品・同じストアのページで isSuspend=true（営業中でも閉店でもない）だけをストア休止とする。
        # 休業・閉店・値が不明は従来どおり判定不可（原因名を分けて、判定不可のメールで知らせる）。
        if seller.get("isSuspend") is True and seller.get("isOpen") is not True and seller.get("isClose") is not True:
            print(f"[YS_SUSPEND] {url} 商品ページのストアが休止（isSuspend=true）→ ストア休止", flush=True)
            return YS_SUSPEND_STATUS, None
        ops_stats.note_cause(f"YS ストア営業中でない isOpen={seller.get('isOpen')} isSuspend={seller.get('isSuspend')} "
                             f"isClose={seller.get('isClose')}")
        return "判定不可", None
    # 開始前でも在庫数やセール価格は掲載される。開始日時を過ぎた古い表示では終了しない。
    if it.get("isBeforeSalePeriod") is True:
        start, end = it.get("salePeriodStart"), it.get("salePeriodEnd")
        if (it.get("isOnSale") is False and it.get("isAfterSalePeriod") is False
                and type(start) is int and time.time() < start < 10**11
                and (end is None or (type(end) is int and start < end < 10**11))):
            print(f"[YS_PERIOD] {url} 販売期間開始前 start={start}", flush=True)
            return YS_BEFORE_STATUS, None
        return _ys_hold(url, "販売期間情報の矛盾")
    if it.get("isAfterSalePeriod") is True:
        end = it.get("salePeriodEnd")
        if (it.get("isOnSale") is False and it.get("isBeforeSalePeriod") is False
                and type(end) is int and 0 < end <= time.time()):
            print(f"[YS_PERIOD] {url} 販売期間終了 end={end}", flush=True)
            return YS_PERIOD_STATUS, None
        return _ys_hold(url, "販売期間情報の矛盾")
    if available is False:
        return "売り切れ", None
    # 2026-12-17: 明示的な予約商品（配送方法が「予約商品」だけ・未来の発売予定日。InStock 表示でも）は仕入対象外。
    # 取り寄せと同じく「納期超過」とし、process_status_and_sync の後回しの再取得でも同じ時だけ出品終了する。
    release = ys.preorder_release_date(it)
    if it.get("isOnSale") is True and release is not None:
        print(f"[YS PREORDER] {url} 予約商品（配送方法=予約商品・発売予定日 {release}）→ 納期超過（仕入対象外）",
              flush=True)
        return "納期超過", None
    if (it.get("isOnSale") is True and available is True
            and not it.get("isNormalPurchaseDisable")
            and delivery.get("shippingType") == "InStock" and delivery.get("isBackOrder") is False
            and isinstance(price, int) and price > 0):
        if detail is not None:
            # 2026-12-17: 配送データの型が壊れていれば到着日を判定しない（ys.detail_days の例外・誤判定を防ぐ）
            bad = _ys_delivery_schema_error(it)
            if bad:
                return _ys_hold(url, f"納期を確認できない（配送データの形式が不正: {bad}）")
            days, text = ys.detail_days(it)
            detail.update(days=days, text=text, lt=ys.handling_days(days))
            variants = it.get("individualItemList")
            if (isinstance(variants, list) and len(variants) == 1 and isinstance(variants[0], dict)
                    and variants[0].get("needsReload") and not it.get("multipleVariations")):
                if _ys_confirm_single_sku(url, it):
                    print(f"[YS_SKU] {url} 単一SKUの在庫・価格・納期を再取得で確認", flush=True)
                    return "販売中", price
                print(f"[YS_VARIANT] {url} 再確認できない {_ys_variant_detail(it)}", flush=True)
                return _ys_hold(url, "選択肢・SKUの再確認が必要")
            if days is None:
                # 2026-12-17: 納期の表示が空・なし・日数を特定できない文言なら 納期不明（後回しの再取得でも同じ時に
                # 終了）。到着日の形式の異常・項目の欠け・否定の語・確定した納期の書き方は終了しない（_ys_nolt_reason）。
                nolt_why = _ys_nolt_reason(it, text)
                if nolt_why is None:
                    print(f"[YS_NOLT] {url} 納期の表示が未定（{text}）→ 納期不明", flush=True)
                    return YS_NOLT_STATUS, None
                return _ys_hold(url, f"納期を確認できない（{nolt_why}）")
            vr = ys.variant_reason(it, check_sku_stock=False) if days <= ys.MAX_DAYS else ""
            if vr:
                # 2026-12-18: 具体的な理由をログに残す（集計の原因名は従来どおり）
                print(f"[YS_VARIANT] {url} 理由={vr} {_ys_variant_detail(it)}", flush=True)
                # 2026-12-18: 明確な複数バリエーションだけ 複数バリエーション（後回しの再取得でも同じ時に終了）。
                # 2026-12-19: 別ページ型のバリエーションは、同じストアの自分と別の商品ページへの参照を確かめられた時だけ
                # 別ページ選択肢（同じく後回しの再取得でも同じ時に終了。_ys_link_variants）。
                # それ以外（参照を確かめられない別ページの選択肢・SKU一覧不明・SKU不明・在庫/配送未確定・価格不一致・
                # skuId の欠け/重複）は従来どおり判定不可。
                multi = _ys_definite_multi(it, vr)
                if multi:
                    print(f"[YS_MULTI] {url} {multi} → {YS_MULTI_STATUS}", flush=True)
                    return YS_MULTI_STATUS, None
                linkv, linkv_why = _ys_link_variants(it, vr, seller_id, code)
                if linkv:
                    print(f"[YS_LINKV] {url} {linkv} → {YS_LINKV_STATUS}", flush=True)
                    return YS_LINKV_STATUS, None
                if vr == YS_LINKV_REASON:
                    print(f"[YS_LINKV] {url} 終了しない（{linkv_why}）", flush=True)
                return _ys_hold(url, "選択肢・SKUの再確認が必要")
        return "販売中", price
    # 2026-12-16: 明示的な取り寄せ（shippingType=BackOrder かつ isBackOrder=true・販売中の表示）は仕入対象外。
    # 長納期と同じ「納期超過」として、process_status_and_sync の後回しの再取得でも同じ時だけ出品終了する。
    # 数量0だけ・片方だけ・内容不明は従来どおり判定不可（出品維持）。
    # 2026-12-18: 明示的な受注生産（shippingType=MadeToOrder かつ isBackOrder=true・販売中の表示）も取り寄せと同じ。
    # 実例: BUZZ 820490076828 l-co_43-1597（12/17 isOnSale=True isAvailable=True shippingType=MadeToOrder
    # isBackOrder=True）は「YS 在庫品か確定できない」の判定不可が続いていた。
    st = delivery.get("shippingType")
    label = YS_UNSOURCEABLE_SHIPPING.get(st) if isinstance(st, str) else None   # 壊れた値（list 等）で例外にしない
    # 2026-12-20: 入荷待ちは在庫ありの表示（isAvailable=true）が確かな時だけ（不明・不正値は判定不可のまま）
    if (it.get("isOnSale") is True and label and delivery.get("isBackOrder") is True
            and (st != "Waiting" or available is True)):
        print(f"[YS BACKORDER] {url} {label}（shippingType={delivery.get('shippingType')}・isBackOrder=true）"
              f"→ 納期超過（仕入対象外）", flush=True)
        return "納期超過", None
    ops_stats.note_cause("YS 在庫品か確定できない")
    return "判定不可", None


# ===================== ユーティリティ =====================
def get_status(page, driver: Optional[webdriver.Chrome], url: str) -> tuple[Status, Optional[int]]:
    """
    page (Playwright) と driver (Selenium) 両方を受け取れるように拡張。
    driver は Lazy Initialization のため、メルカリshops未遭遇の間は None のことがある
    （通常メルカリの分岐では driver は参照されないため問題ない）。
    """
    host_path = re.sub(r"^https?://", "", url)

    # --- 0. ラクマの個別在庫はPlaywright。検索・出品処理は別経路 ---
    if "item.fril.jp" in host_path:
        try:
            if page is not None:
                return check_browser_stock(page, url)
            return check_rakuma_item_status(url)
        except RakumaItemUnavailableError:
            return "削除", None
        except RakumaHttpError as e:
            # 5xx・429 と障害中（rakuma_outage が全台／この台を止めている間はアクセスしない）は、
            # 出品を終了せず「判定不可」（出品維持・次回の在庫確認で再確認）。Yahoo!フリマと同じ扱い。
            # それ以外の HTTP エラー（400 など）は従来どおり例外のまま。
            if not e.transient:
                raise
            print(f"[RAKUMA FETCH ERROR] {url} {str(e)[:200]} → 判定不可（出品維持）", flush=True)
            ops_stats.note_cause(f"{type(e).__name__} {getattr(e, 'status_code', '') or ''}".strip())
            return "判定不可", None

    # --- 0'. Yahoo!フリマの場合：商品詳細APIをHTTP GETのみ ---
    #     削除済み（商品の404）だけを「削除」にする。取得エラー（5xx・商品以外の404・通信エラー）は
    #     出品を終了せず「判定不可」（出品維持・次回の在庫確認で再確認・判定不可メールに載る）。
    if host_path.startswith("paypayfleamarket.yahoo.co.jp/item/"):
        try:
            return yahoo.check_yahoo_item_status(host_path.rsplit("/", 1)[-1])
        except yahoo.YahooItemUnavailableError:
            return "削除", None
        except (yahoo.YahooHttpError, requests.RequestException, ValueError) as e:
            print(f"[YAHOO FETCH ERROR] {url} {type(e).__name__}: {str(e)[:200]} → 判定不可（出品維持）", flush=True)
            ops_stats.note_cause(f"{type(e).__name__} {getattr(e, 'status_code', '') or ''}".strip())
            return "判定不可", None

    # --- 0''. Yahoo!ショッピングの場合：公開の商品ページを HTTP GET のみ（2026-12-07 試験。Yahoo! API は使わない） ---
    #     構造化された在庫の値だけで判定する（delivery.inventoryMessage の文言は見ない）。
    #     取得エラー・読めない・どちらとも言えない状態は「判定不可」（出品維持）。売り切れ扱いにしない。
    if host_path.startswith(YS_STORE_HOST + "/"):
        return check_ys_item_status(url)

    # --- 1. メルカリ（通常）の場合：Playwrightのpageを使って高速APIキャプチャ ---
    if "mercari.com" in host_path and "/shops/product/" not in host_path:
        # 修正：pageオブジェクトを渡す
        return detect_status_from_mercari(page, url)
    
    # --- 2. メルカリShopsの場合：従来通り Selenium を使用する ---
    driver.get(url)
    if "/shops/product/" in host_path:
        status, price = detect_status_from_mercari_shops(driver)
        # ページだけでは判断できない時（購入ボタンが押せず売り切れ表示も無い等）だけ、商品詳細APIの在庫を見る。
        # API で在庫切れ（全種類が quantity=0 か soldOut=true）と分かった時だけ売り切れにする。
        # 在庫あり・API が取れない時は判定不可のまま（出品維持・次回再確認）。ページの判定が 販売中/売り切れ/削除 の
        # 時は API を見ない（2026-11-15 の購入ボタン誤判定のように、ページの判定を API で覆さない）。
        if status == "判定不可":
            product_id = host_path.rstrip("/").rsplit("/", 1)[-1]
            out_of_stock = shops_api_out_of_stock(fetch_shops_product_json(page, product_id), product_id)
            print(f"[SHOPS_API_STOCK] {product_id} 在庫切れ={out_of_stock}", flush=True)
            if out_of_stock is True:
                return "売り切れ", None
            ops_stats.note_cause(f"ページで判定不可・API在庫切れ={out_of_stock}")
        return status, price
    
    return "判定不可", None

# ===================== Price Sync I/O（vendor_item） =====================
def get_vendor_item_price(conn, vendor_name: str, sku: str) -> Optional[int]:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT price
              FROM [trx].[vendor_item]
             WHERE vendor_name = ? AND vendor_item_id = ?
        """, (vendor_name, sku))
        row = cur.fetchone()
        return int(row[0]) if row and row[0] is not None else None

def update_vendor_item_price_and_status(conn, vendor_name: str, sku: str,
                                        price_jpy: Optional[int], status: str) -> None:
    """price_jpy が None のときは status だけ更新"""
    if price_jpy is None:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE [trx].[vendor_item]
                   SET status = ?, last_checked_at = SYSDATETIME()
                 WHERE vendor_name = ? AND vendor_item_id = ?
            """, (status, vendor_name, sku))
        conn.commit()
        return

    with conn.cursor() as cur:
        cur.execute("""
            UPDATE [trx].[vendor_item]
               SET status = ?, price = ?, last_checked_at = SYSDATETIME()
             WHERE vendor_name = ? AND vendor_item_id = ?
        """, (status, price_jpy, vendor_name, sku))
    conn.commit()

def build_mercari_url(vendor_name: str, sku: str) -> str:
    if vendor_name == "メルカリshops":
        return f"https://jp.mercari.com/shops/product/{sku}"
    if vendor_name == "ラクマ":
        return f"https://item.fril.jp/{sku}"
    if vendor_name == yahoo.VENDOR_NAME:
        return yahoo.item_url(sku)
    if vendor_name == YS_VENDOR_NAME:
        seller_id, code = sku.split("_", 1)   # vendor_item_id = {ストアID}_{商品コード}
        return f"https://{YS_STORE_HOST}/{seller_id}/{code}.html"
    return f"https://jp.mercari.com/item/{sku}"

from apps.inventory import rakuma_lane as lane, source_methods as sm
from apps.adapters import web_transport
from contextlib import nullcontext

def count_total_remaining(conn, *, dedicated=False):
    """DB全体で、まだ処理が必要な件数が何件あるかを確認する

    pull_remaining_targets() と対象条件を一致させること（ロック条件を除く）。
    ここで数えるのに pull で取れない行があると、残件が減らず永久RETRYになる。
    """
    with conn.cursor() as cur:
        cur.execute(f"""
            SELECT COUNT(*)
            FROM trx.listings AS l
            INNER JOIN trx.vendor_item AS v
                ON v.vendor_name = l.vendor_name
               AND v.vendor_item_id = l.vendor_item_id
            JOIN {sm.sql(sm.STOCK)} methods ON methods.source_name=v.vendor_name AND methods.method_id<>0
            WHERE l.is_deleted = 0
              -- 2026-12-07 Yahoo!ショッピング（YS）を追加（本番開始。出品は川島×turuya783 だけ）
              AND v.vendor_name IN (N'メルカリ', N'メルカリshops', N'ラクマ', N'ＰａｙＰａｙフリマ', N'Yahoo!ショッピング')
              AND {lane.scope(dedicated)}
        """)
        return cur.fetchone()[0]

def pull_remaining_targets(conn, worker_name: str, batch_size: int = 5, *, dedicated=False):
    allow_ys = not dedicated and not _ys_remaining_paused()
    # presets_lookup は LEFT JOIN にする。INNER JOIN だと、ブランド無効化などで
    # presets_lookup から消えた preset の既存出品が取得できなくなる一方、
    # count_total_remaining() / daily_check の待機ではカウントされ続けるため、
    # 残件が減らず永久待機になる（2026-10-07 オリエント135件で発生）。
    # presetなしの行は has_preset=False とし、在庫チェックだけ行う（価格改定はしない）。
    sql = f"""
        ;WITH cte AS (
            SELECT TOP ({batch_size})
                methods.method_id, v.vendor_name,
                v.vendor_item_id,
                l.account,
                l.listing_id,
                v.preset,
                p.mode,
                -- 既存出品の「価格範囲外」判定の範囲は、出品しているアカウント自身の価格行の
                -- low/high_usd_target（新規出品の範囲と同じ。delete_flag は見ない。2026-11-24）。
                -- 価格行が無い出品（出品後に商品のカテゴリーが変わった等）だけ収集範囲で判定する。
                COALESCE(r.low_usd_target, p.low_usd_target) AS low_usd_target,
                COALESCE(r.high_usd_target, p.high_usd_target) AS high_usd_target,
                p.preset AS lookup_preset
            FROM trx.vendor_item AS v WITH (UPDLOCK, ROWLOCK, READPAST)
            INNER JOIN trx.listings AS l
                ON l.vendor_name    = v.vendor_name
               AND l.vendor_item_id = v.vendor_item_id
            JOIN {sm.sql(sm.STOCK)} methods ON methods.source_name=v.vendor_name AND methods.method_id<>0
            LEFT JOIN mst.presets_lookup AS p
                ON p.preset = v.preset
            LEFT JOIN mst.ebay_accounts AS a
                ON a.account = l.account
            LEFT JOIN mst.vendors AS vd
                ON vd.vendor_name = v.vendor_name
            LEFT JOIN mst.presets_price_ranges AS r
                ON r.preset_group = a.preset_group
               AND r.category_group = p.category_group
               AND r.vendor_code = vd.vendor_code
            WHERE
                l.is_deleted = 0
                -- count_total_remaining と同じ仕入先（2026-12-07 YS を追加。判定は check_ys_item_status）
                AND EXISTS (SELECT 1 FROM mst.execute_pcs WHERE execute_pc=HOST_NAME() AND is_active=1
                            AND (os_type='linux' OR l.account NOT IN (N'BUZZ②', N'貴文③')))
                AND v.vendor_name IN (N'メルカリ', N'メルカリshops', N'ラクマ', N'ＰａｙＰａｙフリマ', N'Yahoo!ショッピング')
                AND {lane.scope(dedicated)}
                -- VPSで商品ページがHTTP 489になる間も、全体の残数にはYSを含める。
                AND (v.vendor_name <> N'Yahoo!ショッピング' OR (? = 1 AND
                     (HOST_NAME() = N'MOUSE' OR v.remaining_check_by IS NULL)))
                AND (
                    (ISNULL(v.remaining_check_by, N'') NOT IN ({RETRY_MARKS_SQL}) AND (
                        v.remaining_check_lock IS NULL
                        OR v.remaining_check_lock < DATEADD(MINUTE, -5, SYSDATETIME())
                    ))
                    -- 判定不可で後回しにした商品は、最後の失敗から RETRY_WAIT_SEC 秒たってから
                    OR (v.remaining_check_by IN ({RETRY_MARKS_SQL})
                        AND v.remaining_check_lock < DATEADD(SECOND, -{RETRY_WAIT_SEC}, SYSDATETIME()))
                )
            -- 後回しにした商品は、まだ取得していない商品が無くなってから取る
            ORDER BY CASE WHEN v.remaining_check_by IN ({RETRY_MARKS_SQL}) THEN 1 ELSE 0 END,
                     CASE WHEN v.vendor_name = N'Yahoo!ショッピング' THEN 0 ELSE 1 END,
                     v.remaining_check_lock ASC
        )
        UPDATE v
        SET
            remaining_check_by = ?,
            remaining_check_lock = SYSDATETIME()
        OUTPUT
            inserted.vendor_name,
            inserted.vendor_item_id,
            cte.account,
            cte.listing_id,
            cte.preset,
            cte.mode,
            cte.low_usd_target,
            cte.high_usd_target,
            cte.lookup_preset,
            deleted.remaining_check_by, cte.method_id,
            CASE WHEN inserted.vendor_name=N'メルカリ' AND inserted.出品状況詳細=N'手動対応:M商品削除403'
                 THEN 1 ELSE 0 END
        FROM trx.vendor_item AS v
        INNER JOIN cte
            ON v.vendor_name     = cte.vendor_name
           AND v.vendor_item_id  = cte.vendor_item_id;
    """

    cur = conn.cursor()
    cur.execute(sql, (int(allow_ys), worker_name))
    rows = cur.fetchall()
    conn.commit()

    if not rows:
        return []

    result = []
    for row in rows:
        has_preset = row[8] is not None
        result.append({
            "method_id": row[10],
            "manual_hold": bool(row[11]),
            "vendor_name": row[0],
            "vendor_item_id": row[1],
            "account": row[2],
            "listing_id": row[3],
            "preset": row[4],
            "mode": row[5],
            "low_usd_target": float(row[6]) if has_preset else None,
            "high_usd_target": float(row[7]) if has_preset else None,
            "has_preset": has_preset,
            # True = 判定不可で後回しにした商品の再取得（2回目）。2回目も判定不可なら status='判定不可' にする
            "retry_pass": row[9] in RETRY_MARKS,
            "retry_reason": row[9],
        })

    return result


def _ys_return_to_mouse(conn, sku, worker_name):
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE trx.vendor_item SET remaining_check_lock=NULL, remaining_check_by=N'ys_mouse'
            OUTPUT inserted.vendor_item_id
            WHERE vendor_name=? AND vendor_item_id=? AND remaining_check_by=?
              AND remaining_check_at IS NULL
        """, YS_VENDOR_NAME, sku, worker_name)
        handed_off = cur.fetchone() is not None
    conn.commit()
    if handed_off:
        print(f"[YS REMAINING] mouseへ引き継ぎ sku={sku} host={worker_name}", flush=True)


def run_remaining_worker(worker_name: str, *, dedicated=False):
    print(f"ver BATCH_MODE start (Worker: {worker_name})")

    # --- バッチ設定 ---
    MAX_PER_RUN = 100  # 100件処理したら一度終了してShellに再起動させる
    processed_count = 0

    pull_conn = None
    work_conn = None
    driver = None

    try:
        # Playwright (通常用) を準備。
        # Selenium (Shops用) は driver=None のまま開始し、
        # メルカリshops商品が来た時だけ遅延生成する（Lazy Initialization）。
        pull_conn = get_sql_server_connection()
        work_conn = get_sql_server_connection()
        if dedicated != lane.on_duty(pull_conn):
            return

        # playwright_driver_monitor(): driver(node) が死んだら自己終了させる（apps/common/process_watchdog.py）
        with sync_playwright() as p, playwright_driver_monitor():

            # browserとcontextを１回だけ起動=使いまわし
            # この２つは起動が重いので、使いまわしすべき
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
            )

            # ここでpageを起動＝使いまわしている
            # page自体は軽いが、使いまわしていると、重くなる 
            # だから、コメントout　　26/3/23
            # page = context.new_page()

            # 画像やCSSを遮断（バッチ内全ページに適用）
            # page.route("**/*", lambda route: 
            #    route.abort() if route.request.resource_type in ["image", "media", "font", "stylesheet"] 
            #    else route.continue_()
            #)

            while processed_count < MAX_PER_RUN:
                # この繰り返しが CHECK_ITEM_WATCHDOG_TIMEOUT_SEC 以内に終わらなければ自己終了する
                # （Playwright/Selenium の同期呼び出しが例外も出さず戻らなくなった場合の備え）。
                # 意図した待機（下の Wait 10s）の前と、1件の処理が終わった所で解除する。
                item_watchdog = start_watchdog(
                    CHECK_ITEM_WATCHDOG_TIMEOUT_SEC,
                    f"check_remaining: {processed_count + 1}件目の処理が{CHECK_ITEM_WATCHDOG_TIMEOUT_SEC}秒以内に終わりませんでした",
                )

                if processed_count > 0 and processed_count % 10 == 0:
                    try:
                        browser.close()
                    except:
                        pass
                    browser = p.chromium.launch(headless=True)
                    context = browser.new_context(
                        user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
                    )
                    page = context.new_page()
                    apply_default_route_filter(page)

                if dedicated:
                    from apps.adapters import rakuma_outage as outage
                    try:
                        outage.check_stock_pause("rakuma-stock")
                    except outage.RakumaPausedError as exc:
                        if not lane.on_duty(pull_conn):
                            return
                        print(f"[RAKUMA WAIT] {exc}", flush=True)
                        item_watchdog.cancel()
                        time.sleep(60)
                        continue
                rows = pull_remaining_targets(pull_conn, worker_name, batch_size=1, dedicated=dedicated)

                if not rows:
                    if dedicated:
                        if not lane.on_duty(pull_conn):
                            return
                        # 手動停止中は進捗と次回開始時刻を固定する。
                        if not pull_conn.cursor().execute(
                                "SELECT 1 FROM mst.control WHERE param_key=N'run.fetch.R.check_remaining' AND param_value=0"
                        ).fetchone():
                            lane.next_round(pull_conn)
                        else:
                            pull_conn.commit()
                        item_watchdog.cancel()
                        time.sleep(10)
                        continue
                    total_left = count_total_remaining(pull_conn)
                    if total_left > 0:
                        item_watchdog.cancel()
                        print(f"[RETRY] DB says {total_left} items left. Wait 10s...")
                        time.sleep(10)
                        continue
                    else:
                        print("[INFO] DB is empty. All tasks finished normally.")
                        sys.exit(0)

                for row in rows:
                    print(f"\n[INFO] batch processing {processed_count + 1}/{MAX_PER_RUN} ...")
                    # ★ここで毎回 new_page 26/3/26
                    page = browser.new_page() if row["vendor_name"] == "ラクマ" else context.new_page()
                    # items/get は通し、画像・動画・フォント・CSSは遮断（軽量化）。
                    # detect_status_from_mercari のリトライ時にも同じフィルタが再適用される。
                    apply_default_route_filter(page)

                    # ===== Selenium driver の遅延生成（メルカリshopsの時だけ） =====
                    if driver is None and row["vendor_name"] == "メルカリshops" and row["method_id"] == sm.SELENIUM_PW:
                        driver = build_driver()
                        print("[Selenium] build_driver() created for Mercari Shops")

                    try:
                        vendor, method = row["vendor_name"], row["method_id"]
                        use_browser = method == sm.PLAYWRIGHT and vendor in (yahoo.VENDOR_NAME, YS_VENDOR_NAME)
                        with sm.attempt(vendor, sm.STOCK, method), web_transport.browser_transport(page) if use_browser else nullcontext():
                            sm.note()
                            process_status_and_sync(work_conn, page, driver, row, worker_name)
                    except pyodbc.Error as e:
                        # この商品の DB への書き込みで接続が使えなくなった場合は、接続を作り直して次の商品へ進む（2026-11-26）。
                        # 11/25 23:53 は出品終了直後の UPDATE の「Connection is busy」で、プロセスごと終了していた。
                        # この商品は remaining_check_at が入らないため、ロックの期限後に status が空欄なら再確認される
                        # （終了系の status が入っていれば、eBay の実態は inventory_monitor が通知前に確かめる）。
                        # 作り直しにも失敗した場合は従来どおり例外で終了し、check_remaining_ebay.sh が再起動する。
                        print(f"[WORK_CONN_RESET] sku={row['vendor_item_id']} vendor={row['vendor_name']} "
                              f"{type(e).__name__}: {e} → DB 接続を作り直して次の商品へ", flush=True)
                        try:
                            work_conn.close()
                        except Exception:
                            pass
                        work_conn = get_sql_server_connection()
                    item_watchdog.cancel()
                    processed_count += 1
                    if processed_count >= MAX_PER_RUN:
                        break 
                    time.sleep(random.uniform(1.0, 2.0))

            # MAX_PER_RUN に達したら exit 1 で終了
            print(f"[INFO] Reached {MAX_PER_RUN} items. Restarting for memory refresh...")
            # 終了処理（browser.close() 等）も戻らない場合に備え、解除せずに exit へ進む
            start_watchdog(CHECK_ITEM_WATCHDOG_TIMEOUT_SEC, "check_remaining: 終了処理が戻りませんでした")
            browser.close()
            # 一時ファイルの削除は check_remaining_ebay.sh が、この実行専用の TMPDIR だけを対象に行う
            # （以前の find /tmp -mindepth 1 -delete は他プロセスの一時領域や tmux ソケットまで消していた）。
            sys.exit(1) # Shellスクリプトがこれを検知して、この実行のプロセスだけを掃除して再起動する

    finally:
        if driver is None:
            print("[Selenium] build_driver() was not required in this batch")
        safe_quit(driver)
        if pull_conn: pull_conn.close()
        if work_conn: work_conn.close()
        # quit()/close() で終わらなかった、この実行が起動したプロセス（chromedriver・Chrome・Playwright）
        # だけを片付ける。mouse の check_remaining_ebay.bat は以前、ここで
        # taskkill /F /IM chromedriver.exe /T を実行しており、同じPCの出品(publish_ebay)・購入処理の
        # chromedriver まで終了させていた（2026-11-02〜15 の mouse の出品の Renderer異常 7回の原因）。
        # 監視による自己終了（os._exit）の経路は、kill_own_descendants_and_exit が同じ範囲を kill する。
        leftovers = kill_own_descendants()
        if leftovers:
            print(f"[CLEANUP] この実行が起動した残りのプロセス{len(leftovers)}件を終了しました: "
                  f"{sorted({_proc_name(p) for p in leftovers})}", flush=True)


def _proc_name(p) -> str:
    try:
        return p.name()
    except Exception:
        return f"pid={p.pid}"

def sync_ys_lt(conn, row, lt):
    """現在もDBとeBayの両方で同一出品かを確認し、成功時だけLTを記録。"""
    from apps.adapters.ebay_api import sync_ys_offer_policy
    account, sku, lid = row["account"], row["vendor_item_id"], row["listing_id"]
    with conn.cursor() as cur:
        cur.execute("""
            SELECT a.fulfillment_policy_id, a.ys_lt10_policy_id, l.ys_handling_days
            FROM trx.listings l JOIN mst.ebay_accounts a ON a.account=l.account
            WHERE l.listing_id=? AND l.account=? AND l.vendor_item_id=?
              AND l.vendor_name=? AND l.is_deleted=0
        """, lid, account, sku, YS_VENDOR_NAME)
        active = cur.fetchone()
    conn.commit()
    if not active or active[2] == lt:
        return
    policies = {"fulfillment_policy_id": active[0], "ys_lt10_policy_id": active[1]}
    target = ys.policy_id(policies, lt)
    changed = sync_ys_offer_policy(account, sku, lid, {str(active[0]), str(active[1])}, target)
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE trx.listings SET ys_handling_days=?
            WHERE listing_id=? AND account=? AND vendor_item_id=? AND vendor_name=? AND is_deleted=0
        """, lt, lid, account, sku, YS_VENDOR_NAME)
    conn.commit()
    print(f"[YS LT] account={account} sku={sku} listing={lid} LT={lt} changed={changed}", flush=True)


def process_status_and_sync(
    conn,
    page,   # Playwright用に追加
    driver, # Selenium用
    row: dict,
    worker_name: str,
):
    vendor_name = row["vendor_name"]
    sku = row["vendor_item_id"]
    url = build_mercari_url(vendor_name, sku)

    try:
        # =====================
        # 1. Mercari 状態取得
        # =====================
        # 実績の集計（ops_stats）: 判定結果ごとに数える。判定不可の原因・retry は判定の途中で note される
        ops_stats.take_pending()
        try:
            ys_detail = {}
            if row.get("manual_hold"):
                status, price_jpy = "判定不可", None
                ops_stats.note_cause("M商品削除403 手動対応中")
            elif vendor_name == YS_VENDOR_NAME:
                try:
                    status, price_jpy = check_ys_item_status(url, detail=ys_detail)
                except YsRemainingPaused:
                    _ys_return_to_mouse(conn, sku, worker_name)
                    return
                if status == "販売中":
                    days = ys_detail["days"]
                    if days > ys.MAX_DAYS:
                        # 一覧の概算だけでは終了しない。再取得でも長納期のときだけ終了。
                        status, price_jpy = "納期超過", None
                        print(f"[YS LT] sku={sku} 到着見込={days}日 {ys_detail['text']}", flush=True)
                    else:
                        try:
                            sync_ys_lt(conn, row, ys_detail["lt"])
                        except Exception as exc:
                            conn.rollback()
                            status, price_jpy = _ys_hold(url, f"LT更新保留 {type(exc).__name__}: {str(exc)[:90]}")
            else:
                if vendor_name == "メルカリshops" and row.get("method_id") == sm.PLAYWRIGHT:
                    from apps.adapters.mercari_item_status import shops_browser_status
                    (status, price_jpy), _ = shops_browser_status(page, sku)
                else:
                    status, price_jpy = get_status(page, driver, url)
        except PermissionError as exc:
            status, price_jpy = "判定不可", None
            ops_stats.note_cause(str(exc))
        except Exception as e:
            _, retries = ops_stats.take_pending()
            ops_stats.count("在庫チェック", vendor_name, "例外", cause=type(e).__name__, account=row.get("account"),
                            attempts=1 + retries, retried=int(retries > 0))
            raise
        print(f"[STATUS] {url} -> {status} (price_jpy={price_jpy})")
        cause, retries = ops_stats.take_pending()
        retry_pass = bool(row.get("retry_pass")) or (vendor_name == "メルカリ" and
                                                   (cause or "").startswith("M商品削除403"))
        # Yahoo!ショッピングの 404 による削除は、初回では終了しない（2026-12-07）。判定不可として後回しにし、
        # 後回しの再取得（RETRY_WAIT_SEC 秒以上あと）でもう一度 404×2・対照正常なら削除にする。
        retry_mark = RETRY_WAIT_MARK
        if vendor_name == "ラクマ" and status == "削除" and row.get("retry_reason") != RAKUMA_WAIT_404:
            retry_mark = RAKUMA_WAIT_404
            retry_pass = False
            status, cause = "判定不可", "ラクマ 商品なし404 初回（再取得で確認）"
        if status == "納期超過" and row.get("retry_reason") != YS_WAIT_LT:
            retry_mark = YS_WAIT_LT
            status, cause = "判定不可", "YS 納期超過の再確認"
        if status == "削除" and vendor_name == YS_VENDOR_NAME and row.get("retry_reason") != YS_WAIT_404:
            retry_mark = YS_WAIT_404
            print(f"[YS_NOTFOUND] 初回のため保留（後回しの再取得で確定） sku={sku}", flush=True)
            status, cause = "判定不可", "YS 404 初回（再取得で確認）"
        # 2026-12-17: YS の納期不明（正常に取得した同じ商品で、納期の表示が明示的に未定）・同じストアの休止も、初回は
        # 終了せず後回しにし、後回しの再取得（同じサイクルの RETRY_WAIT_SEC 秒以上あと）でも同じ原因の時だけ下の 5. の
        # 既存の終了処理へ渡す（2サイクルは待たない）。再取得で回復・別の原因なら終了しない（判定不可・次回再確認）。
        if vendor_name == YS_VENDOR_NAME and status in YS_CONFIRM_STATUSES:
            mark = YS_CONFIRM_STATUSES[status]
            if row.get("retry_reason") != mark:
                retry_mark = mark
                how = "後回しの前と原因が違う・次回再確認" if retry_pass else "再取得で確認"
                print(f"[YS_CONFIRM] {status} {'→ 原因が変わったため終了しない' if retry_pass else '初回のため保留'}"
                      f"（前回の印={row.get('retry_reason')}） sku={sku}", flush=True)
                status, cause = "判定不可", f"YS {status}（{how}）{(' ' + cause) if cause else ''}"[:200]
            else:
                print(f"[YS_CONFIRM] {status} 後回しの再取得でも同じ → 終了処理へ sku={sku}", flush=True)
        if status == "判定不可":
            cause = cause or "原因不明"

        # =====================
        # ★ 1回目の判定不可: 後回しにして後続の商品を先に処理する（2026-11-27）
        # =====================
        # status・価格・remaining_check_at は書かない（出品終了・価格改定もしない）。未処理の商品が無くなってから
        # RETRY_WAIT_SEC 秒以上たって、もう一度取得する（pull_remaining_targets）。
        if status == "判定不可" and not retry_pass:
            ops_stats.count(RETRY_WAIT_KIND, vendor_name, "再取得待ち", cause=cause, account=row.get("account"),
                            attempts=1 + retries, retried=int(retries > 0))
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE trx.vendor_item
                       SET remaining_check_by = ?, remaining_check_lock = SYSDATETIME()
                     WHERE vendor_name = ? AND vendor_item_id = ?
                """, (retry_mark, vendor_name, sku))
            conn.commit()
            print(f"[RETRY_WAIT] 判定不可（{cause}）→ 後回しにして {RETRY_WAIT_SEC}秒以上あとに再取得 sku={sku}", flush=True)
            return

        if retry_pass:
            print(f"[RETRY_RESULT] 後回しの再取得 sku={sku} -> {status}", flush=True)
        ops_stats.count("在庫チェック", vendor_name, status, cause=cause if status == "判定不可" else None,
                        account=row.get("account"), attempts=1 + retries + int(retry_pass),
                        retried=int(retries > 0 or retry_pass))
        if status == "判定不可":
            # 前回の判定不可の後に、検索・在庫チェックで状態を確かめられていれば、その明細は解決にしてから記録する
            # （連続回数を数え直す）。vendor_item を書く前に見ること（下の 4. で last_checked_at が新しくなる）。
            ops_stats.resolve_undetermined_if_rechecked(vendor_name, sku)

        # =====================
        # ★ 判定不可（後回しの再取得でも判定不可）: 出品は維持し、status='判定不可' と remaining_check_at を記録してこの回は完了とする
        # =====================
        # 以前は remaining_check_at を入れずに return していたため、ロック期限切れのたびに
        # 同じ回の中で再取得され、判定不可が続く商品があると remaining 対象が0件にならず
        # daily_check の待機（wait_until_remaining_exhausted）が終わらなかった。
        # status='判定不可' は eBay削除の対象（5.）にも価格改定（3.）にも該当しない（4. で status のみ更新）。
        # 次回の在庫管理で fetch_active_ebay が出品中の status を NULL に戻し、
        # reset_remaining_flags が remaining_check_at をクリアするため、必ず再確認される。
        # 異常明細（判定不可）は 4. の後に記録する。同じ商品が次のサイクルでも判定不可なら、
        # daily_check が remaining 終了時にメールする（1サイクルだけの判定不可はメールしない）。
        if status == "判定不可":
            print(f"[INFO] 判定不可（出品維持・次回再確認） sku={sku}")

        # =====================
        # 2. vendor_item 現在価格取得
        # =====================
        old_price = get_vendor_item_price(conn, vendor_name, sku)

        # =====================
        # 3'. presetなし（presets_lookup に無い既存出品）& 販売中
        # =====================
        # mode / low・high_usd_target が無いため価格計算・価格帯判定・eBay価格改定は行わない。
        # vendor_item.price も更新しない（preset復旧後の初回チェックで価格差を検出し、
        # 通常どおり価格改定・価格帯判定が行われるようにするため）。status だけ更新する。
        # 終了系ステータスの場合は下の 5. で従来どおり eBay 削除される。
        if not row["has_preset"] and status == "販売中":
            print(
                f"[NO_PRESET] sku={sku} preset={row['preset']} account={row['account']} "
                f"price_jpy={price_jpy} old_price={old_price} → 価格改定なし・出品維持",
                flush=True,
            )
            update_vendor_item_price_and_status(
                conn,
                vendor_name,
                sku,
                None,
                status,
            )

        # =====================
        # 3. 販売中 & 価格取得成功
        # =====================
        elif status == "販売中" and price_jpy is not None:

            # ---- 価格変更あり ----
            if old_price is None or old_price != price_jpy:
                price_options = {}
                if row["mode"] == "DDP_BAG":
                    from apps.common.small_shoulder import stored_shipping
                    price_options["bag_shipping_jpy"] = stored_shipping(conn, vendor_name, sku)
                new_price_usd = compute_start_price_usd(
                    price_jpy,
                    row["mode"],
                    row["low_usd_target"],
                    row["high_usd_target"],
                    **price_options,
                )

                # =====================
                # 3-A. レンジ外 → eBay削除
                # =====================
                if new_price_usd is None:
                    print(
                        f"[PRICE] {sku}: {old_price} -> {price_jpy} JPY / レンジ外 → eBay終了",
                        flush=True,
                    )

                    print(">>> DELETE START レンジ外", sku)

                    handle_listing_delete(
                        conn,
                        sku,
                        vendor_name,
                        "価格範囲外",
                    )
                    print(">>> DELETE END", sku)

                # =====================
                # 3-B. レンジ内 → eBay価格改定
                # =====================
                else:
                    try:
                        handle_listing_price_update(
                            conn,
                            sku,
                            vendor_name,
                            new_price_usd,
                        )
                    except RuntimeError as e:
                        # eBay価格更新失敗。vendor_item.price を旧価格のまま残し、次回のチェックで再試行する
                        # （以前は例外でワーカーごと終了していた）。
                        print(f"[PRICE_RETRY_PENDING] sku={sku} {old_price} -> {price_jpy} JPY: {e}", flush=True)
                        price_jpy = None


            # ---- vendor_item 更新（価格あり。価格更新失敗時は status のみ）----
            update_vendor_item_price_and_status(
                conn,
                vendor_name,
                sku,
                price_jpy,
                status,
            )

        # =====================
        # 4. 販売中でない
        # =====================
        else:
            update_vendor_item_price_and_status(
                conn,
                vendor_name,
                sku,
                None,
                status,
            )
            if status == "判定不可":
                # vendor_item（status・last_checked_at）を書いた後に記録する。明細の last_at が last_checked_at より
                # 後になるので、「last_checked_at が last_at より新しい = その後に状態を確かめた」で解決を判定できる。
                ops_stats.issue("判定不可", vendor_name, sku, cause, account=row.get("account"),
                                listing_id=row.get("listing_id"))


        # =====================
        # 5. 終了系ステータス → eBay削除
        # =====================
        if status in {"削除", "オークション", "売り切れ", "公開停止", "納期超過", *YS_CONFIRM_STATUSES}:
            print(f"[FINAL_DELETE] sku={sku} status={status}", flush=True)

            print(">>> DELETE START  終了系ステータス", sku)
            handle_listing_delete(
                conn,
                sku,
                vendor_name,
                status,
            )
            print(">>> DELETE END", sku)

        # =====================
        # ★ 6. remaining 確定 (関数の最後に配置)
        # =====================
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trx.vendor_item
                SET remaining_check_at = SYSDATETIME() -- ここで完了時刻を打つ
                WHERE vendor_name = ? AND vendor_item_id = ?
            """, (row["vendor_name"], row["vendor_item_id"]))

        conn.commit()

    finally:
        # ★ 成功・失敗・判定不可のいずれでも必ずページを閉じる（ページリーク防止）
        try:
            page.close()
            print(f"[PAGE_CLOSE] sku={sku} page.close() 完了")
        except Exception as e:
            print(f"[PAGE_CLOSE_ERROR] sku={sku} page.close() 失敗: {e}")

import socket

def get_processing_by():
    return os.environ.get("WORKER_NAME", socket.gethostname())

# ===================== 1件の書き込みなし試験（2026-12-07 YS） =====================
#   python -m apps.inventory.check_remaining_ebay --dry-run-one <SKU>
# 出品中（trx.listings is_deleted=0）の指定の1件だけを、既存の process_status_and_sync に通す。
# DB は SELECT だけ実行し、UPDATE 等の書き込みは実行せずに記録する。eBay の終了・価格改定
# （handle_listing_delete・handle_listing_price_update）も呼ばずに記録する。実績（ops_stats）も書かない。
# 対象の取得は pull_remaining_targets と同じ結合・価格範囲で、ロック（remaining_check_by）は取らない。
_DRY_WRITE_RE = re.compile(r"\b(UPDATE|INSERT|DELETE|MERGE|EXEC|EXECUTE|TRUNCATE|DROP|ALTER|CREATE)\b", re.I)


class _DryRunCursor:
    def __init__(self, real, log):
        self._real, self._log, self._blocked = real, log, False

    def execute(self, sql, *params):
        if _DRY_WRITE_RE.search(sql):
            self._blocked = True
            self._log.append(("DB書き込み(実行しない)", " ".join(sql.split())[:160], params))
            return self
        self._blocked = False
        self._real.execute(sql, *params)
        return self

    def fetchone(self):
        return None if self._blocked else self._real.fetchone()

    def fetchall(self):
        return [] if self._blocked else self._real.fetchall()

    def __getattr__(self, name):
        return getattr(self._real, name)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self._real.close()
        return False


class _DryRunConn:
    def __init__(self, real, log):
        self._real, self._log = real, log

    def cursor(self):
        return _DryRunCursor(self._real.cursor(), self._log)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        self._real.close()


class _NoPage:
    def close(self):
        pass


def dry_run_one(sku: str, retry_pass: bool = False, retry_reason: Optional[str] = None,
                log_out: Optional[list] = None) -> int:
    os.environ["OPS_STATS_DISABLED"] = "1"
    log: list = [] if log_out is None else log_out
    real = get_sql_server_connection()
    try:
        with real.cursor() as cur:
            cur.execute("""
                SELECT v.vendor_name, v.vendor_item_id, l.account, l.listing_id, v.preset, p.mode,
                       COALESCE(r.low_usd_target, p.low_usd_target), COALESCE(r.high_usd_target, p.high_usd_target),
                       p.preset, v.status, v.price, v.remaining_check_at
                  FROM trx.vendor_item AS v
                  JOIN trx.listings AS l ON l.vendor_name = v.vendor_name AND l.vendor_item_id = v.vendor_item_id
                  LEFT JOIN mst.presets_lookup AS p ON p.preset = v.preset
                  LEFT JOIN mst.ebay_accounts AS a ON a.account = l.account
                  LEFT JOIN mst.vendors AS vd ON vd.vendor_name = v.vendor_name
                  LEFT JOIN mst.presets_price_ranges AS r
                    ON r.preset_group = a.preset_group AND r.category_group = p.category_group
                   AND r.vendor_code = vd.vendor_code
                 WHERE l.is_deleted = 0 AND v.vendor_item_id = ?""", sku)
            rows = cur.fetchall()
        if len(rows) != 1:
            print(f"[DRY_RUN][STOP] 出品中の対象が1件でない: {len(rows)}件 sku={sku}")
            return 2
        r = rows[0]
        has_preset = r[8] is not None
        row = {
            "vendor_name": r[0], "vendor_item_id": r[1], "account": r[2], "listing_id": r[3], "preset": r[4],
            "mode": r[5],
            "low_usd_target": float(r[6]) if has_preset else None,
            "high_usd_target": float(r[7]) if has_preset else None,
            "has_preset": has_preset, "retry_pass": retry_pass or retry_reason is not None,
            "retry_reason": retry_reason if retry_reason is not None else (RETRY_WAIT_MARK if retry_pass else None),
        }
        print(f"[DRY_RUN] 対象 {row} / DB: status={r[9]!r} price={r[10]} remaining_check_at={r[11]}")

        g = globals()
        saved = {k: g[k] for k in ("handle_listing_delete", "handle_listing_price_update", "sync_ys_lt")}
        g["sync_ys_lt"] = lambda conn, item, lt: log.append(("eBay LT確認・変更(実行しない)", item["listing_id"], lt))
        g["handle_listing_delete"] = lambda conn, s, v, reason, *a, **k: log.append(("eBay終了(実行しない)", s, reason))
        g["handle_listing_price_update"] = lambda conn, s, v, usd, *a, **k: log.append(("eBay価格改定(実行しない)", s, usd))
        try:
            process_status_and_sync(_DryRunConn(real, log), _NoPage(), None, row, "dry-run-one")
        finally:
            g.update(saved)
        print("[DRY_RUN] ===== 既存処理が行おうとした書き込み（どれも実行していない） =====")
        for x in log:
            print(f"  {x}")
        if not log:
            print("  なし")
        return 0
    finally:
        real.close()


def _dry_run_targets(arg: str) -> list:
    """SKU のカンマ区切り、または store:<ストアID>（そのストアの出品中の YS 全件。SELECT のみ）。"""
    if not arg.startswith("store:"):
        return [s.strip() for s in arg.split(",") if s.strip()]
    seller = arg[len("store:"):].strip()
    conn = get_sql_server_connection()
    try:
        cur = conn.cursor()
        cur.execute("""SELECT vendor_item_id FROM trx.listings WHERE is_deleted = 0 AND vendor_name = ?
                         AND vendor_item_id LIKE ? ESCAPE '\\' ORDER BY vendor_item_id""",
                    YS_VENDOR_NAME, seller.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") + "\\_%")
        return [r[0] for r in cur.fetchall()]
    finally:
        conn.close()


def _dry_run_open_undetermined_ys() -> None:
    """未解決の YS の判定不可の明細（出品中）を原因ごとに数え、メールの対象かを表示する（SELECT のみ）。"""
    from apps.inventory.daily_check import undetermined_mail_excluded
    conn = get_sql_server_connection()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT i.cause, COUNT(*), MAX(i.occurrences), MAX(i.notified_at), MAX(i.last_at)
              FROM trx.inventory_ops_issue AS i
             WHERE i.issue_kind = N'判定不可' AND i.resolved_at IS NULL AND i.vendor_name = ?
               AND EXISTS (SELECT 1 FROM trx.listings AS l WHERE l.vendor_name = i.vendor_name
                              AND l.vendor_item_id = i.vendor_item_id AND l.is_deleted = 0)
             GROUP BY i.cause ORDER BY COUNT(*) DESC""", YS_VENDOR_NAME)
        rows = cur.fetchall()
    finally:
        conn.close()
    print("[DRY_RUN] ===== 未解決の YS の判定不可の明細（出品中）: 原因 | 件数 | 最大連続 | 最後の通知 | 最後 | 今後のメール =====")
    for cause, n, occ, notified, last in rows:
        mail = "送らない" if undetermined_mail_excluded(YS_VENDOR_NAME, cause) else "従来どおり"
        print(f"  {cause} | {n} | {occ} | {notified} | {last} | {mail}")
    if not rows:
        print("  なし")


def dry_run_two_pass(arg: str) -> int:
    """
    書き込みなしの試験（2026-12-17）: 対象を dry_run_one で1回目として判定し、後回しの印が付く商品は、最後の1回目から
    RETRY_WAIT_SEC 秒以上待って、その印の後回しの再取得（2回目）として判定する（本番の同じサイクルの再取得と同じ順序）。
    DB の書き込み・eBay の終了/価格改定/LT変更はどれも実行しない（dry_run_one と同じ）。
    """
    skus = _dry_run_targets(arg)
    print(f"[DRY_RUN2] 対象 {len(skus)}件")
    first, marks = {}, {}
    for sku in skus:
        log: list = []
        dry_run_one(sku, log_out=log)
        first[sku] = log
        for x in log:
            if x[0] == "DB書き込み(実行しない)" and "remaining_check_by = ?" in x[1] and x[2]:
                p = x[2][0] if isinstance(x[2][0], (tuple, list)) else x[2]
                if p and p[0] in RETRY_MARKS:
                    marks[sku] = p[0]
    last_first = time.time()
    second = {}
    if marks:
        wait = RETRY_WAIT_SEC + 2 - (time.time() - last_first)
        print(f"[DRY_RUN2] 後回し {len(marks)}件 → {max(wait, 0):.0f}秒待って再取得として判定", flush=True)
        if wait > 0:
            time.sleep(wait)
        for sku, mark in marks.items():
            log = []
            dry_run_one(sku, retry_reason=mark, log_out=log)
            second[sku] = log

    def summary(log):
        ends = [x for x in log if x[0] == "eBay終了(実行しない)"]
        if ends:
            return f"eBay終了（{ends[0][2]}）"
        statuses = [x for x in log if x[0] == "DB書き込み(実行しない)" and "SET status" in x[1].replace("[", "")]
        return "終了なし" + (f"（status 更新 {statuses[-1][2]}）" if statuses else "")

    print("[DRY_RUN2] ===== 結果（どれも実行していない）: SKU | 1回目 | 2回目 =====")
    for sku in skus:
        one = f"後回し（印 {marks[sku]}）" if sku in marks else summary(first[sku])
        two = summary(second[sku]) if sku in second else "-"
        print(f"  {sku} | {one} | {two}")
    _dry_run_open_undetermined_ys()
    return 0


if __name__ == "__main__":
    if "--dry-run-two-pass" in sys.argv[1:]:
        sys.exit(dry_run_two_pass(sys.argv[sys.argv.index("--dry-run-two-pass") + 1].strip()))
    if "--dry-run-one" in sys.argv[1:]:
        # --retry-pass: 後回しの再取得（2回目）として判定する
        sys.exit(dry_run_one(sys.argv[sys.argv.index("--dry-run-one") + 1].strip(),
                             retry_pass="--retry-pass" in sys.argv[1:]))
    worker_name = get_processing_by()
    run_remaining_worker(worker_name, dedicated=os.getenv("RAKUMA_DEDICATED") == "1")
