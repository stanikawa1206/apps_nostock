"""Accessの確認依頼だけを、障害が出た端末で1回処理。ジョブや商品は変更しない。"""
import logging
import socket
import time
from urllib.parse import urlsplit, parse_qs, urlencode
from contextlib import nullcontext

from apps.inventory import source_methods as sm

_last_poll = -1000
_HOSTS = {"Y": {"paypayfleamarket.yahoo.co.jp"},
          "YS": {"store.shopping.yahoo.co.jp", "shopping.yahoo.co.jp"},
          "M": {"jp.mercari.com"}, "MS": {"jp.mercari.com", "mercari-shops.com"}}


def verify(key, method, url, pw):
    from apps.adapters import web_transport as web, yahoo_fleamarket as y
    _, code, op = key.split(".")
    u = urlsplit(url)
    if (u.scheme != "https" or u.netloc not in _HOSTS[code] or not u.path.startswith("/")
            or method not in sm.OPTIONS[code, op] or not method):
        return False
    search = op in (sm.ACTIVE, sm.SOLD)
    if code == "YS" or (search and code in ("M","MS")):
        import sys
        worker = sys.modules.get("__main__")
        if not hasattr(worker, "ys_parse_search_page"):
            from apps.inventory import scrape_worker as worker
    if code == "YS":
        from apps.common import yahoo_shopping as ys
        from pathlib import Path
        logs = Path(worker.LOG_DIR)
        last, retry = ys.access_pauses(logs / "ys_remaining_last_489.flag")
        invoice, invoice_retry = ys.access_pauses(logs / "ys_invoice_489.flag")
        if time.time() < max(retry, invoice_retry) or (last and time.time() - last < 3600):
            return False
        if op == sm.DETAIL and (logs / f"ys_publish_489_{ys.jst_today().isoformat()}.flag").exists():
            return False
        if u.path.endswith("/info.html") and invoice and time.time() - invoice < 86400:
            return False
    if code in ("M", "MS") and search and method == sm.REQUESTS:
        from apps.adapters.mercari_search_api import fetch_search_json, SearchApiBlocked
        from apps.adapters import search_api_block
        try:
            data = fetch_search_json(url)
        except SearchApiBlocked as exc:
            status = search_api_block.status_from_message(str(exc))
            sm.failure(exc, url, status)
            worker._write_flag_file(worker.SEARCH_API_BLOCKED_FILE, f"probe {exc}")
            search_api_block.register_block(status)
            raise
        if op == sm.SOLD:
            worker.validate_sold_page(data, sm.VENDORS[code])
        return bool(data.get("items"))
    browser = None
    try:
        page = None
        if method in (sm.PLAYWRIGHT, sm.SELENIUM_PW):
            browser = pw.chromium.launch(headless=True)
            page = browser.new_page(java_script_enabled=code in ("M","MS"))
        if code in ("M","MS"):
            from apps.adapters import mercari_item_status as m
            if search:
                with page.expect_response(lambda r: r.request.method == "POST" and "entities:search" in r.url,
                                          timeout=15000) as r:
                    page.goto(url, wait_until="domcontentloaded", timeout=15000)
                sm.observe(r.value.status, url, r.value.headers)
                if r.value.status != 200:
                    return False
                data = r.value.json()
                if op == sm.SOLD:
                    worker.validate_sold_page(data, sm.VENDORS[code])
                return bool(data.get("items"))
            sku = u.path.rsplit("/",1)[-1]
            if code == "MS":
                status = m.shops_browser_status(page, sku)[0][0]
                if status not in ("販売中", "売り切れ"):
                    return False
                if method == sm.SELENIUM_PW:
                    from apps.adapters.mercari_scraper import build_driver
                    driver = build_driver()
                    try:
                        driver.set_page_load_timeout(20)
                        driver.get(url)
                        return (driver.current_url.split("?")[0].rstrip("/") == url.rstrip("/")
                                and m.judge_shops_product_html(driver.page_source, url)[0] == status)
                    finally:
                        driver.quit()
                return True
            data, status = m.fetch_mercari_api_data(page, url)
            return (status == 200 and (data or {}).get("data",{}).get("id") == sku
                    and m._parse_status_from_res(data)[0] in ("販売中","売り切れ"))
        with web.browser_transport(page) if page else nullcontext():
            if code == "Y":
                if search and u.path == "/api/v1/search":
                    params = {k:v[0] for k,v in parse_qs(u.query).items() if len(v)==1}
                    required = "sold" if op == sm.SOLD else "open"
                    return params.get("itemStatus") == required and bool(y.fetch_search_page(params)[0])
                if not search and u.path.startswith("/api/item/v2/items/"):
                    return y.check_yahoo_item_status(u.path.rsplit("/",1)[-1])[0] in ("販売中","売り切れ")
                return False
            response = web.get(url, headers={"User-Agent": y.USER_AGENT if search else "Mozilla/5.0"},
                               timeout=20, allow_redirects=False)
            sm.observe(response.status_code, url, response.headers)
            if response.status_code != 200:
                return False
            if u.netloc == "shopping.yahoo.co.jp" or "search" in u.path:
                return bool(worker.ys_parse_search_page(response.text)[0])
            pp = worker.ys_next_data(response.text)["props"]["pageProps"]
            if search and u.path.endswith("/info.html"):
                return bool((pp.get("seller") or {}).get("id") == u.path.split("/")[1])
            item = pp.get("item") or {}
            return bool(item.get("srid") and u.path == f"/{pp['seller']['id']}/{item['srid']}.html")
    finally:
        if browser:
            browser.close()


def sample_url(cur, key):
    """確認用に実績のある検索条件か出品中の1商品を選ぶ。業務ジョブを確保しない。"""
    import json
    from apps.adapters import yahoo_fleamarket as y
    _, code, op = key.split(".")
    if code == "R":
        raise ValueError("専用監視")
    vendor = sm.VENDORS[code]
    if op in (sm.STOCK, sm.DETAIL):
        sku = cur.execute("""SELECT TOP 1 vendor_item_id FROM trx.listings
                          WHERE vendor_name=? AND is_deleted=0 AND vendor_item_id IS NOT NULL""",
                          vendor).fetchval()
        if not sku:
            raise ValueError("出品なし")
        if code == "Y":
            return y.ITEM_API.format(item_id=sku)
        if code == "YS":
            shop, item = sku.split("_", 1)
            return f"https://store.shopping.yahoo.co.jp/{shop}/{item}.html"
        prefix = "shops/product" if code == "MS" else "item"
        return f"https://jp.mercari.com/{prefix}/{sku}"
    raw = cur.execute("""SELECT TOP 1 job_payload FROM trx.scrape_job WHERE job_kind=?
        AND status='done' AND fetched_items>0 AND ISJSON(job_payload)=1
        AND JSON_VALUE(job_payload,'$.vendor_name')=? ORDER BY job_id DESC""",op+"_ebay",vendor).fetchval()
    if not raw:
        raise ValueError("検索実績なし")
    p = json.loads(raw)
    brand, cat = int(p["brand_id"]), int(p["category_id"])
    if code == "Y":
        return y.SEARCH_API+"?"+urlencode(y.search_params(brand_id=brand, category_id=cat,
            status="open" if op == sm.ACTIVE else "sold", min_price=None, max_price=None, offset=0))
    if code == "YS":
        from apps.inventory.scrape_worker import ys_category_search_url
        return ys_category_search_url(cat, int(p.get("ys_min_price", 1)), int(p.get("ys_max_price", 999999)), 1, brand)
    from apps.adapters.mercari_search import make_search_url
    return make_search_url(vendor_name=vendor, brand_id=brand, category_id=cat,
        status="on_sale" if op == sm.ACTIVE else "sold_out|trading", mode=p["mode"],
        low_usd_target=float(p["search_low_usd_target"]), high_usd_target=float(p["search_high_usd_target"]))


def check_connection(conn, pw):
    from apps.inventory import rakuma_lane
    cur = conn.cursor()
    if not cur.execute("SELECT TOP 1 1 FROM trx.fetch_health WHERE host=N'@connect' AND requested_at IS NOT NULL").fetchone():
        conn.commit()
        return
    if rakuma_lane.on_duty(conn):
        conn.commit()
        return
    row = cur.execute("""UPDATE TOP (1) trx.fetch_health WITH(UPDLOCK,READPAST,ROWLOCK)
        SET probe_after=DATEADD(minute,2,SYSDATETIME())
        OUTPUT inserted.control_key,inserted.method_id,inserted.version_id
        WHERE host=N'@connect' AND requested_at IS NOT NULL
          AND (probe_after IS NULL OR probe_after<=SYSDATETIME())""").fetchone()
    conn.commit()
    if not row:
        return
    key, method, version = row
    try:
        url = sample_url(cur, key)
        ready = cur.execute("""SELECT 1 FROM mst.fetch_panel WHERE control_key=? AND method_id=?
                           AND blocked=0 AND dedicated=0""",key,method).fetchone()
        conn.commit()
        if not ready:
            result = "設定変更または障害停止のため中止"
        else:
            _, code, op = key.split(".")
            with sm.attempt(sm.VENDORS[code], op, method):
                result = "商品情報を確認" if verify(key, method, url, pw) else "商品情報を確認できません"
    except (Exception, SystemExit) as exc:
        conn.rollback()
        result = f"確認失敗 {type(exc).__name__}"
    msg = f"接続 {sm.LABELS[method]} {result} ({socket.gethostname()})"
    cur.execute("""UPDATE trx.fetch_health SET requested_at=NULL,probe_result=CONVERT(varchar(19),SYSDATETIME(),120)+' '+?,
                last_seen=SYSDATETIME(),probe_after=DATEADD(minute,1,SYSDATETIME())
                WHERE version_id=? AND host=N'@connect'""", msg, version)
    conn.commit()


def show_rakuma_results(conn, results):
    cur = conn.cursor()
    for op, labels in ((sm.ACTIVE, ["販売中検索"]), (sm.SOLD, ["売り切れ検索"]),
                       (sm.DETAIL, ["商品詳細1", "商品詳細2"])):
        if not any(k in results for k in labels):
            continue
        outcomes = [results.get(k, (False, "未確認")) for k in labels]
        text = " / ".join(x[1] for x in outcomes)
        key = sm.key("R", op)
        cur.execute("EXEC trx.note_fetch ?,N'@connect',1,?,N'',0", key,
                    None if all(x[0] for x in outcomes) else text)
        cur.execute("""UPDATE trx.fetch_health SET probe_result=CONVERT(varchar(19),last_seen,120)+' '+?
                    WHERE host=N'@connect' AND control_key=?""", text, key)
    conn.commit()


def poll(conn, pw, *, local=False):
    global _last_poll
    if time.monotonic() - _last_poll < 30:
        return
    _last_poll = time.monotonic()
    try:
        if local:
            from apps.inventory import rakuma_guard
            if rakuma_guard.probe_results:
                show_rakuma_results(conn, rakuma_guard.probe_results)
        cur = conn.cursor()
        cur.execute("""UPDATE TOP (1) trx.fetch_health WITH(READPAST,UPDLOCK,ROWLOCK)
            SET probe_after=DATEADD(minute,15,SYSDATETIME()),probe_result=N'確認中'
            OUTPUT inserted.control_key,inserted.method_id,inserted.probe_url,inserted.version_id
            WHERE host=? AND blocked=1 AND requested_at IS NOT NULL AND probe_after<=SYSDATETIME()
            AND NOT (control_key IN ('fetch.M.fetch_active','fetch.M.fetch_sold','fetch.MS.fetch_active','fetch.MS.fetch_sold')
                     AND EXISTS (SELECT 1 FROM mst.control WHERE param_key=N'検索API停止_開始' AND param_value IS NOT NULL))""",
                    socket.gethostname().lower())
        row = cur.fetchone()
        conn.commit()
        if not row:
            if not local:
                check_connection(conn, pw)
            return
        key, method, url, version = row
        try:
            from playwright.sync_api import sync_playwright
            _, code, op = key.split(".")
            with sm.attempt(sm.VENDORS[code], op, method), (sync_playwright() if local else nullcontext(pw)) as browser:
                ok = bool(verify(key, method, url, browser))
            message = "確認成功" if ok else "有効な商品を確認できません"
            if ok and code == "M" and op == sm.DETAIL:
                message = f"確認成功 {socket.gethostname()} HTTP 200 商品ID・販売状態一致 {urlsplit(url).path.split('/')[-1]}"
        except (Exception, SystemExit) as exc:
            ok, message = False, f"確認失敗 {type(exc).__name__}"
        cur.execute("""UPDATE trx.fetch_health SET requested_at=NULL,blocked=?,probe_result=?,
                    probe_after=DATEADD(minute,15,SYSDATETIME())
                    WHERE version_id=? AND blocked=1""", int(not ok), message, version)
        conn.commit()
    except Exception:
        conn.rollback()
        logging.exception("復旧確認を保留")

def windows_poll():
    """検索常駐のないHP-PC。Accessから明示依頼された自端末の障害だけ処理。"""
    host = socket.gethostname().lower()
    if host != "hp-pc":
        return
    from apps.common.utils import get_sql_server_connection
    conn = get_sql_server_connection()
    try:
        enabled = conn.cursor().execute("""
            SELECT 1 FROM mst.execute_pcs WHERE execute_pc=? AND is_active=1 AND os_type='windows'
            AND EXISTS (SELECT 1 FROM trx.fetch_health WHERE host=? AND blocked=1
                        AND requested_at IS NOT NULL AND probe_after<=SYSDATETIME())
            """, host, host).fetchone()
        conn.commit()
        if enabled:
            poll(conn, None, local=True)
    finally:
        conn.close()


if __name__ == "__main__":
    windows_poll()
