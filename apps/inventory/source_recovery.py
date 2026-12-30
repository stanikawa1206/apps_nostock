"""Accessの確認依頼だけを、障害が出た端末で1回処理。ジョブや商品は変更しない。"""
import logging
import socket
import time
from urllib.parse import urlsplit, parse_qs
from contextlib import nullcontext

from apps.inventory import source_methods as sm

_last_poll = -1000
_HOSTS = {"Y": {"paypayfleamarket.yahoo.co.jp"},
          "YS": {"store.shopping.yahoo.co.jp", "shopping.yahoo.co.jp"},
          "M": {"jp.mercari.com"}, "MS": {"jp.mercari.com", "mercari-shops.com"}}


def verify(key, method, url, pw):
    from apps.adapters import web_transport as web, yahoo_fleamarket as y
    import sys
    worker = sys.modules.get("__main__")
    if not hasattr(worker, "ys_parse_search_page"):
        from apps.inventory import scrape_worker as worker
    _, code, op = key.split(".")
    u = urlsplit(url)
    if (u.scheme != "https" or u.netloc not in _HOSTS[code] or not u.path.startswith("/")
            or method not in sm.OPTIONS[code, op] or not method):
        return False
    search = op in (sm.ACTIVE, sm.SOLD)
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
        from apps.adapters.mercari_search_api import fetch_search_json
        data = fetch_search_json(url)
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
                if r.value.status != 200:
                    return False
                data = r.value.json()
                if op == sm.SOLD:
                    worker.validate_sold_page(data, sm.VENDORS[code])
                return bool(data.get("items"))
            sku = u.path.rsplit("/",1)[-1]
            if code == "MS":
                return m.shops_browser_status(page, sku)[0][0] in ("販売中","売り切れ")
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


def poll(conn, pw):
    global _last_poll
    if time.monotonic() - _last_poll < 30:
        return
    _last_poll = time.monotonic()
    try:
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
            return
        key, method, url, version = row
        try:
            ok = bool(verify(key, method, url, pw))
            message = "確認成功" if ok else "有効な商品を確認できません"
        except (Exception, SystemExit) as exc:
            ok, message = False, f"確認失敗 {type(exc).__name__}"
        cur.execute("""UPDATE trx.fetch_health SET requested_at=NULL,blocked=?,probe_result=?,
                    probe_after=DATEADD(minute,15,SYSDATETIME())
                    WHERE version_id=? AND blocked=1""", int(not ok), message, version)
        conn.commit()
    except Exception:
        conn.rollback()
        logging.exception("復旧確認を保留")
