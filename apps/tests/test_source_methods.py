"""取得管理。外部通信・本番接続は使用しない。"""
from unittest import TestCase, mock
from contextlib import ExitStack
from pathlib import Path
import json
import sys
import os
_out, _err = sys.stdout, sys.stderr
with mock.patch.dict(os.environ, {"WORKER_NAME": "test-worker"}):
    from apps.inventory import source_methods as sm, source_recovery as recovery, scrape_worker as worker
sys.stdout, sys.stderr = _out, _err
from apps.adapters import yahoo_fleamarket as y, mercari_item_status as ms, web_transport as web


class MethodsTest(TestCase):
    def test_menu_and_seed(self):
        self.assertEqual(len(sm.OPTIONS), 19)
        self.assertNotIn(("YS", sm.SOLD), sm.OPTIONS)
        sql = Path(sm.__file__).with_name("sql").joinpath("source_methods.sql").read_text(encoding="utf8")
        for pair, opts in sm.OPTIONS.items():
            self.assertIn(f"(N'{sm.key(*pair)}',{next(v for v in opts if v)},{int(bool(opts[0]))},"
                          f"'{','.join(str(v) for v in opts if v)}')", sql)
        self.assertEqual(sm.OPTIONS["R",sm.STOCK][0], sm.PLAYWRIGHT)
        self.assertEqual(sm.OPTIONS["Y",sm.STOCK][0], sm.REQUESTS)

    def test_fixed_modes_do_not_probe(self):
        for mode in (sm.REQUESTS, sm.PLAYWRIGHT):
            token = sm.SEARCH_METHOD.set(mode)
            try:
                with mock.patch.object(worker,"fetch_page_json_api",return_value="http") as api, \
                     mock.patch.object(worker,"_fetch_page_json_attempts",return_value="pw") as pw:
                    result = worker.fetch_page_json(mock.Mock(),"test",None,1)
                    self.assertEqual(result, "http" if mode == sm.REQUESTS else "pw")
                    self.assertEqual(api.call_count+pw.call_count,1)
                    self.assertNotIn(3, sm.OPTIONS["M", sm.ACTIVE])
            finally:
                sm.SEARCH_METHOD.reset(token)

    def test_manual_stop_never_dispatches(self):
        with mock.patch.object(worker,"dispatch_job") as dispatch, self.assertRaises(ValueError):
            worker.run_selected("fetch_active_ebay",{"vendor_name":y.VENDOR_NAME},None,0,1,sm.STOP)
        dispatch.assert_not_called()

    def test_retry_after_and_original_way(self):
        with mock.patch.object(sm,"_write") as log, sm.attempt(y.VENDOR_NAME,sm.SOLD,sm.REQUESTS):
            sm.observe(429,"https://paypayfleamarket.yahoo.co.jp/api/v1/search",{"Retry-After":"3600"})
            sm.failure(Exception("later"))
            self.assertEqual(log.call_count,1)
            self.assertEqual(log.call_args.args[-2:],(True,3600))

    def test_probe_does_not_accept_wrong_search(self):
        for url in ("https://example.invalid/",y.SEARCH_API+"?itemStatus=open"):
            self.assertFalse(recovery.verify("fetch.Y.fetch_sold",sm.REQUESTS,url,None))

    def test_ms_conflict(self):
        page = mock.Mock(url="https://jp.mercari.com/shops/product/x")
        data = dict(name="x",price=123,productDetail={"variants":[{"quantity":0,"soldOut":True}]})
        with mock.patch.object(ms,"fetch_shops_product_json",return_value=data), \
             mock.patch.object(ms,"judge_shops_product_html",return_value=("販売中",123)):
            self.assertEqual(ms.shops_browser_status(page,"x")[0],("判定不可",None))

    def test_sold_search_uses_filter_not_response_enums(self):
        for vendor in ("メルカリ", "メルカリshops"):
            payload = dict(preset="test", vendor_name=vendor, brand_id=1, category_id=2,
                           search_low_usd_target=100, search_high_usd_target=200)
            with ExitStack() as stack:
                def stub(name, **kw):
                    return stack.enter_context(mock.patch.object(worker, name, **kw))
                stub("get_sql_server_connection")
                stub("write_status")
                stub("page_url")
                url = stub("make_search_url")
                stub("fetch_page_json", return_value={"items": [
                    {"id":"x"}, {"id":"y","itemType":"other","status":"SOLD_OUT"},
                    {"id":"sold","status":"ITEM_STATUS_SOLD_OUT"},
                    {"id":"trade","status":"ITEM_STATUS_TRADING"},
                    {"id":"sale","status":"ITEM_STATUS_ON_SALE"},
                    {"id":"z","status":"STATUS_ON_SALE"}], "meta":{"nextPageToken":""}})
                end = stub("handle_listing_delete")
                save = stub("upsert_vendor_items")
                self.assertEqual(worker.run_fetch_sold_ebay(None, 0, payload, 1), (1, 4))
                self.assertEqual(url.call_args.kwargs["status"], "sold_out|trading")
                self.assertEqual([call.args[1] for call in end.call_args_list], ["x","y","sold","trade"])
                self.assertEqual([r["vendor_item_id"] for r in save.call_args.args[1]], ["x","y","sold","trade"])

    def test_bad_sold_page_still_rejected(self):
        for data in (None, {}, {"items": None}, {"items":[{"id":"x"},{}]}, {"items":[None]}):
            with self.assertRaises(ValueError):
                worker.validate_sold_page(data,"メルカリ")

    def test_y_sold_no_partial_end(self):
        payload = dict(preset="test",vendor_name=y.VENDOR_NAME,brand_id=1,category_id=1,
                       search_low_usd_target=1,search_high_usd_target=2)
        for last in ("OPEN", None, "HOLD"):
            with ExitStack() as stack:
                for name in ("get_sql_server_connection","write_status","upsert_vendor_items"):
                    stack.enter_context(mock.patch.object(worker,name))
                stack.enter_context(mock.patch.object(worker,"compute_cost_range_jpy_from_usd_range",return_value=(1,2)))
                stack.enter_context(mock.patch.object(worker,"load_yahoo_preset_map",return_value=({},{})))
                end = stack.enter_context(mock.patch.object(worker,"handle_listing_delete"))
                stack.enter_context(mock.patch.object(y,"_get_json",return_value={
                    "items":[{"id":"z1","itemStatus":"SOLD"},{"id":"z2","itemStatus":last}]}))
                with self.assertRaises(y.YahooHttpError):
                    worker.run_fetch_sold_yahoo(payload,1)
                end.assert_not_called()

    def test_browser_context_isolation(self):
        page = mock.Mock()
        r = page.goto.return_value
        r.request.redirected_from = None
        r.status = 200
        r.url = y.ITEM_API.format(item_id="z1")
        r.headers = {}
        r.body.return_value = json.dumps(dict(status="SOLD",id="z2")).encode()
        with web.browser_transport(page), self.assertRaises(y.YahooHttpError):
            y.fetch_item_json("z1")
        self.assertIsNone(web._browser.get())
