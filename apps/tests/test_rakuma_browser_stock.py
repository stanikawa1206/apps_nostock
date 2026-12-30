import unittest
from unittest import mock
from apps.adapters import rakuma_outage as ro
from apps.adapters import rakuma_item_status as ris
from apps.tests.test_rakuma_item_status import NAME, LD, BUY, SOLD, PRICE, _page
from apps.tests.test_rakuma_outage import cr

SKU = "a" * 32
URL = "https://item.fril.jp/" + SKU


class BrowserStockTest(unittest.TestCase):
    def setUp(self):
        self.page = mock.MagicMock(url=URL)
        self.resp = self.page.goto.return_value
        self.resp.status = 200
        self.resp.request.redirected_from = None
        self.resp.url = URL
        self.page.content.return_value = _page(NAME, LD, BUY, PRICE)
        self.page.locator.return_value.all_inner_texts.return_value = ["¥10,600"]
        self.pause = self.enterContext(mock.patch.object(ro, "check_stock_pause"))
        self.enterContext(mock.patch("builtins.print"))
        self.enterContext(mock.patch.object(cr, "check_rakuma_item_status", side_effect=AssertionError))

    def status(self):
        return cr.get_status(self.page, None, URL)

    def test_price(self):
        self.assertEqual(self.status(), ("販売中", 10600))
        self.page.locator.return_value.all_inner_texts.return_value = ["¥10,500"]
        self.assertEqual(self.status(), ("判定不可", None))

    def test_sold(self):
        self.page.content.return_value = _page(NAME, SOLD, LD)
        self.page.locator.return_value.all_inner_texts.return_value = ["SOLD OUT"]
        self.assertEqual(self.status()[0], "判定不可")
        self.page.locator.side_effect = lambda sel: mock.Mock(
            **{"count.return_value": int(sel != "a.btn_buy"), "all_inner_texts.return_value": ["SOLD OUT"]})
        self.assertEqual(self.status(), ("売り切れ", None))

    def test_hold(self):
        self.resp.request.redirected_from = "redirect"
        self.assertEqual(self.status()[0], "判定不可")
        self.resp.request.redirected_from = None
        self.resp.status = 404
        self.page.locator.return_value.inner_text.return_value = "unknown"
        self.assertEqual(self.status()[0], "判定不可")
        self.resp.status = 403
        with mock.patch.object(ro, "pause_stock") as stop:
            self.assertEqual(self.status()[0], "判定不可")
            stop.assert_called_once()
        self.pause.side_effect = ro.RakumaPausedError(URL, "STOCK", "later")
        self.page.goto.reset_mock()
        self.assertEqual(self.status()[0], "判定不可")
        self.page.goto.assert_not_called()

    def test_only_second_matching_404_ends(self):
        self.resp.status = 404
        self.page.locator.return_value.inner_text.return_value = "お探しのページは見つかりませんでした。"
        self.enterContext(mock.patch.object(cr, "ops_stats")).take_pending.return_value = (None, 0)
        self.enterContext(mock.patch.object(cr, "get_vendor_item_price", return_value=100))
        self.enterContext(mock.patch.object(cr, "update_vendor_item_price_and_status"))
        delete = self.enterContext(mock.patch.object(cr, "handle_listing_delete"))
        for mark in (None, cr.RETRY_WAIT_MARK, cr.RAKUMA_WAIT_404):
            row = dict(vendor_name="ラクマ", vendor_item_id=SKU, account="test", has_preset=True,
                       retry_reason=mark, retry_pass=bool(mark), listing_id="test")
            cr.process_status_and_sync(mock.MagicMock(), self.page, None, row, "test")
            self.assertEqual(delete.call_count, int(mark == cr.RAKUMA_WAIT_404))
