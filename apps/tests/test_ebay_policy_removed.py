# -*- coding: utf-8 -*-
"""
eBay がポリシー違反で削除した出品の判定（2026-11-08）のテスト。
GetItem の Failure 21920397 は、本文が「ポリシー違反で削除」と明示している時だけ削除扱いにする。
eBay・DB には接続しない（requests.post・DB接続はモック）。
実行: python -m unittest apps.tests.test_ebay_policy_removed -v
"""

import unittest
from unittest import mock

from apps.adapters import ebay_api


def _xml_failure(code, msg):
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<GetItemResponse xmlns="urn:ebay:apis:eBLBaseComponents"><Ack>Failure</Ack>'
        f'<Errors><ErrorCode>{code}</ErrorCode><LongMessage>{msg}</LongMessage></Errors></GetItemResponse>'
    )


ACTIVE_XML = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<GetItemResponse xmlns="urn:ebay:apis:eBLBaseComponents"><Ack>Success</Ack><Item>'
    '<ListingDetails><EndTime>2026-12-01T00:00:00.000Z</EndTime></ListingDetails>'
    '<SellingStatus><ListingStatus>Active</ListingStatus><QuantitySold>0</QuantitySold>'
    '<CurrentPrice currencyID="USD">100.0</CurrentPrice></SellingStatus></Item></GetItemResponse>'
)
COUNTERFEIT_MSG = "This listing was removed for violating our Counterfeit items policy."


def _resp(text):
    r = mock.MagicMock()
    r.status_code = 200
    r.text = text
    return r


class GetListingStatusTest(unittest.TestCase):
    def setUp(self):
        for p in (mock.patch.object(ebay_api, "get_access_token_new", return_value="T"),
                  mock.patch.object(ebay_api, "_getitem_rate_limited_until", 0.0)):
            p.start()
            self.addCleanup(p.stop)

    def status(self, text):
        with mock.patch.object(ebay_api.requests, "post", return_value=_resp(text)):
            return ebay_api.get_listing_status("BUZZ", "820289330073")

    def test_counterfeit_removal_is_ended(self):
        st = self.status(_xml_failure("21920397", COUNTERFEIT_MSG))
        self.assertTrue(st["ok"])
        self.assertTrue(st["ended"])
        self.assertEqual(st["listing_status"], "RemovedByEbay")
        self.assertEqual(st["removed_by_ebay"], "Counterfeit items")
        self.assertEqual(st["quantity_sold"], "")

    def test_other_policy_name(self):
        st = self.status(_xml_failure("21920397", "This listing was removed for violating our Prohibited and restricted items policy."))
        self.assertEqual(st["removed_by_ebay"], "Prohibited and restricted items")

    def test_same_code_other_message_is_not_ended(self):
        # 21920397 の番号だけでは削除と断定しない
        for msg in ["", "Item cannot be accessed.", "This listing is not available."]:
            st = self.status(_xml_failure("21920397", msg))
            self.assertFalse(st["ok"], msg)
            self.assertFalse(st["ended"], msg)
            self.assertNotIn("removed_by_ebay", st)

    def test_same_message_other_code_is_not_ended(self):
        st = self.status(_xml_failure("17", COUNTERFEIT_MSG))
        self.assertFalse(st["ended"])

    def test_active_unchanged(self):
        st = self.status(ACTIVE_XML)
        self.assertEqual(st["listing_status"], "Active")
        self.assertFalse(st["ended"])
        self.assertNotIn("removed_by_ebay", st)


class MarkDeletedTest(unittest.TestCase):
    def run_mark(self, status):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value
        cur.fetchall.return_value = [("820289330073",)]
        with mock.patch.object(ebay_api, "get_listing_status", return_value=status), \
                mock.patch.object(ebay_api, "get_sql_server_connection", return_value=conn), \
                mock.patch.object(ebay_api, "log_listings_change") as log, \
                mock.patch("builtins.print"):
            ok = ebay_api.mark_listing_deleted_if_ended("BUZZ", "820289330073", "SKU1", "eBay終了確認", "x")
        return ok, cur.execute.call_args_list, log

    def test_policy_removed_marks_listing_and_vendor_item(self):
        ok, calls, log = self.run_mark({
            "ok": True, "ended": True, "listing_status": "RemovedByEbay", "removed_by_ebay": "Counterfeit items",
            "error": "ack=Failure 21920397 " + COUNTERFEIT_MSG, "end_time": "",
        })
        self.assertTrue(ok)
        self.assertEqual(len(calls), 2)
        vi_sql, vi_args = calls[0][0][0], calls[0][0][1:]
        self.assertIn("出品不可flg = 1", vi_sql)
        self.assertIn("NG(eBay削除)", vi_sql)
        self.assertEqual(vi_args[1:], ("BUZZ", "820289330073"))
        l_args = calls[1][0][1:]
        self.assertEqual(l_args[1], "eBay削除(Counterfeit items)")
        self.assertIn("21920397", l_args[2])
        self.assertTrue(l_args[2].endswith(" / 検知: x"))  # 削除を見つけた処理のエラーも残す（2026-12-01）
        log.assert_called_once_with("DELETE", "BUZZ", "820289330073", "SKU1", "eBay削除(Counterfeit items)")

    def test_normal_end_does_not_touch_vendor_item(self):
        ok, calls, _ = self.run_mark({
            "ok": True, "ended": True, "listing_status": "Completed", "end_time": "2026-11-01T00:00:00.000Z",
        })
        self.assertTrue(ok)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0][2], "eBay終了確認")

    def test_unknown_error_no_change(self):
        ok, calls, _ = self.run_mark({"ok": False, "ended": False, "error": "ack=Failure 21920397 other"})
        self.assertFalse(ok)
        self.assertEqual(calls, [])


class PriceUpdatePathTest(unittest.TestCase):
    """価格更新で offer が無く GetItem が eBay削除 → offer_not_found_for_sku（呼び出し元が削除済みにする）。"""

    def test_removed_listing_is_not_transient(self):
        removed = {"ok": True, "ended": True, "listing_status": "RemovedByEbay", "removed_by_ebay": "Counterfeit items"}
        with mock.patch.object(ebay_api, "get_access_token_new", return_value="T"), \
                mock.patch.object(ebay_api, "_inventory_find_offer_by_sku",
                                  return_value={"kind": "not_found", "error": "getoffers_http_404:25713"}), \
                mock.patch.object(ebay_api, "get_listing_status", return_value=removed), \
                mock.patch("builtins.print"):
            out = ebay_api.update_ebay_price_rest("BUZZ", "SKU1", 100, expected_listing_id="820289330073")
        self.assertEqual(out["error"], "offer_not_found_for_sku")
        self.assertNotIn("transient", out)


POLICY_25019 = {"errors": [{"errorId": 25019, "message": "Cannot revise listing. The item cannot be listed or modified.",
                            "parameters": [{"name": "0", "value": "<b>The title contains</b> improper words for this category."},
                                           {"name": "1", "value": "LP_KWS_Test"}]}]}
POLICY_25097 = {"errors": [{"errorId": 25097,
                            "message": "This listing has been removed for violating Electronic equipment policy."}]}


class PricePutFailureTest(unittest.TestCase):
    """価格更新(PUT)の失敗: 25019 は説明文を残す・25097 は eBayポリシー削除として終了（2026-12-01）。"""

    def put(self, put_res, ng_conn=None, deleted=True):
        offer = {"status": "PUBLISHED", "listing": {"listingStatus": "ACTIVE", "listingId": "L1"},
                 "pricingSummary": {"price": {"value": "149.99"}}}
        conn = ng_conn or mock.MagicMock()
        with mock.patch.object(ebay_api, "get_access_token_new", return_value="T"), \
                mock.patch.object(ebay_api, "_inventory_find_offer_by_sku",
                                  return_value={"kind": "found", "offer_id": "O1"}), \
                mock.patch.object(ebay_api, "_inventory_get_offer", return_value=offer), \
                mock.patch.object(ebay_api, "_inventory_put_offer", return_value=(False, put_res)), \
                mock.patch.object(ebay_api, "get_sql_server_connection", return_value=conn), \
                mock.patch.object(ebay_api, "_delete_listing_after_price_failure", return_value=deleted) as delete, \
                mock.patch.object(ebay_api.time, "sleep"), \
                mock.patch("builtins.print"):
            out = ebay_api.update_ebay_price_rest("谷川④", "SKU1", 139.99, expected_listing_id="L1")
        return out, delete

    def test_25019_keeps_details_and_is_not_ended(self):
        out, delete = self.put(POLICY_25019)
        self.assertEqual(out["error"], "inventory_put_error_25019:Cannot revise listing. The item cannot be listed "
                                       "or modified. / The title contains improper words for this category. / LP_KWS_Test")
        self.assertNotIn("end_reason", out)
        self.assertNotIn("transient", out)
        delete.assert_not_called()

    def test_25097_ends_as_policy_removed(self):
        out, delete = self.put(POLICY_25097)
        self.assertEqual(out["end_reason"], "eBayポリシー削除")
        self.assertTrue(out["db_deleted"])
        self.assertNotIn("ng_flag_error", out)
        delete.assert_called_once_with("谷川④", "SKU1", out["error"], "eBayポリシー削除(25097)")

    def test_25097_ng_flag_failure_is_reported_and_end_continues(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.execute.side_effect = RuntimeError("timeout")
        out, delete = self.put(POLICY_25097, ng_conn=conn)
        self.assertIn("RuntimeError: timeout", out["ng_flag_error"])
        delete.assert_called_once()   # 出品の終了・DB反映は続ける
        conn2 = mock.MagicMock()
        conn2.cursor.return_value.rowcount = 0
        out, _ = self.put(POLICY_25097, ng_conn=conn2)
        self.assertIn("該当の行がありません", out["ng_flag_error"])


class TokenFailureTest(unittest.TestCase):
    """トークン取得の失敗: 5xx・429・通信エラーは一時的、invalid_grant 等は従来どおり（2026-12-01）。"""

    def price(self, status=None, body=None, exc=None):
        ebay_api._TOKEN_CACHE.pop("BUZZ②", None)
        resp = mock.MagicMock(status_code=status, text="x")
        resp.json.return_value = body or {}
        post = mock.patch.object(ebay_api.requests, "post", side_effect=exc) if exc else \
            mock.patch.object(ebay_api.requests, "post", return_value=resp)
        with mock.patch.object(ebay_api, "_get_refresh_token", return_value="R"), post, mock.patch("builtins.print"):
            return ebay_api.update_ebay_price_rest("BUZZ②", "SKU1", 100)

    def test_server_error_is_transient(self):
        out = self.price(500, {"error": "server_error"})
        self.assertEqual(out["error"], "get_token_failed:http_500:server_error")
        self.assertTrue(out["transient"])
        self.assertTrue(self.price(429, {})["transient"])

    def test_network_error_is_transient(self):
        out = self.price(exc=ebay_api.requests.exceptions.ConnectionError("x"))
        self.assertEqual(out["error"], "get_token_failed:request_error:ConnectionError")
        self.assertTrue(out["transient"])

    def test_invalid_grant_is_not_transient(self):
        out = self.price(400, {"error": "invalid_grant"})
        self.assertEqual(out["error"], "get_token_failed:http_400:invalid_grant")
        self.assertNotIn("transient", out)


class OrphanRetryTest(unittest.TestCase):
    def test_retry_stops_for_removed_listing(self):
        removed = {"ok": True, "ended": True, "listing_status": "RemovedByEbay", "removed_by_ebay": "Counterfeit items",
                   "quantity_sold": ""}
        with mock.patch.object(ebay_api, "get_access_token_new", return_value="T"), \
                mock.patch.object(ebay_api, "get_listing_status", return_value=removed), \
                mock.patch.object(ebay_api, "_republish_ended_orphan") as rep, \
                mock.patch.object(ebay_api, "_orphan_log"):
            res = ebay_api.retry_orphan_republish("BUZZ", "SKU1", "O1", "OLD1", ebay_api.datetime.utcnow())
        self.assertEqual(res["result"], "stop")
        rep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
