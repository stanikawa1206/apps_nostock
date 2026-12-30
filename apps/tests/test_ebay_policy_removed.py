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

    def test_ip_owner_removal(self):
        msg = "This listing was removed because it was reported by the intellectual property rights owner."
        st = self.status(_xml_failure("21920397", msg))
        self.assertTrue(st["ok"] and st["ended"])
        self.assertEqual(st["listing_status"], "RemovedByEbay")
        self.assertEqual(st["removed_by_ebay"], "Intellectual property")
        self.assertFalse(self.status(_xml_failure("17", msg))["ended"])
        report = "This listing was reported by the intellectual property rights owner."
        self.assertFalse(self.status(_xml_failure("21920397", report))["ended"])
        split = _xml_failure("21920397", msg).replace(
            "<LongMessage>", "</Errors><Errors><ErrorCode>17</ErrorCode><LongMessage>")
        self.assertFalse(self.status(split)["ended"])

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
        with mock.patch.object(ebay_api.policy_event, "set_result"), \
                mock.patch.object(ebay_api, "get_access_token_new", return_value="T"), \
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

    def test_25097_deadlock_retries_only_flag_with_new_connection(self):
        first, second = mock.MagicMock(), mock.MagicMock()
        first.cursor.return_value.execute.side_effect = Exception("40001", "deadlock (1205) (SQLExecDirectW)")
        with mock.patch.object(ebay_api, "get_sql_server_connection", side_effect=[first, second]), \
                mock.patch.object(ebay_api.time, "sleep") as sleep, \
                mock.patch.object(ebay_api, "_delete_listing_after_price_failure", return_value=True) as delete, \
                mock.patch.object(ebay_api.policy_event, "set_result") as record:
            out = ebay_api._end_after_policy_removal("A", "SKU1", "25097", "100")
        first.close.assert_called_once()
        first.commit.assert_not_called()
        sleep.assert_called_once_with(0.5)
        second.cursor.return_value.execute.assert_called_once_with(
            first.cursor.return_value.execute.call_args.args[0], ("SKU1",))
        second.commit.assert_called_once()
        second.close.assert_called_once()
        delete.assert_called_once()
        record.assert_not_called()
        self.assertNotIn("ng_flag_error", out)

    def test_25097_repeated_deadlocks_still_report_and_end_once(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.execute.side_effect = Exception("40001", "deadlock (1205)")
        out, delete = self.put(POLICY_25097, ng_conn=conn)
        self.assertEqual(conn.close.call_count, 3)
        self.assertIn("(1205)", out["ng_flag_error"])
        delete.assert_called_once()

    def test_25097_ng_flag_failure_is_reported_and_end_continues(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.execute.side_effect = RuntimeError("timeout")
        out, delete = self.put(POLICY_25097, ng_conn=conn)
        conn.close.assert_called_once()
        self.assertIn("RuntimeError: timeout", out["ng_flag_error"])
        delete.assert_called_once()   # 出品の終了・DB反映は続ける
        conn2 = mock.MagicMock()
        conn2.cursor.return_value.rowcount = 0
        out, _ = self.put(POLICY_25097, ng_conn=conn2)
        self.assertIn("該当の行がありません", out["ng_flag_error"])


PENDING_25019 = "価格更新失敗(再試行待ち)[通知済:値下げ・ポリシーの疑い]:inventory_put_error_25019:x / PI_EC_FCCID_Miscat"
ACTIVE_14999 = {"ok": True, "ended": False, "listing_status": "Active", "current_price": "149.99"}


class PriceUnchangedTest(unittest.TestCase):
    """offer が新価格と同額なら PUT/publish を送らない。成功にするのは実際の価格が同額と確かめられた時だけ（2026-12-07）。"""

    def run_price(self, usd, offer_price="149.99", db_row=("149.99", None), getitem=ACTIVE_14999,
                  offer_listing_id="L1", db_error=None, put_ret=(False, POLICY_25019), pub_ret=None):
        offer = {"status": "PUBLISHED", "listing": {"listingStatus": "ACTIVE", "listingId": offer_listing_id},
                 "pricingSummary": {"price": {"value": offer_price}}}
        conn = mock.MagicMock()
        cur = conn.cursor.return_value
        cur.fetchone.return_value = db_row
        if db_error:
            cur.execute.side_effect = db_error
        with mock.patch.object(ebay_api, "get_access_token_new", return_value="T"), \
                mock.patch.object(ebay_api, "_inventory_find_offer_by_sku",
                                  return_value={"kind": "found", "offer_id": "O1"}), \
                mock.patch.object(ebay_api, "_inventory_get_offer", return_value=offer), \
                mock.patch.object(ebay_api, "_inventory_put_offer", return_value=put_ret) as put, \
                mock.patch.object(ebay_api, "_inventory_publish_offer", return_value=pub_ret) as pub, \
                mock.patch.object(ebay_api, "get_listing_status",
                                  **({"side_effect": getitem} if isinstance(getitem, list)
                                     else {"return_value": getitem})) as gi, \
                mock.patch.object(ebay_api, "get_sql_server_connection", return_value=conn), \
                mock.patch.object(ebay_api.time, "sleep"), \
                mock.patch("builtins.print"):
            out = ebay_api.update_ebay_price_rest("谷川④", "z738711774", usd, expected_listing_id="L1")
        return out, put, pub, gi, cur

    def test_same_price_with_consistent_db_skips_all_writes_and_getitem(self):
        for usd in (149.99, "149.990", 149.994):      # セント単位で同額（149.994 は 149.99 に丸まる）
            out, put, pub, gi, cur = self.run_price(usd)
            self.assertEqual(out, {"success": True, "sku": "z738711774", "unchanged": True, "price_verified": False}, usd)
            put.assert_not_called()
            pub.assert_not_called()
            gi.assert_not_called()
            self.assertFalse(any("UPDATE" in c[0][0] for c in cur.execute.call_args_list))

    def test_one_cent_difference_still_sends_put(self):
        # 値下げ・値上げ（1セント差、149.995 は 150.00 に丸まる）は従来どおり PUT する
        for usd in (149.98, 150.00, 149.995):
            out, put, _, gi, _ = self.run_price(usd)
            self.assertTrue(put.called, usd)
            gi.assert_not_called()
            self.assertTrue(out["error"].startswith("inventory_put_error_25019:"), usd)

    def test_empty_offer_price_keeps_existing_put(self):
        out, put, _, gi, _ = self.run_price(149.99, offer_price="")
        self.assertTrue(put.called)
        gi.assert_not_called()

    def test_offer_same_but_actual_differs_goes_to_normal_put(self):
        # 12/04 谷川④ の状況: 拒否された更新で offer だけ 149.99、実際の出品は 219.99、DB に 25019 の失敗が残る。
        # GetItem で実価格が違うと確かめられたので本当は同額でない → 通常の PUT へ進み、25019 なら従来の失敗になる
        out, put, pub, gi, cur = self.run_price(
            149.99, db_row=("219.99", PENDING_25019),
            getitem={"ok": True, "ended": False, "listing_status": "Active", "current_price": "219.99"})
        self.assertFalse(out["success"])
        self.assertNotIn("same_price", out)
        self.assertNotIn("transient", out)
        self.assertTrue(out["error"].startswith("inventory_put_error_25019:"))
        self.assertEqual(out["old_price"], "219.99")          # 値下げとして判定・表示される
        self.assertEqual(put.call_count, 3)                    # 既存の PUT の再試行（その場で3回）のまま
        self.assertEqual(put.call_args[0][2]["pricingSummary"]["price"], {"value": "149.99", "currency": "USD"})
        pub.assert_not_called()
        gi.assert_called_once_with("谷川④", "L1")
        self.assertFalse(any("UPDATE" in c[0][0] for c in cur.execute.call_args_list))

    def test_offer_same_actual_higher_put_publish_success_updates_db(self):
        # 値下げ（実価格 219.99 → 149.99）: PUT/publish が通れば DB を更新。値下げなので事後の GetItem 確認はしない
        out, put, pub, gi, cur = self.run_price(
            149.99, db_row=("219.99", PENDING_25019),
            getitem={"ok": True, "ended": False, "listing_status": "Active", "current_price": "219.99"},
            put_ret=(True, {}), pub_ret=(True, {"listingId": "L1"}))
        self.assertTrue(out["success"])
        put.assert_called_once()
        pub.assert_called_once()
        self.assertEqual(gi.call_count, 1)
        upd = [c for c in cur.execute.call_args_list if "UPDATE" in c[0][0]]
        self.assertEqual(len(upd), 1)

    def test_offer_same_actual_lower_is_price_up_and_verified(self):
        # 値上げ（実価格 139.99 → 149.99）: 通常の経路どおり publish 後に GetItem で実価格を確認する
        out, put, pub, gi, _ = self.run_price(
            149.99, db_row=("139.99", None),
            getitem=[{"ok": True, "ended": False, "listing_status": "Active", "current_price": "139.99"},
                     {"ok": True, "ended": False, "listing_status": "Active", "current_price": "149.99"}],
            put_ret=(True, {}), pub_ret=(True, {"listingId": "L1"}))
        self.assertTrue(out["success"])
        self.assertEqual(gi.call_count, 2)
        # 事後確認で反映されていなければ、従来どおり一時的な失敗（実価格を旧価格に）
        out, *_ = self.run_price(
            149.99, db_row=("139.99", None),
            getitem=[{"ok": True, "ended": False, "listing_status": "Active", "current_price": "139.99"},
                     {"ok": True, "ended": False, "listing_status": "Active", "current_price": "139.99"}],
            put_ret=(True, {}), pub_ret=(True, {"listingId": "L1"}))
        self.assertFalse(out["success"])
        self.assertTrue(out["transient"])
        self.assertEqual(out["old_price"], "139.99")
        self.assertTrue(out["error"].startswith("price_verify_failed:"))

    def test_pending_failure_but_actual_same_is_verified_success(self):
        out, put, pub, gi, cur = self.run_price(149.99, db_row=("219.99", PENDING_25019))
        self.assertEqual(out, {"success": True, "sku": "z738711774", "unchanged": True, "price_verified": True})
        put.assert_not_called()
        pub.assert_not_called()
        upd = [c for c in cur.execute.call_args_list if "UPDATE" in c[0][0]]
        self.assertEqual(len(upd), 1)
        self.assertEqual(upd[0][0][1], ("149.99", "z738711774", "谷川④"))

    def test_db_price_equal_but_pending_error_is_verified_by_getitem(self):
        out, put, _, gi, _ = self.run_price(149.99, db_row=("149.99", PENDING_25019))
        gi.assert_called_once()
        self.assertTrue(out["success"])
        put.assert_not_called()

    def test_untrusted_cases_use_getitem(self):
        # DB の価格が違う・行が無い・listing_id が違う・DB を読めない → GetItem（offer の listing_id）で確かめる。
        # 実価格が違うので通常の PUT へ進む
        for kw in ({"db_row": ("219.99", None)}, {"db_row": None}, {"offer_listing_id": "L2"},
                   {"db_error": RuntimeError("timeout")}):
            out, put, _, gi, _ = self.run_price(
                149.99, getitem={"ok": True, "ended": False, "listing_status": "Active", "current_price": "219.99"}, **kw)
            gi.assert_called_once_with("谷川④", kw.get("offer_listing_id", "L1"))
            self.assertTrue(put.called, kw)
            self.assertFalse(out["success"], kw)
            self.assertNotIn("same_price", out, kw)

    def test_getitem_failure_or_not_active_is_not_success(self):
        for st, prefix in (({"ok": False, "ended": False, "rate_limited": True, "error": "getitem_rate_limited(skip)"},
                            "price_unchanged_unverified:"),
                           ({"ok": True, "ended": True, "listing_status": "Completed", "current_price": "149.99"},
                            "price_unchanged_not_active:"),
                           ({"ok": True, "ended": True, "listing_status": "RemovedByEbay", "current_price": ""},
                            "price_unchanged_not_active:"),
                           ({"ok": True, "ended": True, "listing_status": "Completed", "current_price": "219.99"},
                            "price_unchanged_not_active:"),
                           # 出品中だが実価格を読めない（実価格不明）→ 書き込まない
                           ({"ok": True, "ended": False, "listing_status": "Active", "current_price": ""},
                            "price_unchanged_unverified:"),
                           ({"ok": True, "ended": False, "listing_status": "Active", "current_price": "abc"},
                            "price_unchanged_unverified:")):
            out, put, pub, _, cur = self.run_price(149.99, db_row=("219.99", PENDING_25019), getitem=st)
            self.assertFalse(out["success"])
            self.assertTrue(out["same_price"])
            self.assertNotIn("transient", out)
            self.assertTrue(out["error"].startswith(prefix), out["error"])
            put.assert_not_called()
            pub.assert_not_called()
            self.assertFalse(any("UPDATE" in c[0][0] for c in cur.execute.call_args_list))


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
