# -*- coding: utf-8 -*-
"""
値上げ失敗のうち eBay 側のシステム障害と明確に判断できるものは初回メールを送らず、
最初の失敗から3時間以上たっても失敗した時に1通だけ送る（2026-11-23）。
モックのみ。eBay・DB には接続しない（ops_stats.count もモックにし、終了時の本番 DB への書き込みを起こさない）。

実行: python -m unittest apps.tests.test_price_up_outage_notify -v
"""

import contextlib
import io
import unittest
from datetime import datetime, timedelta
from unittest import mock

from apps.adapters import mercari_item_status as mis

OUTAGE = mis.PRICE_UP_OUTAGE_CATEGORY


class FakeCursor:
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params):
        if sql.lstrip().upper().startswith("SELECT"):
            self.row = self.db["row"]
        else:
            self.db["updates"].append(params)
            self.db["row"] = (params[0], params[1])

    def fetchone(self):
        return self.row


class FakeConn:
    def __init__(self, row):
        self.db = {"row": row, "updates": []}

    def cursor(self):
        return FakeCursor(self.db)

    def commit(self):
        pass


def pending(tag, hours_ago):
    return (f"{mis.PRICE_PENDING_PREFIX}[{tag}]:getoffers_http_500:25001:x", datetime.now() - timedelta(hours=hours_ago))


class IsEbaySystemErrorTest(unittest.TestCase):
    def test_clear_system_errors(self):
        for e in ("getoffers_http_500:25001:A system error has occurred.",
                  "getoffers_http_503:None:None",
                  "getoffers_request_error:ReadTimeout",
                  "inventory_put_error_25001:A system error has occurred.",
                  "publish_error_25001:A system error has occurred.",
                  "inventory_put_error_25002:System error. Unable to process your request.",
                  "publish_error_25002:System error. Unable to process your request.",
                  "inventory_put_failed",
                  "publish_failed",
                  "get_token_failed:http_500:server_error",
                  "get_token_failed:http_429:",
                  "get_token_failed:request_error:ConnectionError"):
            self.assertTrue(mis._is_ebay_system_error(e), e)

    def test_not_clear_errors_keep_notification(self):
        for e in ("getoffers_http_429:None:Too many",
                  "getoffers_http_401:1001:Invalid access token",
                  "offer_get_failed",
                  "offer_not_found_but_listing_active:getoffers_http_200:offers=0 total=0",
                  "offer_not_found_getitem_failed:getoffers_http_404:x getitem=518",
                  "price_verify_failed:listing_id=1 expected=139.99 actual=129.99 status=Active",
                  "inventory_put_error_25604:Availability not found",
                  "inventory_put_error_25713:Offer is not available",
                  "inventory_put_error_25002:A user error has occurred. identical items from the same seller",
                  "inventory_put_error_25002:You've reached the amount you can list",
                  "inventory_put_failed / eBayの出品終了を確認できずDB削除なし",
                  "get_token_failed:http_400:invalid_grant",
                  "get_token_failed",
                  "exception",
                  None):
            self.assertFalse(mis._is_ebay_system_error(e), e)


class RecordPendingTest(unittest.TestCase):
    def record(self, row, category=OUTAGE):
        conn = FakeConn(row)
        with mock.patch.object(mis, "send_mail") as mail, contextlib.redirect_stdout(io.StringIO()):
            mis._record_price_update_pending(conn, "BUZZ②", "L1", "SKU1", "getoffers_http_500:25001:x",
                                             category=category, mail_info="")
        return mail, conn.db

    def test_first_failure_no_mail(self):
        mail, db = self.record((None, None))
        mail.assert_not_called()
        self.assertTrue(db["updates"][0][0].startswith(f"{mis.PRICE_PENDING_PREFIX}[未通知:{OUTAGE}]"))

    def test_retry_within_3h_no_mail_and_keeps_first_at(self):
        row = pending(f"未通知:{OUTAGE}", 2.5)
        mail, db = self.record(row)
        mail.assert_not_called()
        self.assertEqual(db["updates"][0][1], row[1])

    def test_retry_after_3h_one_mail_then_silent(self):
        mail, db = self.record(pending(f"未通知:{OUTAGE}", 3.1))
        mail.assert_called_once()
        self.assertIn(OUTAGE, mail.call_args[0][0])
        self.assertTrue(db["updates"][0][0].startswith(f"{mis.PRICE_PENDING_PREFIX}[通知済:{OUTAGE}]"))
        mail2, _ = self.record(pending(f"通知済:{OUTAGE}", 10))
        mail2.assert_not_called()

    def test_already_notified_as_price_up_not_resent(self):
        for tag in ("通知済:値上げ・一時的な障害", "通知済:値上げ・要確認", "通知済:旧形式"):
            mail, _ = self.record(pending(tag, 5))
            mail.assert_not_called()

    def test_other_categories_unchanged(self):
        mail, _ = self.record((None, None), category="値上げ・一時的な障害")
        mail.assert_called_once()
        mail, _ = self.record((None, None), category="値上げ・要確認")
        mail.assert_called_once()
        mail, _ = self.record((None, None), category="値下げ")
        mail.assert_not_called()
        mail, _ = self.record(pending("未通知:値下げ", 5), category="値下げ")
        mail.assert_not_called()
        # 値下げは何時間続いても通知しない（2026-12-01）
        mail, _ = self.record(pending("未通知:値下げ", 6.1), category="値下げ")
        mail.assert_not_called()
        mail, _ = self.record(pending("未通知:値下げ", 72), category="値下げ")
        mail.assert_not_called()
        # 値下げのポリシーの疑い（25019）は従来どおり6時間後に1回だけ
        pol = mis.PRICE_DOWN_POLICY_CATEGORY
        mail, _ = self.record((None, None), category=pol)
        mail.assert_not_called()
        mail, _ = self.record(pending(f"未通知:{pol}", 5), category=pol)
        mail.assert_not_called()
        mail, _ = self.record(pending("未通知:値下げ", 6.1), category=pol)   # 旧形式の分類から続く場合も
        mail.assert_called_once()
        mail, _ = self.record(pending(f"通知済:{pol}", 30), category=pol)
        mail.assert_not_called()


class HandleCategoryTest(unittest.TestCase):
    def run_handle(self, resp, usd=139.99):
        conn = mock.MagicMock()
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=("L1", "BUZZ②")), \
                mock.patch.object(mis, "update_ebay_price_rest", return_value=resp) as upd, \
                mock.patch.object(mis, "_record_price_update_pending") as rec, \
                mock.patch.object(mis, "_delete_listing_after_price_failure") as delete, \
                mock.patch.object(mis, "mark_listing_deleted_if_ended", return_value=False), \
                mock.patch.object(mis, "_get_listing_start_price", return_value=mis.Decimal("129.99")), \
                mock.patch.object(mis.ops_stats, "count"), \
                mock.patch.object(mis, "send_mail") as mail, \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                mis.handle_listing_price_update(conn, "SKU1", "メルカリ", usd)
        delete.assert_not_called()
        mail.assert_not_called()
        return rec.call_args.kwargs["category"], upd.call_count

    def test_getoffers_500_is_outage_and_retries_unchanged(self):
        resp = {"success": False, "error": "getoffers_http_500:25001:A system error has occurred.", "transient": True}
        category, calls = self.run_handle(resp)
        self.assertEqual(category, OUTAGE)
        self.assertEqual(calls, 4)   # その場の再試行（0・2・6・15秒）は変わらない

    def test_put_25001_is_outage(self):
        resp = {"success": False, "error": "inventory_put_error_25001:A system error has occurred.",
                "transient": True, "old_price": "129.99"}
        self.assertEqual(self.run_handle(resp)[0], OUTAGE)

    def test_unclear_transient_keeps_immediate_category(self):
        for err in ("offer_get_failed", "price_verify_failed:listing_id=L1 expected=139.99 actual=129.99",
                    "offer_not_found_but_listing_active:getoffers_http_200:offers=0",
                    "inventory_put_error_25713:Offer is not available", "getoffers_http_429:None:x"):
            resp = {"success": False, "error": err, "transient": True, "old_price": "129.99"}
            self.assertEqual(self.run_handle(resp)[0], "値上げ・一時的な障害", err)

    def test_non_transient_keeps_requires_check(self):
        resp = {"success": False, "error": "inventory_put_error_25019:policy", "old_price": "129.99"}
        self.assertEqual(self.run_handle(resp)[0], "値上げ・要確認")

    def test_price_down_outage_stays_price_down(self):
        resp = {"success": False, "error": "getoffers_http_500:25001:x", "transient": True, "old_price": "149.99"}
        self.assertEqual(self.run_handle(resp)[0], "値下げ")

    def test_price_down_25019_is_policy_category(self):
        resp = {"success": False, "old_price": "149.99",
                "error": "inventory_put_error_25019:Cannot revise listing. ... may be in violation of eBay policy."}
        self.assertEqual(self.run_handle(resp)[0], mis.PRICE_DOWN_POLICY_CATEGORY)
        # 25019 以外の個別エラーの値下げは通常の値下げ（通知しない）
        resp = {"success": False, "old_price": "149.99", "error": "inventory_put_error_25002:A user error has occurred."}
        self.assertEqual(self.run_handle(resp)[0], "値下げ")

    def test_token_server_error_is_outage(self):
        # トークンサーバーの 500 は eBay 障害（値上げでも3時間後まで通知しない）。invalid_grant は従来どおり要確認
        resp = {"success": False, "error": "get_token_failed:http_500:server_error", "transient": True}
        category, calls = self.run_handle(resp)
        self.assertEqual(category, OUTAGE)
        self.assertEqual(calls, 4)   # 一時的な失敗としてその場で再試行する
        resp = {"success": False, "error": "get_token_failed:http_400:invalid_grant"}
        self.assertEqual(self.run_handle(resp)[0], "値上げ・要確認")


class SamePriceTest(unittest.TestCase):
    """offer が同額の時は PUT/publish を送らず、通知しない。実価格を確かめられない時は失敗の記録を残す（2026-12-07）。"""
    SAME = mis.PRICE_SAME_CATEGORY
    PREV = (f"{mis.PRICE_PENDING_PREFIX}[通知済:値下げ・ポリシーの疑い]:inventory_put_error_25019:x / PI_EC_FCCID_Miscat",
            datetime(2026, 12, 4, 22, 14, 16))

    def run_handle(self, resp, usd=149.99, start_price="219.99"):
        conn = mock.MagicMock()
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=("137984047141", "谷川④")), \
                mock.patch.object(mis, "update_ebay_price_rest", return_value=dict(resp)) as upd, \
                mock.patch.object(mis, "_record_price_update_pending") as rec, \
                mock.patch.object(mis, "_clear_price_update_pending") as clear, \
                mock.patch.object(mis, "_delete_listing_after_price_failure") as delete, \
                mock.patch.object(mis, "_get_listing_start_price", return_value=mis.Decimal(start_price)), \
                mock.patch.object(mis.policy_event, "record") as pol, \
                mock.patch.object(mis.ops_stats, "count"), \
                mock.patch.object(mis, "send_mail") as mail, \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()):
            raised = False
            try:
                mis.handle_listing_price_update(conn, "z738711774", "ＰａｙＰａｙフリマ", usd)
            except RuntimeError:
                raised = True
        delete.assert_not_called()
        mail.assert_not_called()
        return dict(upd=upd, rec=rec, clear=clear, pol=pol, raised=raised)

    def test_unchanged_success_clears_and_does_not_raise(self):
        for verified in (False, True):
            r = self.run_handle({"success": True, "sku": "z738711774", "unchanged": True, "price_verified": verified})
            self.assertFalse(r["raised"])          # 呼び出し元は vendor_item の価格・状態を更新する
            r["clear"].assert_called_once()
            r["rec"].assert_not_called()
            self.assertEqual(r["upd"].call_count, 1)

    def test_unverified_same_price_is_pending_without_mail(self):
        resp = {"success": False, "same_price": True, "old_price": "149.99",
                "error": "price_unchanged_unverified:listing_id=137984047141 offer=149.99 getitem_error=getitem_rate_limited(skip)"}
        r = self.run_handle(resp)
        self.assertTrue(r["raised"])               # 成功にしない（vendor_item.price を更新せず次回に再試行）
        self.assertEqual(r["upd"].call_count, 1)   # 一時的扱いでないのでその場で繰り返さない
        r["clear"].assert_not_called()
        r["pol"].assert_not_called()
        self.assertEqual(r["rec"].call_args.kwargs["category"], self.SAME)
        self.assertIn("（同額）", r["rec"].call_args.kwargs["mail_info"])

    def test_offer_same_actual_differs_put_25019_is_policy_down(self):
        # offer だけ同額で実価格 219.99 と確かめられ通常の PUT へ進み 25019 → 従来の値下げ・ポリシーの疑い（同額扱いにしない）
        resp = {"success": False, "old_price": "219.99",
                "error": "inventory_put_error_25019:Cannot revise listing. / PI_EC_FCCID_Miscat"}
        r = self.run_handle(resp)
        self.assertTrue(r["raised"])
        self.assertEqual(r["rec"].call_args.kwargs["category"], mis.PRICE_DOWN_POLICY_CATEGORY)
        self.assertIn("（値下げ）", r["rec"].call_args.kwargs["mail_info"])
        self.assertIn("旧価格(USD): 219.99", r["rec"].call_args.kwargs["mail_info"])
        r["pol"].assert_called_once()

    def test_record_keeps_previous_failure(self):
        conn = FakeConn(self.PREV)
        with mock.patch.object(mis, "send_mail") as mail, contextlib.redirect_stdout(io.StringIO()):
            mis._record_price_update_pending(conn, "谷川④", "137984047141", "z738711774",
                                             "price_unchanged_unverified:x", category=self.SAME, mail_info="")
        mail.assert_not_called()
        self.assertEqual(conn.db["updates"], [])   # 25019 の記録・初回時刻・通知状態をそのまま残す
        self.assertEqual(conn.db["row"], self.PREV)

    def test_record_new_without_mail(self):
        conn = FakeConn((None, None))
        with mock.patch.object(mis, "send_mail") as mail, contextlib.redirect_stdout(io.StringIO()):
            mis._record_price_update_pending(conn, "谷川④", "L1", "S1", "price_unchanged_unverified:x",
                                             category=self.SAME, mail_info="")
        mail.assert_not_called()
        self.assertTrue(conn.db["updates"][0][0].startswith(f"{mis.PRICE_PENDING_PREFIX}[未通知:{self.SAME}]"))

    def test_price_up_down_labels_kept(self):
        err = "inventory_put_error_25019:Cannot revise listing."
        r = self.run_handle({"success": False, "old_price": "219.99", "error": err})
        self.assertEqual(r["rec"].call_args.kwargs["category"], mis.PRICE_DOWN_POLICY_CATEGORY)
        self.assertIn("（値下げ）", r["rec"].call_args.kwargs["mail_info"])
        r = self.run_handle({"success": False, "old_price": "139.99", "error": err})
        self.assertEqual(r["rec"].call_args.kwargs["category"], "値上げ・要確認")
        self.assertIn("（値上げ）", r["rec"].call_args.kwargs["mail_info"])
        # offer 価格が取れず DB の価格と同額の場合は「同額」と表示する（分類は従来どおり）
        r = self.run_handle({"success": False, "error": err}, start_price="149.99")
        self.assertIn("（同額）", r["rec"].call_args.kwargs["mail_info"])


class DuplicateEndedNoMailTest(unittest.TestCase):
    """重複出品(25002 identical item)で終了・GetItem確認・DB反映まで成功したら通知しない（2026-11-24）。"""
    DUP = {"success": False, "duplicate_listing": True, "old_price": "129.99",
           "error": "inventory_put_error_25002:A user error has occurred. identical items from the same seller"}

    def run_handle(self, resp, deleted, usd=139.99):
        conn = mock.MagicMock()
        out = io.StringIO()
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=("L1", "貴文")), \
                mock.patch.object(mis, "update_ebay_price_rest", return_value=dict(resp)) as upd, \
                mock.patch.object(mis, "_record_price_update_pending") as rec, \
                mock.patch.object(mis, "_delete_listing_after_price_failure", return_value=deleted) as delete, \
                mock.patch.object(mis.ops_stats, "count") as stats, \
                mock.patch.object(mis, "send_mail") as mail, \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(out):
            raised = False
            try:
                mis.handle_listing_price_update(conn, "SKU1", "メルカリ", usd)
            except RuntimeError:
                raised = True
        return dict(upd=upd, rec=rec, delete=delete, stats=stats, mail=mail, raised=raised, log=out.getvalue())

    def test_duplicate_ended_ok_no_mail_but_log_and_stats(self):
        for usd in (139.99, 119.99):   # 値上げ・値下げとも
            r = self.run_handle(self.DUP, True, usd)
            r["mail"].assert_not_called()
            r["rec"].assert_not_called()
            self.assertFalse(r["raised"])
            r["delete"].assert_called_once_with("貴文", "SKU1", self.DUP["error"], "価格更新失敗")
            self.assertEqual(r["upd"].call_count, 1)       # 個別エラーのため再試行しない（従来どおり）
            self.assertIn("[PRICE_FAIL_ENDED] reason=重複出品", r["log"])
            self.assertEqual(r["stats"].call_args.args[:3], ("価格更新", "メルカリ", "失敗"))

    def test_duplicate_end_not_confirmed_still_notifies(self):
        r = self.run_handle(self.DUP, False)
        self.assertTrue(r["raised"])
        r["mail"].assert_not_called()   # 通知は _record_price_update_pending（出品終了未確認）が送る
        self.assertEqual(r["rec"].call_args.kwargs["category"], "出品終了未確認")
        self.assertIn("重複出品", r["rec"].call_args.kwargs["mail_info"])

    def test_limit_and_policy_removed_ended_ok_no_mail(self):
        # 販売上限・eBayポリシー削除(25097)も、終了・GetItem確認・DB反映まで成功したら通知しない（2026-12-01）
        limit = {"success": False, "selling_limit": True, "old_price": "129.99",
                 "error": "inventory_put_error_25002:You've reached the amount you can list"}
        space = {"resp": dict(limit), "ended": ["237163865916"], "attempts": 2, "waited_sec": 30, "note": "候補なし"}
        with mock.patch("apps.publish.make_listing_space.free_listing_space_for_price_up", return_value=space):
            r = self.run_handle(limit, True)
        r["mail"].assert_not_called()
        r["rec"].assert_not_called()
        self.assertFalse(r["raised"])
        self.assertIn("[PRICE_FAIL_ENDED] reason=販売上限", r["log"])
        self.assertIn("販売上限対応: 古い出品(watchers=0)を1件終了", r["log"])
        ip = {"success": False, "db_deleted": True, "end_reason": "eBayポリシー削除", "old_price": "129.99",
              "error": "inventory_put_error_25097:This listing has been removed for violating x policy."}
        r = self.run_handle(ip, True)
        r["mail"].assert_not_called()
        self.assertIn("[PRICE_FAIL_ENDED] reason=eBayポリシー削除", r["log"])

    def test_limit_end_not_confirmed_still_notifies(self):
        limit = {"success": False, "selling_limit": True, "old_price": "129.99",
                 "error": "inventory_put_error_25002:You've reached the amount you can list"}
        space = {"resp": dict(limit), "ended": [], "attempts": 0, "waited_sec": 0, "note": "候補なし"}
        with mock.patch("apps.publish.make_listing_space.free_listing_space_for_price_up", return_value=space):
            r = self.run_handle(limit, False)
        self.assertTrue(r["raised"])
        self.assertEqual(r["rec"].call_args.kwargs["category"], "出品終了未確認")

    def test_policy_removed_ng_flag_failed_mails(self):
        # 終了・DB反映はできたが出品不可にできなかった → 要確認メール
        ip = {"success": False, "db_deleted": True, "end_reason": "eBayポリシー削除", "old_price": "129.99",
              "error": "inventory_put_error_25097:x", "ng_flag_error": "OperationalError: timeout"}
        r = self.run_handle(ip, True)
        r["mail"].assert_called_once()
        self.assertIn("出品不可にできませんでした", r["mail"].call_args.args[0])
        self.assertIn("OperationalError: timeout", r["mail"].call_args.args[1])


if __name__ == "__main__":
    unittest.main()
