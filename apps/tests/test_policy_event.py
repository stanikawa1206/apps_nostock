# -*- coding: utf-8 -*-
"""
ポリシー履歴 trx.policy_event（apps/common/policy_event.py。2026-12-01）のテスト。

DB を使うテストは、同じ SQL Server に専用DB nostock_test_policy を作って使い、最後に削除する（本番DBには触れない）。
eBay には接続しない（呼び出し元の組み込みはモック）。

実行: python -m unittest apps.tests.test_policy_event -v
"""
import contextlib
import io
import os
import threading
import unittest
from unittest import mock

from apps.common import policy_event as pe
from apps.common.utils import get_sql_server_connection

TEST_DB = "nostock_test_policy"

SETUP_SQL = """
IF SCHEMA_ID('trx') IS NULL EXEC('CREATE SCHEMA trx');
IF OBJECT_ID('trx.vendor_item') IS NULL
    CREATE TABLE trx.vendor_item (vendor_name NVARCHAR(100), vendor_item_id NVARCHAR(200), preset NVARCHAR(200),
                                  title_en NVARCHAR(510));
IF OBJECT_ID('trx.listings') IS NULL
    CREATE TABLE trx.listings (listing_id NVARCHAR(128), account NVARCHAR(100), start_time DATETIME,
                               vendor_item_id NVARCHAR(200), vendor_name NVARCHAR(100), is_deleted BIT,
                               deleted_at DATETIME2, delete_reason NVARCHAR(510), error_message VARCHAR(1000));
"""

MSG_25019 = ("inventory_put_error_25019:Cannot revise listing. The title and/or description may contain improper "
             "words, or the listing or seller may be in violation of eBay policy. / like new is not allowed / LP_KWS_LikeNew")


class DbTestBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._env = mock.patch.dict(os.environ, {"DB_NAME": "master", "OPS_STATS_DISABLED": "0"})
        cls._env.start()
        c = get_sql_server_connection()
        c.autocommit = True
        c.cursor().execute(f"IF DB_ID('{TEST_DB}') IS NULL CREATE DATABASE {TEST_DB}")
        c.close()
        os.environ["DB_NAME"] = TEST_DB
        c = get_sql_server_connection()
        cur = c.cursor()
        cur.execute("SELECT DB_NAME()")
        assert cur.fetchone()[0] == TEST_DB  # 本番DBで実行しないことの確認
        cur.execute(SETUP_SQL)
        cur.execute(pe.CREATE_TABLE_SQL)
        c.commit()
        c.close()

    @classmethod
    def tearDownClass(cls):
        os.environ["DB_NAME"] = "master"
        c = get_sql_server_connection()
        c.autocommit = True
        c.cursor().execute(f"IF DB_ID('{TEST_DB}') IS NOT NULL BEGIN "
                           f"ALTER DATABASE {TEST_DB} SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE {TEST_DB}; END")
        c.close()
        cls._env.stop()

    def setUp(self):
        self.conn = get_sql_server_connection()
        self.cur = self.conn.cursor()
        self.cur.execute("SELECT DB_NAME()")
        self.assertEqual(self.cur.fetchone()[0], TEST_DB)
        self.cur.execute("DELETE FROM trx.policy_event; DELETE FROM trx.vendor_item; DELETE FROM trx.listings;")
        self.conn.commit()
        self._out = contextlib.redirect_stdout(io.StringIO())
        self._out.__enter__()

    def tearDown(self):
        self._out.__exit__(None, None, None)
        self.conn.close()

    def rows(self, where="1=1"):
        self.cur.execute(f"SELECT category, judgement, account, vendor_item_id, listing_id, error_code, rule_name, "
                         f"result, occurrences, resolved_at, preset, title_en, vendor_name FROM trx.policy_event "
                         f"WHERE {where} ORDER BY event_id")
        return self.cur.fetchall()

    def price(self, sku="S1", lid="L1", acct="谷川④", msg=MSG_25019):
        pe.record(pe.CATEGORY_PRICE, acct, sku, "25019", msg, result=pe.RESULT_PRICE_PENDING,
                  vendor_name="ヤフオク", listing_id=lid)


class RecordTest(DbTestBase):
    def test_retries_are_one_event(self):
        for _ in range(3):
            self.price()
        r = self.rows()
        self.assertEqual(len(r), 1)
        self.assertEqual(r[0].occurrences, 3)
        self.assertEqual(r[0].judgement, pe.JUDGE_SUSPECTED)
        self.assertEqual(r[0].rule_name, "LP_KWS_LikeNew")
        self.assertIsNone(r[0].resolved_at)

    def test_recurrence_after_resolution_is_new_event(self):
        self.price()
        self.assertEqual(pe.resolve_price_ok("谷川④", "L1"), 1)
        self.price()
        r = self.rows()
        self.assertEqual(len(r), 2)
        self.assertEqual(r[0].judgement, pe.JUDGE_TRANSIENT)      # 通った違反の疑いは一時的に付け替え
        self.assertEqual(r[0].result, pe.RESULT_PRICE_OK)
        self.assertIsNotNone(r[0].resolved_at)
        self.assertIsNone(r[1].resolved_at)
        self.assertEqual(r[1].occurrences, 1)

    def test_other_listing_or_account_is_separate(self):
        self.price(lid="L1")
        self.price(lid="L2")
        self.price(lid="L1", acct="BUZZ")
        self.assertEqual(len(self.rows()), 3)

    def test_new_listing_without_listing_id_dedupes(self):
        for _ in range(2):
            pe.record(pe.CATEGORY_PUBLISH, "BUZZ", "S9", "25019", "25019: x / restricted your ability to list",
                      result=pe.RESULT_PUBLISH_FAILED, vendor_name="メルカリ")
        pe.record(pe.CATEGORY_PUBLISH, "BUZZ", "S10", "25019", "25019: Tutorial_Block_7D_NR",
                  result=pe.RESULT_ACCOUNT_BLOCKED, vendor_name="メルカリ", judgement=pe.JUDGE_ACCOUNT)
        r = self.rows()
        self.assertEqual(len(r), 1)       # アカウント制限は商品が違ってもアカウントごとに1件
        self.assertEqual(r[0].occurrences, 3)
        self.assertEqual(r[0].judgement, pe.JUDGE_ACCOUNT)
        self.assertEqual(r[0].vendor_item_id, pe.ACCOUNT_LEVEL_SKU)
        self.cur.execute("SELECT error_message FROM trx.policy_event")
        self.assertTrue(self.cur.fetchone()[0].startswith("SKU=S10 / "))
        pe.record(pe.CATEGORY_PUBLISH, "谷川④", "S11", "25019", "25019: Tutorial_Block_7D_NR",
                  result=pe.RESULT_ACCOUNT_BLOCKED, judgement=pe.JUDGE_ACCOUNT)
        self.assertEqual(len(self.rows()), 2)   # 別のアカウントは別の1件

    def test_resolve_immediately_then_again_is_new(self):
        for _ in range(2):
            pe.record(pe.CATEGORY_PUBLISH, "BUZZ", "S9", "25019", "25019: x", result=pe.RESULT_POLICY_NG,
                      vendor_name="メルカリ", resolve=True)
        r = self.rows()
        self.assertEqual(len(r), 2)
        self.assertTrue(all(x.resolved_at is not None for x in r))

    def test_preset_and_title_from_vendor_item(self):
        self.cur.execute("INSERT INTO trx.vendor_item VALUES (N'ヤフオク', N'S1', N'シャオミ腕時計Y', N'Xiaomi Watch')")
        self.conn.commit()
        self.price()
        r = self.rows()[0]
        self.assertEqual((r.preset, r.title_en), ("シャオミ腕時計Y", "Xiaomi Watch"))

    def test_given_preset_and_title_are_used(self):
        pe.record(pe.CATEGORY_PUBLISH, "BUZZ", "S9", "25019", "25019: x", result=pe.RESULT_POLICY_NG,
                  vendor_name="メルカリ", preset="P", title_en="T", resolve=True)
        r = self.rows()[0]
        self.assertEqual((r.preset, r.title_en), ("P", "T"))

    def test_concurrent_registration_from_many_pcs_is_one_row(self):
        n = 8
        barrier = threading.Barrier(n)
        errors = []

        def worker():
            try:
                barrier.wait()
                self.price()
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        r = self.rows()
        self.assertEqual(len(r), 1)
        self.assertEqual(r[0].occurrences, n)

    def test_unique_index_blocks_duplicate_open_rows(self):
        self.price()
        with self.assertRaises(Exception):
            self.cur.execute("INSERT INTO trx.policy_event (category, judgement, account, vendor_item_id, listing_id, "
                             "error_code, first_at, last_at) VALUES (N'価格更新', N'不明', N'谷川④', N'S1', N'L1', "
                             "N'25019', SYSDATETIME(), SYSDATETIME())")
        self.conn.rollback()

    def test_failure_is_logged_not_raised(self):
        out = io.StringIO()
        with mock.patch.object(pe, "get_sql_server_connection", side_effect=RuntimeError("db down")), \
                contextlib.redirect_stdout(out):
            pe.record(pe.CATEGORY_PRICE, "A", "S", "25019", "x", result="r")
            self.assertEqual(pe.resolve_price_ok("A", "L"), 0)
        self.assertIn("履歴の記録に失敗", out.getvalue())

    def test_set_result_updates_latest(self):
        pe.record(pe.CATEGORY_REMOVED, "A", "S", "25097", "x", result=pe.RESULT_REMOVED, listing_id="L",
                  judgement=pe.JUDGE_CONFIRMED, resolve=True)
        pe.set_result(pe.CATEGORY_REMOVED, "A", "S", "出品不可にできず")
        self.assertEqual(self.rows()[0].result, "出品不可にできず")


class NightlyTest(DbTestBase):
    def listing(self, lid, acct="谷川④", sku="S1", deleted=0, reason=None, err=None, start="2026-12-01 10:00"):
        self.cur.execute("INSERT INTO trx.listings (listing_id, account, start_time, vendor_item_id, vendor_name, "
                         "is_deleted, deleted_at, delete_reason, error_message) VALUES (?,?,?,?,N'ヤフオク',?,"
                         "CASE WHEN ?=1 THEN '2026-11-30 12:00' END,?,?)",
                         (lid, acct, start, sku, deleted, deleted, reason, err))
        self.conn.commit()

    def nightly(self):
        return pe.resolve_and_purge(self.conn, log=lambda *_: None)

    def test_ended_listing_resolves_price_event(self):
        self.price()
        self.listing("L1", deleted=1, reason="特別")
        out = self.nightly()
        self.assertEqual(out["価格更新・出品終了"], 1)
        r = self.rows()[0]
        self.assertEqual(r.result, "出品終了（特別）")
        self.assertEqual(str(r.resolved_at), "2026-11-30 12:00:00")
        self.assertEqual(r.judgement, pe.JUDGE_SUSPECTED)       # 終了だけでは判定を変えない

    def test_cleared_error_resolves_as_transient(self):
        self.price()
        self.listing("L1", err=None)
        self.nightly()
        r = self.rows()[0]
        self.assertEqual(r.judgement, pe.JUDGE_TRANSIENT)
        self.assertIsNotNone(r.resolved_at)

    def test_still_failing_stays_open(self):
        self.price()
        self.listing("L1", err="価格更新失敗(再試行待ち)[未通知:値下げ]:" + MSG_25019)
        self.nightly()
        self.assertIsNone(self.rows()[0].resolved_at)

    def test_account_restriction_resolved_when_account_lists_again(self):
        pe.record(pe.CATEGORY_PUBLISH, "BUZZ", "S9", "25019", "25019: Tutorial_Block_7D_NR",
                  result=pe.RESULT_ACCOUNT_BLOCKED, vendor_name="メルカリ", judgement=pe.JUDGE_ACCOUNT)
        self.listing("X1", acct="BUZZ", sku="OTHER", start="2000-01-01")  # 制限より前の出品では解消しない
        self.nightly()
        self.assertIsNone(self.rows()[0].resolved_at)
        self.listing("X2", acct="BUZZ", sku="OTHER", start="2099-01-01")
        self.nightly()
        r = self.rows()[0]
        self.assertIsNotNone(r.resolved_at)
        self.assertIn("解消", r.result)

    def test_purge_keeps_open_and_recent(self):
        for i in range(3):
            self.price(sku=f"S{i}", lid=f"L{i}")
        self.cur.execute("UPDATE trx.policy_event SET first_at='2025-01-01', last_at='2025-01-01', "
                         "resolved_at=DATEADD(DAY, -401, SYSDATETIME()) WHERE vendor_item_id='S0'")
        self.cur.execute("UPDATE trx.policy_event SET resolved_at=DATEADD(DAY, -399, SYSDATETIME()) "
                         "WHERE vendor_item_id='S1'")
        self.cur.execute("UPDATE trx.policy_event SET first_at='2024-01-01', last_at='2024-01-01' "
                         "WHERE vendor_item_id='S2'")  # 継続中（2年前から）
        self.conn.commit()
        for i in range(3):
            self.listing(f"L{i}", sku=f"S{i}", err="価格更新失敗(再試行待ち):" + MSG_25019)
        out = self.nightly()
        self.assertEqual(out["削除"], 1)
        self.assertEqual(sorted(r.vendor_item_id for r in self.rows()), ["S1", "S2"])


class JudgeTest(unittest.TestCase):
    def test_judge(self):
        self.assertEqual(pe.judge("25019", "x"), pe.JUDGE_SUSPECTED)
        self.assertEqual(pe.judge("25019", "eBay has restricted your ability to list"), pe.JUDGE_ACCOUNT)
        self.assertEqual(pe.judge("25019", "Tutorial_Block_7D_NR"), pe.JUDGE_ACCOUNT)
        self.assertEqual(pe.judge("25097", "x"), pe.JUDGE_CONFIRMED)
        self.assertEqual(pe.judge("javascript", "x"), pe.JUDGE_CONFIRMED)
        self.assertEqual(pe.judge("12345", "x"), pe.JUDGE_UNKNOWN)

    def test_rule_names(self):
        self.assertEqual(pe.rule_names("a / PI_APW_AnimalProduct_General / 1211378 / LP_KWS_LikeNew"),
                         "PI_APW_AnimalProduct_General, LP_KWS_LikeNew")
        self.assertEqual(pe.rule_names("Tutorial_Block_7D_NR"), "Tutorial_Block_7D_NR")
        self.assertIsNone(pe.rule_names("Cannot revise listing."))

    def test_disabled_in_tests_does_not_connect(self):
        with mock.patch.object(pe, "get_sql_server_connection") as c:
            pe.record(pe.CATEGORY_PRICE, "A", "S", "25019", "x", result="r")
            pe.resolve_price_ok("A", "L")
        c.assert_not_called()


class HookTest(unittest.TestCase):
    """呼び出し元への組み込み（記録の呼び出しだけ確かめる。処理・通知はほかのテストで確認済み）"""

    def test_publish_records_policy_ng_resolved(self):
        from apps.publish import publish_ebay as pub
        from apps.adapters.ebay_api import ApiHandledError
        with mock.patch.object(pub.policy_event, "record") as rec:
            pub.record_policy_event("BUZZ", "メルカリ", "S1", ApiHandledError(25019, "Cannot revise", ["LP_KWS_LikeNew"]),
                                    "ポリシーNG", preset="P", title_en="T")
        args, kw = rec.call_args
        self.assertEqual(args[:4], (pe.CATEGORY_PUBLISH, "BUZZ", "S1", "25019"))
        self.assertTrue(kw["resolve"])
        self.assertEqual(kw["result"], pe.RESULT_POLICY_NG)

    def test_publish_account_restriction_stays_open(self):
        from apps.publish import publish_ebay as pub
        from apps.adapters.ebay_api import ApiHandledError
        with mock.patch.object(pub.policy_event, "record") as rec:
            pub.record_policy_event("BUZZ", "メルカリ", "S1",
                                    ApiHandledError(25019, "Cannot revise", ["restricted your ability to list"]), None)
        kw = rec.call_args[1]
        self.assertFalse(kw["resolve"])
        self.assertEqual(kw["result"], pe.RESULT_PUBLISH_FAILED)

    def test_publish_javascript_and_other_errors(self):
        from apps.publish import publish_ebay as pub
        from apps.adapters.ebay_api import ApiHandledError
        with mock.patch.object(pub.policy_event, "record") as rec:
            pub.record_policy_event("BUZZ", "メルカリ", "S1", ApiHandledError(25002, "cannot contain javascript"),
                                    "ポリシーNG")
            self.assertEqual(rec.call_args[0][3], "javascript")
            rec.reset_mock()
            pub.record_policy_event("BUZZ", "メルカリ", "S1", ApiHandledError(25002, "other"), None)
            rec.assert_not_called()

    def test_clear_pending_resolves_only_after_25019(self):
        from apps.adapters import mercari_item_status as mis
        for msg, called in (("価格更新失敗(再試行待ち)[未通知:値下げ]:inventory_put_error_25019:x", True),
                            ("価格更新失敗(再試行待ち)[未通知:値上げ]:inventory_put_error_25001:x", False)):
            conn = mock.MagicMock()
            conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [(msg,)]
            with mock.patch.object(mis.policy_event, "resolve_price_ok") as res:
                mis._clear_price_update_pending(conn, "谷川④", "L1")
            self.assertEqual(res.called, called)

    def test_price_25019_failure_is_recorded_and_mail_unchanged(self):
        from apps.adapters import mercari_item_status as mis
        resp = {"success": False, "error": MSG_25019, "old_price": "200.00"}
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=("L1", "谷川④")), \
                mock.patch.object(mis, "update_ebay_price_rest", return_value=resp), \
                mock.patch.object(mis, "_record_price_update_pending") as pending, \
                mock.patch.object(mis.policy_event, "record") as rec, \
                mock.patch.object(mis, "send_mail") as mail, \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                mis.handle_listing_price_update(mock.MagicMock(), "S1", "ヤフオク", 150.0)
        args, kw = rec.call_args
        self.assertEqual(args[:4], (pe.CATEGORY_PRICE, "谷川④", "S1", "25019"))
        self.assertEqual(kw["listing_id"], "L1")
        self.assertEqual(pending.call_args[1]["category"], mis.PRICE_DOWN_POLICY_CATEGORY)  # 通知の分類は従来どおり
        mail.assert_not_called()

    def test_price_other_failure_not_recorded(self):
        from apps.adapters import mercari_item_status as mis
        resp = {"success": False, "error": "inventory_put_error_25001:x", "old_price": "200.00"}
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=("L1", "谷川④")), \
                mock.patch.object(mis, "update_ebay_price_rest", return_value=resp), \
                mock.patch.object(mis, "_record_price_update_pending"), \
                mock.patch.object(mis.policy_event, "record") as rec, \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                mis.handle_listing_price_update(mock.MagicMock(), "S1", "ヤフオク", 150.0)
        rec.assert_not_called()

    def run_mark(self, status, reason, rows):
        from apps.adapters import ebay_api
        conn = mock.MagicMock()
        conn.cursor.return_value.fetchall.return_value = rows
        with mock.patch.object(ebay_api, "get_listing_status", return_value=status), \
                mock.patch.object(ebay_api, "get_sql_server_connection", return_value=conn), \
                mock.patch.object(ebay_api, "log_listings_change"), \
                mock.patch.object(ebay_api.policy_event, "record") as rec, \
                mock.patch.object(ebay_api.policy_event, "resolve_price_ended") as ended, \
                contextlib.redirect_stdout(io.StringIO()):
            ok = ebay_api.mark_listing_deleted_if_ended("谷川④", "L1", "S1", reason, "inventory_put_error_25097:x")
        return ok, rec, ended

    def test_removed_by_ebay_recorded_once_as_confirmed(self):
        st = {"ended": True, "removed_by_ebay": "Counterfeit items", "error": "21920397: removed"}
        ok, rec, ended = self.run_mark(st, "eBayポリシー削除(25097)", [("L1", "ヤフオク", "S1")])
        self.assertTrue(ok)
        args, kw = rec.call_args
        self.assertEqual(args[:4], (pe.CATEGORY_REMOVED, "谷川④", "S1", "25097"))
        self.assertEqual(kw["judgement"], pe.JUDGE_CONFIRMED)
        self.assertEqual(kw["rule_name"], "Counterfeit items")
        self.assertTrue(kw["resolve"])
        ended.assert_called_once()

    def test_already_deleted_or_normal_end_not_recorded(self):
        st = {"ended": True, "removed_by_ebay": "Counterfeit items"}
        _, rec, _ = self.run_mark(st, "eBay終了確認", [])           # 既に削除済み（更新0行）
        rec.assert_not_called()
        _, rec, _ = self.run_mark({"ended": True}, "売り切れ", [("L1", "ヤフオク", "S1")])
        rec.assert_not_called()


if __name__ == "__main__":
    unittest.main()
