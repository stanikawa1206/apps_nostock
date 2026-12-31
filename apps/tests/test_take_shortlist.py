"""出品の候補再利用。DB、仕入先、eBayには接続しない。"""
import unittest
from unittest.mock import MagicMock, patch

from apps.publish import publish_ebay as pe


class ShortlistTests(unittest.TestCase):
    def setUp(self):
        self.params = ("谷川②", "谷川②", 1, "mouse", "hold", 7, 50, "mouse")
        self.key = (*self.params[:4], False)
        self.keys = '[{"src":"shop","sku":"id"}]'
        self.cols = ["vendor_item_id", "ys_left_count", "other_left_count"]
        self.cur = MagicMock()
        self.cur.description = [(col,) for col in self.cols]
        self.cur.fetchone.return_value = ("id", 0, 1)
        for p in (patch.dict(pe._shortlists, {self.key: (110, True, self.keys)}, clear=True),
                  patch.object(pe.time, "monotonic", return_value=100),
                  patch.object(pe, "_paused_candidate_sql", return_value="SET NOCOUNT ON; FROM trx.vendor_item v"),
                  patch.object(pe, "_take_with_pause", return_value=(("fresh", 1, 5), self.cols))):
            p.start()
            self.addCleanup(p.stop)

    def test_hit_rechecks_and_does_not_extend_deadline(self):
        row, key, deadline, mode = pe._take_ranked(self.cur, False, self.params)
        self.assertEqual((key, deadline, mode), (self.key, 110, "short"))
        self.assertEqual(row["vendor_item_id"], "id")
        self.assertIsNone(row["ys_left_count"])
        self.assertIsNone(row["other_left_count"])
        self.assertEqual(self.cur.execute.call_args.args[1], (self.keys, *self.params))
        self.assertNotIn(key, pe._shortlists)
        pe._take_with_pause.assert_not_called()

    def test_empty_or_locked_retries_full_before_empty(self):
        self.cur.fetchone.return_value = (None, 0, 0)
        row, _, _, mode = pe._take_ranked(self.cur, False, self.params)
        self.assertEqual((mode, row["vendor_item_id"]), ("full", "fresh"))
        pe._take_with_pause.assert_called_once()

    def test_expired(self):
        with patch.object(pe.time, "monotonic", return_value=110):
            self.assertEqual(pe._take_ranked(self.cur, False, self.params)[3], "full")
        self.cur.execute.assert_not_called()

    def test_account_group_class_host_and_pause_isolation(self):
        for i, value in enumerate(("貴文", "別設定", 0, "hp-pc")):
            args = list(self.params)
            args[i] = value
            self.assertEqual(pe._take_ranked(self.cur, False, args)[3], "full")
        self.assertEqual(pe._take_ranked(self.cur, True, self.params)[3], "full")
        self.cur.execute.assert_not_called()

    def test_unverified_function_never_uses_subset(self):
        pe._paused_candidate_sql.return_value = pe.TAKE_ONE_NO_YS_SQL
        self.assertEqual(pe._take_ranked(self.cur, False, self.params)[3], "full")
        self.cur.execute.assert_not_called()

    def test_sql_keeps_safety_checks_and_one_atomic_claim(self):
        base = pe.TAKE_ONE_NO_YS_SQL.replace("FROM dbo.fn_take_one_candidates_base(?) t",
                                            "FROM trx.vendor_item v")
        for active in (0, 1):
            sql = pe._shortlist_sql(base, active)
            self.assertIn(f"WHERE @skip_r = {active}", sql)
            self.assertIn("AND (@skip_r = 0 OR t.vendor_name <> N'ラクマ')", sql)
            self.assertIn("保留(トレカ確認)", sql)
            self.assertIn("UPDLOCK, READPAST, ROWLOCK", sql)
            self.assertIn("WHERE v.processing_at IS NULL", sql)
            self.assertEqual(sql.count("UPDATE x\n"), 1)
            self.assertIn("c.ord > r.ord", sql)
            self.assertEqual(sql.count("?"), 8)
