"""出品の候補再利用。DB、仕入先、eBayには接続しない。"""
import unittest
from unittest.mock import MagicMock, patch

from apps.publish import publish_ebay as pe


class ShortlistTests(unittest.TestCase):
    def setUp(self):
        self.params = ("谷川②", "谷川②", 1, "mouse", "hold", 7, 50, "mouse")
        self.key = (*self.params[:4], False)
        self.keys = '{"policy":{},"items":[{"src":"shop","sku":"id"}]}'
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

    def test_ys_uses_complete_validation_in_both_classes(self):
        for cls in (0, 1):
            params = (*self.params[:2], cls, *self.params[3:])
            keys = self.keys.replace("shop", "Yahoo!ショッピング")
            pe._shortlists[(*params[:4], False)] = (110, False, keys)
            with patch.object(pe, "_inline_candidate_sql", return_value="SET NOCOUNT ON; FROM trx.vendor_item v") as inline:
                self.assertEqual(pe._take_ranked(self.cur, False, params)[3], "short")
                inline.assert_called_once_with(self.cur, exclude_ys=False)
                self.assertEqual(self.cur.execute.call_args.args[1], (keys, *params))
        pe._paused_candidate_sql.assert_not_called()

    def test_pause_transition_drops_old_keys(self):
        pe._take_ranked(self.cur, True, self.params)
        self.assertNotIn(self.key, pe._shortlists)
        self.assertEqual(pe._take_ranked(self.cur, False, self.params)[3], "full")

    def test_policy_and_weights_checked_before_claim(self):
        sql = pe.TAKE_ONE_SQL
        self.assertLess(sql.index("@policy<>@expected"), sql.index("INSERT INTO @cand"))
        self.assertIn("@next_group<>(SELECT TOP(1) cg FROM @weights", sql)
        self.assertIn("@r_blocked AS blocked", sql)
        self.assertIn("ORDER BY (done+0.5)/wt,cg", sql)
        self.assertIn("JSON_QUERY(@policy) AS policy", sql)
        self.assertNotIn("r.is_collectibles=1", sql)
        self.assertEqual(pe.YS_PROBE_SQL.count("?"), 5)
        self.assertEqual(sql.count("?"), 8)

    def test_normal_listings_store_keys_only_after_commit(self):
        conn = MagicMock()
        key = (*self.params[:2], 0, "mouse", False)
        def before_commit():
            self.assertNotIn(key, pe._shortlists)
        conn.commit.side_effect = before_commit
        result = dict(next_keys=self.keys, lane_active=True, vendor_item_id="id",
                      cand_count=2, rakuma_paused_count=0)
        with patch.object(pe, "ys_publish_paused", return_value=False), patch.object(
                pe, "_take_ranked", return_value=(result, key, 120, "full")):
            pe.take_one_vendor_item(conn, "谷川②", "mouse", "谷川②", False)
        conn.commit.assert_called_once()
        self.assertEqual(pe._shortlists[key], (120, True, self.keys))

    def test_unknown_ys_definition_reverts_to_full(self):
        batch = self.keys.replace("shop", "Yahoo!ショッピング")
        pe._shortlists[self.key] = (110, True, batch)
        self.cur.fetchone.return_value = ("other definition", None)
        self.assertEqual(pe._take_ranked(self.cur, False, self.params)[3], "full")
        pe._take_with_pause.assert_called_once()


class SourcePauseTests(unittest.TestCase):
    def setUp(self):
        self.original = pe.take_one_vendor_item
        self.conn = MagicMock()
        self.acct = MagicMock(account="貴文③", preset_group="貴文③")
        self.wait = {}
        self.state = {}
        self.held = pe.SourcePaused(("メルカリ",))
        self.st = {1: dict(close=None, posted=292, target=333),
                   0: dict(close="EMPTY", posted=0, target=100)}
        for name, value in (("read_class_state", self.st), ("reserve_class_slot", ("slot", None)),
                            ("release_class_slot", None), ("set_class_close", True)):
            p = patch.object(pe.listing_class, name, return_value=value)
            p.start()
            self.addCleanup(p.stop)
        for target, name, value in ((pe, "take_one_vendor_item", self.held), (pe, "ys_publish_paused", False),
                                    (pe.sm, "search_modes", {"メルカリ": 0})):
            p = patch.object(target, name, return_value=value)
            p.start()
            self.addCleanup(p.stop)

    def pick(self, now):
        return pe.pick_next_item(self.conn, self.acct, "pc", self.wait, now=now, state=self.state)

    def test_wait_does_not_claim_or_write_empty(self):
        self.assertEqual(self.pick(0)[0], "WAIT")
        pe.listing_class.release_class_slot.assert_called_once_with(self.conn, "slot")
        self.assertEqual(self.pick(60)[0], "WAIT")
        pe.take_one_vendor_item.assert_called_once()
        pe.listing_class.set_class_close.assert_not_called()

    def test_recovered(self):
        self.pick(0)
        pe.sm.search_modes.return_value = {"メルカリ": 2}
        pe.take_one_vendor_item.return_value = {"vendor_name": "メルカリ"}
        self.assertEqual(self.pick(60)[0], "ROW")
        self.assertFalse(self.state["source_outages"])
        pe.listing_class.set_class_close.assert_not_called()

    def test_other_class_keeps_working(self):
        self.st[0]["close"] = None
        pe.take_one_vendor_item.side_effect = [self.held, {"vendor_name": "shop"}]
        self.assertEqual(self.pick(0)[0], "ROW")
        pe.listing_class.set_class_close.assert_not_called()

    def test_timeout_checks_all_again_and_finishes_separately(self):
        self.pick(0)
        self.pick(pe.SOURCE_WAIT_SECONDS)
        self.assertEqual(pe.take_one_vendor_item.call_count, 2)
        pe.listing_class.set_class_close.assert_called_once_with(self.conn, "貴文③", 1, "SOURCE_PAUSED")
        self.assertIn("SOURCE_PAUSED", pe.listing_class.FINISHED_REASONS)

    def test_empty_still_closes(self):
        pe.take_one_vendor_item.return_value = None
        self.pick(0)
        pe.listing_class.set_class_close.assert_called_once_with(self.conn, "貴文③", 1, "EMPTY")

    def test_parse_blocked_sources(self):
        result = dict(cand_count=0, rakuma_paused_count=0, blocked_sources='[{"src":"メルカリ"}]')
        with patch.object(pe, "_take_ranked", return_value=(result, None, 0, "full")), patch.object(
                pe, "take_one_vendor_item", self.original):
            self.assertEqual(pe.take_one_vendor_item(self.conn, "貴文③", "pc", "貴文③", True), self.held)

    def test_ys_proof_checked_each_time(self):
        sql = pe._shortlist_sql("SET NOCOUNT ON; FROM trx.vendor_item v LEFT JOIN @proof ys", False)
        for check in ("j.job_id=p.job_id", "j.status='done'", "j.job_kind='fetch_active_ebay'",
                      "JSON_VALUE(j.job_payload,'$.preset')=p.preset", "DELETE FROM @keys",
                      "j.locked_at)=p.first_locked_at", "JSON_QUERY(@batch,'$.proof')"):
            self.assertIn(check, sql)
