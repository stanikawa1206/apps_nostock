"""オフライン限定。実サイト、DB、eBayの呼び出しは禁止。"""
import unittest
import sys
from unittest.mock import MagicMock, patch
from apps.inventory import rakuma_lane as lane
from apps.inventory import inventory_loop as loop
from apps.inventory import daily_check as daily, fetch_active_ebay as active
from apps.publish import publish_manager as pm
with patch.object(sys, "stdout"), patch.object(sys, "stderr"):
    from apps.inventory import check_remaining_ebay as cr
with patch.object(sys, "stdout"), patch.object(sys, "stderr"):
    from apps.inventory import scrape_worker as sw
from apps.publish import publish_ebay as pe
from apps.adapters import mercari_search as search


class LaneTest(unittest.TestCase):
    def test_publish_includes_dedicated_hosts_only_for_publishing(self):
        from apps.common import utils
        conn = MagicMock()
        execute = conn.cursor.return_value.execute
        execute.return_value.fetchall.return_value = [
            (host, "linux", host) for host in lane.HOSTS
        ]
        with patch.object(utils, "get_sql_server_connection", return_value=conn), \
                patch.object(pm.subprocess, "Popen") as launch:
            utils.active_execute_pcs()
            stock_sql = execute.call_args.args[0]
            self.assertIn(lane.ENABLED, stock_sql)
            self.assertIn(lane.HOST_SQL, stock_sql)
            pm.run_publish_workers()
            publish_sql = execute.call_args.args[0]
            self.assertIn("is_active=1", publish_sql)
            self.assertNotIn(lane.ENABLED, publish_sql)
            self.assertEqual([c.args[0][1] for c in launch.call_args_list],
                             ["root@" + host for host in lane.HOSTS])

    def test_rakuma_filtered_before_materializing_candidates(self):
        for sql in (pe.TAKE_ONE_SQL, pe.TAKE_ONE_NO_YS_SQL, pe.YS_PROBE_SQL):
            with self.subTest(probe=sql == pe.YS_PROBE_SQL):
                before, select = sql.split("INSERT INTO @all", 1)
                self.assertIn("CASE WHEN " + lane.ENABLED, before)
                self.assertEqual(sql.count(lane.ENABLED), 1)
                self.assertIn("(@skip_r = 0 OR t.vendor_name <> N'ラクマ')",
                              select.split("OPTION", 1)[0])
                self.assertIn("IF @skip_r = 0 AND EXISTS", select)
                self.assertEqual(select.count("DELETE FROM @all WHERE vendor_name = N'ラクマ'"), 1)

    def test_claim_and_wait(self):
        for dedicated in (False, True):
            c = MagicMock()
            cur = c.cursor.return_value
            with patch.object(cr, "_ys_remaining_paused", return_value=False):
                cr.pull_remaining_targets(c, "host", 1, dedicated=dedicated)
            sql = cur.execute.call_args.args[0]
            self.assertIn(lane.scope(dedicated), sql)
            self.assertIn("UPDLOCK", sql)
            self.assertIn("remaining_check_lock", sql)
            cr.count_total_remaining(c, dedicated=dedicated)
            self.assertIn(lane.scope(dedicated), cur.__enter__.return_value.execute.call_args.args[0])
            self.assertEqual("v.status IS NULL" in lane.scope(dedicated), not dedicated)

    def test_guards(self):
        self.assertIn(lane.RESERVED, sw.SQL_PICK_JOBS)
        self.assertIn(lane.ENABLED, pe.TAKE_ONE_SQL)
        self.assertNotIn("{TEMP_RAKUMA}", pe.TAKE_ONE_SQL)
        c = MagicMock()
        c.cursor.return_value.__enter__.return_value.fetchall.return_value = [("ラクマ",)]
        with patch.object(search, "fetch_active_presets", return_value=[
                {"vendor_name": "ラクマ"}, {"vendor_name": "メルカリ"}]):
            self.assertEqual(search.fetch_scrape_presets(c), [{"vendor_name": "メルカリ"}])
        self.assertIn(lane.ENABLED, c.cursor.return_value.__enter__.return_value.execute.call_args.args[0])

    def test_no_cross_reset(self):
        for func in (daily.reset_remaining_flags, active.reset_vendor_item_status_for_active_skus):
            c = MagicMock()
            func(c)
            sql = str(c.cursor.mock_calls)
            self.assertIn(lane.KEY, sql)
            self.assertIn("ラクマ", sql)

    def test_round_conditional(self):
        c = MagicMock()
        lane.next_round(c)
        sql = c.cursor.return_value.__enter__.return_value.execute.call_args.args[0]
        for guard in ("UPDLOCK,HOLDLOCK", "NOT EXISTS", "remaining_check_at IS NULL",
                      "param_value=@start", "param_value>0", lane.HOST_SQL):
            self.assertIn(guard, sql)
        self.assertNotIn("UPDATE trx.vendor_item", sql)

    def test_resume(self):
        for phase, jobs in [("完全 fetch_active", 1), ("完全 fetch_sold", 0)]:
            with patch.object(loop, "wait_until_zero") as wait, patch.object(loop, "run_scrape_step") as run, patch.object(
                    loop, "run_remaining_step") as check, patch.object(loop, "write_status"), patch.object(
                    loop, "log"), patch.object(loop.time, "sleep"):
                loop.resume_search(MagicMock(), dict(cycle_started_at="2026-12-30T23:38:20", phase=phase, cycle_no=8))
                wait.assert_called_once()
                self.assertEqual(run.call_count, jobs)
                if jobs:
                    self.assertEqual(run.call_args.args[1], loop.FETCH_SOLD)
                check.assert_called_once()

    def test_not_reserved_on_other_hosts(self):
        with patch.object(lane.socket, 'gethostname', return_value="mouse"):
            c = MagicMock()
            self.assertFalse(lane.on_duty(c))
            c.cursor.assert_not_called()
