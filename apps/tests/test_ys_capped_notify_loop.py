# -*- coding: utf-8 -*-
"""
2026-12-19 YS の想定内の部分取得の都度メールを止める変更のテスト（inventory_loop.notify_error_jobs 側。モックのみ）。

- [YS INCOMPLETE] に想定内の印（apps.common.yahoo_shopping.YS_CAPPED_EXPECTED_MARK）があるものは初出の組だけメールする。
- 印のない [YS INCOMPLETE]（旧形式・異常な取得不足）は従来どおり初回からメール。
- 実際の取得失敗（traceback 等）は従来どおり「2サイクル連続」の判定でメール。

実行: python -m unittest apps.tests.test_ys_capped_notify_loop -v
"""

import unittest
from datetime import datetime
from unittest import mock

from apps.common import yahoo_shopping as ys
from apps.inventory import inventory_loop as il


class _FakeErrorJobConn:
    """notify_error_jobs 用: 1つ目の SELECT は rows、2つ目は前のサイクルのキー"""

    def __init__(self, rows, prev_keys=()):
        self.results = [list(rows), [tuple(k) for k in prev_keys]]
        self.executed = []

    def cursor(self):
        conn = self

        class _Cur:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, *params):
                conn.executed.append((sql, params))

            def fetchall(self):
                return conn.results[len(conn.executed) - 1]

        return _Cur()


class NotifyErrorJobsTest(unittest.TestCase):
    STARTED = datetime(2026, 12, 19, 15, 0)
    PREV = datetime(2026, 12, 19, 10, 0)
    YS = "Yahoo!ショッピング"

    def setUp(self):
        self.mails, self.logs = [], []
        for patch in (mock.patch.object(il, "send_mail", lambda s, b: self.mails.append((s, b)) or True),
                      mock.patch.object(il, "log", side_effect=self.logs.append),
                      mock.patch.object(il, "outage_covered_vendors", return_value=set())):
            patch.start()
            self.addCleanup(patch.stop)

    def ok_row(self, jid=21):
        return (jid, "fetch_active_ebay", self.YS, "腕時計YS",
                f"[YS INCOMPLETE] 5980〜5980円 総件数=3298 取得=1500 保存=0 {ys.YS_CAPPED_EXPECTED_MARK}")

    def ng_row(self, jid=22):
        return (jid, "fetch_active_ebay", self.YS, "ネックレスYS",
                "[YS INCOMPLETE] 19800〜19800円 総件数=2165 取得=1200 保存=389")

    def notify(self, rows, prev_keys=(), prev=None):
        il.notify_error_jobs(_FakeErrorJobConn(rows, prev_keys), 3, self.STARTED, prev)

    def test_new_price_once_even_after_restart(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d, mock.patch.object(il, "YS_CAP_HISTORY", Path(d)/"caps.json"):
            row = (*self.ok_row()[:3], "長財布menYS", self.ok_row()[4])
            self.notify([row, row])
            self.notify([row])
            self.assertEqual(len(self.mails), 1)
            self.assertIn("長財布menYS", self.mails[0][1])

    def test_mark_is_shared(self):
        self.assertEqual(il.YS_CAPPED_EXPECTED_MARK, ys.YS_CAPPED_EXPECTED_MARK)

    def test_expected_is_logged_without_mail(self):
        self.notify([self.ok_row()])
        self.assertEqual(self.mails, [])
        self.assertTrue(any("想定内・新規の組のみ通知" in s and "job_id=21" in s and "5980" in s for s in self.logs))

    def test_unmarked_incomplete_still_mails_on_first_cycle(self):
        self.notify([self.ok_row(), self.ng_row()])
        self.assertEqual(len(self.mails), 1)
        subject, body = self.mails[0]
        self.assertIn("同一価格の検索上限", subject)
        self.assertIn("job_id=22", body)
        self.assertNotIn("job_id=21", body)
        self.assertTrue(any("YS 取得上限: job_id=22" in s for s in self.logs))

    def test_old_format_without_mark_still_mails(self):
        self.notify([(20, "fetch_active_ebay", self.YS, "長財布menYS", "[YS INCOMPLETE] 10000円 1600件")])
        self.assertEqual(len(self.mails), 1)
        self.assertIn("10000円", self.mails[0][1])

    def test_real_failures_follow_existing_rules(self):
        """実際の取得失敗は想定内の部分取得と一緒でも、従来どおり2サイクル連続の判定へ進む。"""
        fail = (30, "fetch_active_ebay", self.YS, "SEIKO腕時計menYS", "Traceback\nValueError: YS: 一覧が途中で終了\n")
        self.notify([self.ok_row(), fail], prev_keys=[("fetch_active_ebay", self.YS, "SEIKO腕時計menYS")],
                    prev=self.PREV)
        self.assertEqual(len(self.mails), 1)
        self.assertIn("2サイクル続けて", self.mails[0][0])
        self.assertIn("job_id=30", self.mails[0][1])
        self.assertNotIn("job_id=21", self.mails[0][1])
        self.assertTrue(any("error のジョブ 1 件" in s for s in self.logs))
        # 1サイクルだけの失敗はメールしない（従来どおり）
        self.mails.clear()
        self.notify([self.ok_row(), fail], prev=self.PREV)
        self.assertEqual(self.mails, [])


if __name__ == "__main__":
    unittest.main()
