# -*- coding: utf-8 -*-
"""
daily_ops（日次メールの在庫チェック等の実績）のテスト（2026-11-19）。DB は使わない。
2026-12-17: Yahoo!ショッピング（YS）が表に出ていなかった・分割した親を検索ジョブの成功に数えていた件を追加。
実行: python -m unittest apps.tests.test_daily_ops
"""
import unittest
from collections import defaultdict
from datetime import date, datetime, timedelta
from unittest import mock

from apps.inventory import daily_ops as do

T = date(2026, 11, 27)
NOW = datetime(2026, 11, 28, 8, 0)


def ops(stats=None, first=datetime(2026, 11, 19, 23, 20), issues=(), outages=None, heartbeat=NOW):
    st = defaultdict(lambda: defaultdict(list))
    for d, kind, rows in (stats or []):
        st[d][kind].extend(rows)
    return {"target": T, "days": [T - timedelta(days=i) for i in range(7, -1, -1)], "stats": st,
            "covered": lambda d: first is not None and first <= datetime.combine(d, datetime.min.time()),
            "issues": list(issues), "price_pending": 0, "normal_ends": defaultdict(lambda: defaultdict(int)),
            "outages": outages or {}, "heartbeat": heartbeat, "now": NOW}


def check_rows(sold=20, deleted=10, sale=1000, und=0, vendor="メルカリ"):
    rows = [{"vendor": vendor, "result": "販売中", "cause": None, "items": sale, "attempts": sale, "retried": 3},
            {"vendor": vendor, "result": "売り切れ", "cause": None, "items": sold, "attempts": sold, "retried": 0},
            {"vendor": vendor, "result": "削除", "cause": None, "items": deleted, "attempts": deleted, "retried": 0}]
    if und:
        rows.append({"vendor": vendor, "result": "判定不可", "cause": "items/get 応答なし", "items": und,
                     "attempts": und * 2, "retried": und})
    return rows


class SummaryTest(unittest.TestCase):
    def test_no_problem(self):
        o = ops([(T - timedelta(days=i), "在庫チェック", check_rows()) for i in range(8)])
        self.assertEqual(do.summary_lines(o), ["重大な未解決の問題はありません。"])

    def test_sudden_zero_sold_is_flagged(self):
        """通常は出る「売り切れ」が突然0件 → 判定の不具合の兆候として載る"""
        stats = [(T - timedelta(days=i), "在庫チェック", check_rows()) for i in range(1, 8)]
        stats.append((T, "在庫チェック", check_rows(sold=0)))
        lines = do.summary_lines(ops(stats))
        self.assertTrue(any("「売り切れ」判定が0件" in l for l in lines), lines)

    def test_high_undetermined_rate(self):
        stats = [(T, "在庫チェック", check_rows(und=30))]
        self.assertTrue(any("判定不可・例外" in l for l in do.summary_lines(ops(stats))))

    def test_unresolved_end_failure_first(self):
        iss = [{"issue_kind": "仕入不可出品中", "vendor_name": "メルカリshops", "vendor_item_id": "x", "account": "a",
                "listing_id": "1", "cause": "仕入先=売り切れ", "first_at": NOW - timedelta(hours=3),
                "last_at": NOW, "occurrences": 18}]
        lines = do.summary_lines(ops(issues=iss))
        self.assertTrue(lines[0].startswith("【重大】仕入先で購入できないのに"))

    def test_monitor_stale(self):
        lines = do.summary_lines(ops(heartbeat=NOW - timedelta(hours=1)))
        self.assertTrue(any("監視（inventory_monitor）の最終実行が古い" in l for l in lines))


class SectionsTest(unittest.TestCase):
    def test_before_recording_is_not_zero(self):
        """記録開始前の日は 0 件ではなく「集計不可」"""
        secs = do.sections(ops(first=None))
        flat = str(secs)
        self.assertIn("集計不可", flat)

    def test_check_table(self):
        stats = [(T, "在庫チェック", check_rows(und=5))]
        secs = dict((s[0], s) for s in do.sections(ops(stats)))
        row = [r for r in secs["在庫チェック（仕入先別）"][3] if r[0] == "M"][0]
        # 2026-12-17: 5列目に「納期超過・オークション等」を追加したため、以降の列は1つ右
        self.assertEqual(row[1], "1,035")       # 件数
        self.assertEqual(row[5], "0")           # 納期超過・オークション等
        self.assertEqual(row[6], "5")           # 判定不可・例外
        self.assertEqual(row[8], "3")           # retry回復
        self.assertEqual(row[9], "5")           # retry未解決
        self.assertEqual(row[10], "0")          # 前日（11/26）は記録の期間内で行が無い → 0 件
        causes = secs["判定不可・例外の原因"][3]
        self.assertEqual(causes, [["M", "items/get 応答なし", "5"]])


# ---------- 2026-12-17: YS ----------
YS = do.YS
T2 = date(2026, 12, 17)


def row(vendor, result, items, retried=0, cause=None):
    return {"vendor": vendor, "result": result, "cause": cause, "items": items, "attempts": items, "retried": retried}


def make_ops(stats, target=T2, job_old_days=None):
    days = [target - timedelta(days=i) for i in range(7, -1, -1)]
    st = defaultdict(lambda: defaultdict(list))
    for d, kinds in stats.items():
        for k, rows in kinds.items():
            st[d][k] = rows
    return {"target": target, "days": days, "stats": st, "covered": lambda d: True, "issues": [],
            "price_pending": 0, "normal_ends": defaultdict(lambda: defaultdict(int)), "outages": {},
            "heartbeat": datetime(2026, 12, 18, 7, 55), "now": datetime(2026, 12, 18, 8, 0),
            "job_old_days": {d for d in days if d < do.JOB_SPLIT_SINCE} if job_old_days is None else job_old_days}


def section(o, title):
    for t, note, headers, rows in do.sections(o):
        if t == title:
            return headers, rows
    raise AssertionError(title)


def by_label(headers, rows):
    return {r[0]: dict(zip(headers, r)) for r in rows}


class VendorsTest(unittest.TestCase):
    def test_ys_is_a_vendor(self):
        self.assertIn(YS, do.VENDORS)
        self.assertEqual(do.SHORT[YS], "YS")


class CheckSectionYsTest(unittest.TestCase):
    def setUp(self):
        check = [row("メルカリ", "販売中", 100), row("メルカリ", "オークション", 2), row("メルカリ", "判定不可", 1, 1, "x"),
                 row(YS, "販売中", 50), row(YS, "納期超過", 3, 3), row(YS, "売り切れ", 4), row(YS, "判定不可", 2, 2, "YS 納期不明")]
        self.ops = make_ops({T2: {"在庫チェック": check}, T2 - timedelta(days=1): {"在庫チェック": [row(YS, "販売中", 40)]}})

    def test_ys_row_and_other_column(self):
        h, rows = section(self.ops, "在庫チェック（仕入先別）")
        r = by_label(h, rows)
        self.assertEqual(r["YS"]["件数"], "59")
        self.assertEqual(r["YS"]["納期超過・オークション等"], "3")
        self.assertEqual(r["YS"]["判定不可・例外"], "2")
        self.assertEqual(r["YS"]["成功率"], "96.6%")
        self.assertEqual(r["YS"]["前日の件数"], "40")
        self.assertEqual(r["M"]["納期超過・オークション等"], "2")

    def test_columns_add_up_and_total_row(self):
        h, rows = section(self.ops, "在庫チェック（仕入先別）")
        cols = ["販売中", "売り切れ", "削除", "納期超過・オークション等", "判定不可・例外"]
        for label, r in by_label(h, rows).items():
            self.assertEqual(sum(int(r[c].replace(",", "")) for c in cols), int(r["件数"].replace(",", "")), label)
        tot = by_label(h, rows)["合計"]
        self.assertEqual(tot["件数"], "162")
        self.assertEqual(tot["前日の件数"], "40")

    def test_ys_cause_listed(self):
        h, rows = section(self.ops, "判定不可・例外の原因")
        self.assertIn(["YS", "YS 納期不明", "2"], rows)

    def test_summary_flags_ys_undetermined(self):
        lines = do.summary_lines(self.ops)
        self.assertTrue(any("YS の在庫チェックの判定不可・例外が 2/59件" in s for s in lines), lines)


class JobSectionTest(unittest.TestCase):
    def jobs(self, ys_ok, ys_ng, ys_inc, ys_split, m_ok=1000):
        return [row("メルカリ", "成功", m_ok), row(YS, "成功", ys_ok), row(YS, "失敗", ys_ng),
                row(YS, "上限未完了", ys_inc), row(YS, "分割", ys_split)]

    def test_split_parents_excluded_and_incomplete_separate(self):
        o = make_ops({T2: {"検索ジョブ": self.jobs(2377, 43, 25, 2355)},
                      T2 - timedelta(days=1): {"検索ジョブ": [row(YS, "成功", 4732), row(YS, "失敗", 68)]}})
        h, rows = section(o, "検索ジョブ（仕入先別）")
        ys = by_label(h, rows)["YS"]
        self.assertEqual(ys["ジョブ数"], "2,445")      # 2377+43+25（親 2355 は入れない）
        self.assertEqual(ys["上限未完了"], "25")
        self.assertEqual(ys["失敗"], "43")
        self.assertEqual(ys["分割（親）"], "2,355")
        self.assertEqual(ys["成功率"], "97.2%")
        # 前日（12/16）は旧集計なので YS は比べない
        self.assertEqual(ys["前日の成功率"], do.NA)
        self.assertEqual(ys["7日平均"], do.NA)
        self.assertEqual(by_label(h, rows)["合計"]["ジョブ数"], "3,445")

    def test_new_format_days_are_compared(self):
        d1 = T2 + timedelta(days=1)
        o = make_ops({d1: {"検索ジョブ": self.jobs(90, 5, 5, 50)}, T2: {"検索ジョブ": self.jobs(95, 5, 0, 40)}},
                     target=d1)
        h, rows = section(o, "検索ジョブ（仕入先別）")
        ys = by_label(h, rows)["YS"]
        self.assertEqual(ys["成功率"], "90.0%")
        self.assertEqual(ys["前日の成功率"], "95.0%")
        self.assertEqual(ys["7日平均"], "95.00%")

    def test_old_format_target_is_labeled(self):
        d = T2 - timedelta(days=1)
        o = make_ops({d: {"検索ジョブ": [row(YS, "成功", 4732), row(YS, "失敗", 68)]}}, target=d)
        h, rows = section(o, "検索ジョブ（仕入先別）")
        self.assertIn("YS（旧集計）", by_label(h, rows))

    def test_other_vendors_compared_across_old_days(self):
        o = make_ops({T2: {"検索ジョブ": [row("ラクマ", "成功", 99), row("ラクマ", "失敗", 1)]},
                      T2 - timedelta(days=1): {"検索ジョブ": [row("ラクマ", "成功", 100)]}})
        h, rows = section(o, "検索ジョブ（仕入先別）")
        r = by_label(h, rows)["R"]
        self.assertEqual((r["ジョブ数"], r["失敗"], r["成功率"], r["前日の成功率"]), ("100", "1", "99.0%", "100.0%"))


class SaveJobDayTest(unittest.TestCase):
    def test_counts_and_save(self):
        cur = mock.MagicMock()
        executed = []

        def execute(sql, *params):
            executed.append((sql, params))
            res = mock.MagicMock()
            if sql == do.SQL_JOB_FIRST:
                res.fetchone.return_value = (datetime(2026, 12, 14),)
            elif sql == do.SQL_JOB_SAVED:
                res.fetchone.return_value = (0,)
            elif sql == do.SQL_JOB_DAY:
                res.fetchall.return_value = [(YS, 2377, 43, 25, 0, 2355), ("メルカリ", 9709, 0, 0, 2, 0)]
            return res
        cur.execute.side_effect = execute
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        do.save_job_day(conn, date(2026, 12, 16))
        saved = [p for s, p in executed if s == do.SQL_JOB_SAVE]
        self.assertEqual([p[1:3] for p in saved], [(YS, "成功"), (YS, "失敗"), (YS, "上限未完了"), (YS, "分割"),
                                                   ("メルカリ", "成功"), ("メルカリ", "未完了")])
        self.assertEqual([p[3] for p in saved], [2377, 43, 25, 2355, 9709, 2])
        conn.commit.assert_called_once()

    def test_already_saved_is_skipped(self):
        cur = mock.MagicMock()
        cur.execute.return_value.fetchone.side_effect = [(datetime(2026, 12, 14),), (5,)]
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        do.save_job_day(conn, date(2026, 12, 16))
        self.assertEqual(cur.execute.call_count, 2)
        conn.commit.assert_not_called()

    def test_sql_excludes_parents(self):
        self.assertIn("parent_job_id", do.SQL_JOB_DAY)
        self.assertIn("[[]YS INCOMPLETE]", do.SQL_JOB_DAY)


if __name__ == "__main__":
    unittest.main()
