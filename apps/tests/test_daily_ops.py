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


# ---------- 2026-12-18: 件名・要確認欄 ----------
MS, PF = "メルカリshops", "ＰａｙＰａｙフリマ"
# 12/10〜12/16 の価格更新失敗による終了（trx.listings 実績）
WEEK_ENDS = [5, 7, 12, 1, 8, 3, 6]
# 12/17 の実例: 32件（MS 貴文③ 26・MS 貴文 4・PF 川島 1・PF 谷川② 1）、うち12件は過去30日にも同じ商品が終了
DETAIL_1217 = [(MS, "貴文③", 26, 10), (MS, "貴文", 4, 1), (PF, "川島", 1, 1), (PF, "谷川②", 1, 0)]


def attention_ops(target_n, week=WEEK_ENDS, detail=(), covered=None, fails=None, prev_fails=None, issues=()):
    o = make_ops({}, target=T2)
    for d, n in zip([T2 - timedelta(days=i) for i in range(7, 0, -1)], week):
        o["normal_ends"][d][do.PRICE_END_REASON] = n
    o["normal_ends"][T2][do.PRICE_END_REASON] = target_n
    o["price_end_detail"] = list(detail) if detail is not None else None
    if covered is not None:
        o["covered"] = covered
    if fails:
        o["stats"][T2]["価格更新"] = [row(MS, "失敗", n, cause=c) for c, n in fails.items()] + [row(MS, "成功", 500)]
    if prev_fails:
        o["stats"][T2 - timedelta(days=1)]["価格更新"] = [row(MS, "失敗", n, cause=c) for c, n in prev_fails.items()]
    o["issues"] = list(issues)
    return o


def titles(o):
    return [x[0] for x in do.attention_items(o)]


class AttentionTest(unittest.TestCase):
    def test_real_case_1217(self):
        o = attention_ops(32, detail=DETAIL_1217, fails={"個別:25002": 32, "個別:25001": 2, "一時的:500": 1})
        items = do.attention_items(o)
        self.assertEqual([x[0] for x in items], ["価格更新失敗による終了が急増", "同じ商品の価格更新失敗による終了が繰り返し"])
        spike = items[0][1]
        self.assertIn("12/17 32件", spike)
        self.assertIn("前日 6件", spike)
        self.assertIn("直近7日平均 6.0件（7日）", spike)
        self.assertIn("価格更新の失敗 35件のうち「個別:25002」32件", spike)
        self.assertIn("MS 貴文③ 26件", spike)
        self.assertIn("12件は", items[1][1])
        self.assertTrue(items[0][2])   # 調査先がある
        self.assertEqual(do.subject_tag(o), "【要調査 2件】価格更新失敗による終了が急増 32件 ほか｜")

    def test_normal_day_is_quiet(self):
        o = attention_ops(6, detail=[(MS, "貴文③", 5, 1), (PF, "川島", 1, 0)], fails={"個別:25002": 6})
        self.assertEqual(do.attention_items(o), [])
        self.assertEqual(do.subject_tag(o), "【平常】")
        rows = do.attention_rows(o)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], "調査・改修の必要なし")
        self.assertIn("価格更新失敗による終了 6件", rows[0][1])
        self.assertIn("同じ商品の繰り返し 1件", rows[0][1])

    def test_real_case_1212_is_flagged(self):
        # 12/12 の実績: 12件、直前7日（12/05〜12/11）は 0,8,0,3,2,5,7 で平均3.6件 → 2倍以上なので出す
        # （2026-12-18 初回の説明「12/12 は出ない」は誤り。下の架空の週と取り違えていた）
        items = do.attention_items(attention_ops(12, week=[0, 8, 0, 3, 2, 5, 7]))
        self.assertEqual([x[0] for x in items], [do.SPIKE_TITLE])
        self.assertIn("直近7日平均 3.6件（7日）", items[0][1])

    def test_12_on_a_busy_week_is_not_flagged(self):
        # 架空の週: 件数は10件以上でも7日平均（6.4件）の2倍未満なら出さない
        self.assertEqual(titles(attention_ops(12, week=[6, 7, 8, 6, 7, 5, 6])), [])
        # 2倍以上でも10件未満なら出さない
        self.assertEqual(titles(attention_ops(9, week=[1, 1, 1, 1, 1, 1, 1])), [])

    def test_zero(self):
        o = attention_ops(0, week=[0] * 7, detail=[], fails=None)
        self.assertEqual(do.attention_items(o), [])
        self.assertEqual(do.subject_tag(o), "【平常】")
        self.assertIn("終了 0件", do.attention_rows(o)[0][1])
        # 平均が0でも10件以上なら急増
        self.assertEqual(titles(attention_ops(10, week=[0] * 7)), ["価格更新失敗による終了が急増"])

    def test_missing_week_falls_back_to_prev(self):
        only_prev = lambda d: d >= T2 - timedelta(days=1)   # noqa: E731  対象日と前日だけ記録がある
        o = attention_ops(12, week=[0, 0, 0, 0, 0, 0, 6], covered=only_prev)
        items = do.attention_items(o)
        self.assertEqual([x[0] for x in items], ["価格更新失敗による終了が急増"])
        self.assertIn("前日と比較", items[0][1])
        self.assertEqual(titles(attention_ops(12, week=[0] * 6 + [7], covered=only_prev)), [])

    def test_no_comparison_uses_count_only(self):
        only_target = lambda d: d >= T2   # noqa: E731
        items = do.attention_items(attention_ops(10, covered=only_target))
        self.assertIn("比較データなし", items[0][1])
        self.assertEqual(titles(attention_ops(9, covered=only_target)), [])
        o = attention_ops(3, covered=only_target)
        self.assertIn("比較データなし", do.attention_rows(o)[0][1])

    def test_detail_missing_is_shown_not_zero(self):
        o = attention_ops(32, detail=None)
        items = do.attention_items(o)
        self.assertEqual([x[0] for x in items], ["価格更新失敗による終了が急増"])
        self.assertIn("内訳は集計不可", items[0][1])
        # 2026-12-18: 欠測は「一部集計不可」の行で明示する（下の MissingDataTest）
        rows = do.attention_rows(attention_ops(3, detail=None))
        self.assertEqual(rows[0][0], "一部集計不可（この項目は判定していない）")
        self.assertIn("同じ商品の繰り返し（取得失敗）", rows[0][1])

    def test_repeat_alone(self):
        o = attention_ops(8, detail=[(MS, "貴文③", 8, 5)])
        self.assertEqual(titles(o), ["同じ商品の価格更新失敗による終了が繰り返し"])
        self.assertEqual(titles(attention_ops(8, detail=[(MS, "貴文③", 8, 4)])), [])

    def test_same_cause_two_days(self):
        o = attention_ops(3, fails={"個別:25019": 12}, prev_fails={"個別:25019": 10})
        self.assertEqual(titles(o), ["価格更新の同じ失敗が続いている"])
        self.assertEqual(titles(attention_ops(3, fails={"個別:25019": 12}, prev_fails={"個別:25019": 9})), [])
        self.assertEqual(titles(attention_ops(3, fails={"個別:25019": 12}, prev_fails={"個別:25001": 12})), [])

    def test_long_undetermined(self):
        def issue(hours):
            return {"issue_kind": "判定不可", "vendor_name": YS, "vendor_item_id": "l-co_43-1597", "account": "BUZZ",
                    "listing_id": "820490076828", "cause": "YS 在庫品か確定できない",
                    "first_at": datetime(2026, 12, 18, 8, 0) - timedelta(hours=hours), "last_at": None, "occurrences": 5}
        o = attention_ops(3, issues=[issue(80)])
        items = do.attention_items(o)
        self.assertEqual([x[0] for x in items], ["判定不可が72時間以上続く商品"])
        self.assertIn("YS YS 在庫品か確定できない 1件", items[0][1])
        self.assertEqual(titles(attention_ops(3, issues=[issue(30)])), [])

    def test_existing_alerts_are_counted_in_subject(self):
        o = attention_ops(3)
        o["heartbeat"] = o["now"] - timedelta(hours=2)
        self.assertEqual(do.attention_items(o), [])
        tag = do.subject_tag(o)
        self.assertTrue(tag.startswith("【要調査 1件】監視（inventory_monitor）の最終実行が古い"), tag)
        self.assertTrue(tag.endswith("｜"), tag)
        self.assertNotIn("ほか", tag)
        rows = do.attention_rows(o)
        self.assertEqual(rows[0][0], "全体の状態に【重大】【要確認】あり")

    def test_ops_missing(self):
        self.assertEqual(do.subject_tag(None), "【集計不可】")


class MissingDataTest(unittest.TestCase):
    """一部の集計が欠測の時に【平常】・調査不要としない（2026-12-18）。0件の正常・キーの無い旧データとは区別する。"""

    def labels(self, o):
        return [r[0] for r in do.attention_rows(o)]

    def test_detail_failed_without_alerts_is_not_normal(self):
        o = attention_ops(3, detail=None)
        self.assertEqual(do.missing_parts(o), ["価格更新失敗による終了のアカウント別内訳・同じ商品の繰り返し（取得失敗）"])
        self.assertEqual(do.subject_tag(o), "【一部集計不可】")
        self.assertEqual(self.labels(o), ["一部集計不可（この項目は判定していない）", "要調査なし（集計できた範囲）"])
        self.assertNotIn("調査・改修の必要なし", str(do.attention_rows(o)))
        self.assertNotIn("同じ商品の繰り返し 0件", str(do.attention_rows(o)))

    def test_detail_failed_with_spike_shows_both(self):
        o = attention_ops(32, detail=None)
        self.assertEqual(do.subject_tag(o), "【要調査 1件・一部集計不可】価格更新失敗による終了が急増 32件｜")
        self.assertEqual(self.labels(o), [do.SPIKE_TITLE, "一部集計不可（この項目は判定していない）"])

    def test_detail_failed_with_existing_alert_shows_both(self):
        o = attention_ops(3, detail=None)
        o["heartbeat"] = o["now"] - timedelta(hours=2)
        self.assertTrue(do.subject_tag(o).startswith("【要調査 1件・一部集計不可】監視"), do.subject_tag(o))
        self.assertEqual(self.labels(o), ["全体の状態に【重大】【要確認】あり", "一部集計不可（この項目は判定していない）"])

    def test_target_day_not_covered(self):
        before_target = lambda d: d < T2   # noqa: E731  対象日だけ記録が無い
        o = attention_ops(3, detail=[], covered=before_target)
        self.assertEqual(len(do.missing_parts(o)), 1)
        self.assertIn("12/17 の在庫チェック・価格更新の実績（記録なし）", do.missing_parts(o)[0])
        self.assertEqual(do.subject_tag(o), "【一部集計不可】")
        # 終了件数（trx.listings）は対象日の記録と関係なく判定する: 急増なら要調査も出す
        o = attention_ops(32, detail=[], covered=before_target)
        self.assertEqual(do.subject_tag(o), "【要調査 1件・一部集計不可】価格更新失敗による終了が急増 32件｜")

    def test_zero_is_normal(self):
        o = attention_ops(0, week=[0] * 7, detail=[])
        self.assertEqual(do.missing_parts(o), [])
        self.assertEqual(do.subject_tag(o), "【平常】")
        self.assertIn("同じ商品の繰り返し 0件", do.attention_rows(o)[0][1])

    def test_legacy_ops_without_key_is_not_missing(self):
        o = attention_ops(3)
        del o["price_end_detail"]
        self.assertEqual(do.missing_parts(o), [])
        self.assertEqual(do.subject_tag(o), "【平常】")
        rows = do.attention_rows(o)
        self.assertEqual([r[0] for r in rows], ["調査・改修の必要なし"])
        self.assertNotIn("同じ商品の繰り返し", rows[0][1])
        # 旧データでも急増の根拠に「集計不可」は付けない
        o = attention_ops(32)
        del o["price_end_detail"]
        self.assertNotIn("集計不可", do.attention_items(o)[0][1])
        self.assertEqual(do.subject_tag(o), "【要調査 1件】価格更新失敗による終了が急増 32件｜")


class FetchOpsDetailTest(unittest.TestCase):
    def run_fetch(self, detail_error=False):
        import tempfile
        from pathlib import Path

        def execute(sql, *params):
            res = mock.MagicMock()
            if sql == do.SQL_STATS_FIRST:
                res.fetchone.return_value = (datetime(2026, 11, 1),)
            elif sql == do.SQL_PRICE_PENDING:
                res.fetchone.return_value = (0,)
            elif sql == do.SQL_PRICE_END_DETAIL:
                if detail_error:
                    raise RuntimeError("timeout")
                res.fetchall.return_value = [(MS, "貴文③", 26, 10)]
            else:
                res.fetchall.return_value = []
            return res
        cur = mock.MagicMock()
        cur.execute.side_effect = execute
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        with tempfile.TemporaryDirectory() as tmp:
            return do.fetch_ops(conn, T2, 7, Path(tmp), datetime(2026, 12, 18, 8, 0)), conn

    def test_detail(self):
        o, _ = self.run_fetch()
        self.assertEqual(o["price_end_detail"], [(MS, "貴文③", 26, 10)])
        self.assertIsNone(o["price_end_detail_error"])

    def test_detail_error_is_missing_not_zero(self):
        o, conn = self.run_fetch(detail_error=True)
        self.assertIsNone(o["price_end_detail"])
        self.assertEqual(o["price_end_detail_error"], "RuntimeError: timeout")
        self.assertIn("取得失敗 RuntimeError: timeout", do.missing_parts(o)[0])
        self.assertTrue(do.subject_tag(o).startswith("【一部集計不可】") or "一部集計不可" in do.subject_tag(o))
        conn.rollback.assert_called_once()
        self.assertEqual(o["price_pending"], 0)   # 他の実績は取れている

    def test_sql_shape(self):
        self.assertIn("DATEADD(day, -30", do.SQL_PRICE_END_DETAIL)
        self.assertIn("p.vendor_item_id = l.vendor_item_id", do.SQL_PRICE_END_DETAIL)


if __name__ == "__main__":
    unittest.main()
