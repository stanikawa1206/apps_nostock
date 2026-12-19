# -*- coding: utf-8 -*-
"""
2026-12-19 YS の想定内の部分取得の都度メールを止める変更のテスト（scrape_worker 側。モックのみ。Web・DB には触れない）。

- 同一価格で 1,500件超の範囲を、おすすめ順で上限の位置まで正常に読み、重複を除いた件数の減りが1ページ（30件）以内
  → [YS INCOMPLETE] のメッセージに想定内の印（inventory_loop はログだけ。test_ys_capped_notify_loop）。
- それ以外（上限の位置まで読めていない・重複で大きく減った・価格順の途中で上限を超えた）は印なし＝従来どおり通知。
  [YS INCOMPLETE] の先頭・保存・error 状態（＝日次集計・ops_alerts の除外・check_remaining への回し方）は変えない。

実行: python -m unittest apps.tests.test_ys_capped_notify -v
"""

import json
import unittest
from unittest import mock

from apps.tests.test_scrape_next_page import sw


def ys_html(items, total):
    """カテゴリー一覧のページ（__NEXT_DATA__ の searchResults だけ）"""
    data = {"props": {"initialState": {"bff": {"searchResults": {"items": {"1": [
        {"type": "PAGER", "content": {"total": total}},
        {"type": "RESULT", "content": {"items": items}}]}}}}}}
    return f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script>'


def ys_item(store, code):
    return {"itemId": f"{store}_{code}", "storeId": store, "price": 5980, "name": "腕時計",
            "categoryIds": "1647", "labels": {"hasUsed": True, "hasUsed20": True}}


def q_of(url):
    from urllib.parse import urlparse, parse_qs
    return parse_qs(urlparse(url).query)


def b_of(url):
    return int(q_of(url).get("b", ["1"])[0])


def order_of(url):
    return q_of(url).get("X", ["rec"])[0]


class CollectCappedTest(unittest.TestCase):
    """ys_collect_category の不完全な範囲に、おすすめ順で上限まで読んだ件数が付くか"""

    def setUp(self):
        for patch in (mock.patch.object(sw, "write_status"), mock.patch.object(sw.time, "sleep"),
                      mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)

    @staticmethod
    def make_fetch(total):
        def fetch(url):
            start = b_of(url)
            n = max(0, min(sw.YS_PAGE_SIZE, min(total, sw.YS_RESULT_LIMIT) - start + 1))
            return ys_html([ys_item("s", f"{order_of(url)}-{start}-{i}") for i in range(n)], total)
        return fetch

    def test_recommended_full_read_is_expected(self):
        for distributed in (True, False):
            with self.subTest(distributed=distributed):
                pages, total, seen, leaves, inc = sw.ys_collect_category(
                    1647, 5980, 5980, fetch=self.make_fetch(3298), distributed=distributed)
                self.assertEqual((pages, total, len(seen)), (51, 3298, 1500))
                self.assertEqual(inc, [(5980, 5980, 3298)])     # 通常のタプルと等しい（既存の比較・ログはそのまま）
                self.assertEqual(leaves, [(5980, 5980, 3298)])
                self.assertEqual(inc[0].recommended_unique, 1500)
                self.assertTrue(sw.ys_capped_as_expected(inc))

    def test_boundary_1500_is_complete_not_capped(self):
        pages, total, seen, leaves, inc = sw.ys_collect_category(
            1647, 5980, 5980, fetch=self.make_fetch(1500), distributed=True)
        self.assertEqual((pages, len(seen), inc), (50, 1500, []))
        self.assertFalse(sw.ys_capped_as_expected(inc))

    @staticmethod
    def fetch_with_duplicate_pages(dup_pages, total=1501):
        """おすすめ順の最後の dup_pages ページが1ページ目と同じ商品（重複）を返す"""
        last_unique = sw.YS_RESULT_LIMIT - dup_pages * sw.YS_PAGE_SIZE

        def fetch(url):
            start, order = b_of(url), order_of(url)
            page = 1 if order == "rec" and start > last_unique else start
            return ys_html([ys_item("s", f"{order}-{page}-{i}") for i in range(sw.YS_PAGE_SIZE)], total)
        return fetch

    def test_duplicate_shortfall_boundary(self):
        """重複で減った件数が1ページ（30件）以内なら想定内、それを超える取得不足は想定内にしない（従来どおり通知）。"""
        for dup_pages, unique, expected in ((0, 1500, True), (1, 1470, True), (2, 1440, False), (49, 30, False)):
            with self.subTest(dup_pages=dup_pages):
                pages, _t, seen, _l, inc = sw.ys_collect_category(
                    1647, 5980, 5980, fetch=self.fetch_with_duplicate_pages(dup_pages), distributed=True)
                self.assertEqual((pages, len(seen), inc), (51, unique, [(5980, 5980, 1501)]))
                self.assertEqual(inc[0].recommended_unique, unique)
                self.assertEqual(sw.ys_capped_as_expected(inc), expected)

    @staticmethod
    def fetch_rec_ends_at_600(url):
        start, order = b_of(url), order_of(url)
        n = 0 if order == "rec" and start > 600 else sw.YS_PAGE_SIZE
        return ys_html([ys_item("s", f"{order}-{start}-{i}") for i in range(n)], 1501)

    def test_recommended_ending_early_is_not_expected(self):
        """（分散でない）おすすめ順が上限の位置より前に終わった範囲は想定内にしない。"""
        _p, _t, seen, _l, inc = sw.ys_collect_category(1647, 5980, 5980, fetch=self.fetch_rec_ends_at_600)
        self.assertEqual((len(seen), inc), (600, [(5980, 5980, 1501)]))
        self.assertIsNone(getattr(inc[0], "recommended_unique", None))
        self.assertFalse(sw.ys_capped_as_expected(inc))

    def test_distributed_recommended_ending_early_stays_error(self):
        """分散では、おすすめ順の途中終了は従来どおりエラー（[YS INCOMPLETE] にしない）。"""
        with self.assertRaises(ValueError):
            sw.ys_collect_category(1647, 5980, 5980, fetch=self.fetch_rec_ends_at_600, distributed=True)

    def test_price_order_growth_past_limit_is_not_expected(self):
        """同一価格で、価格順の途中で総件数が上限を超えた範囲（おすすめ順で読んでいない）は想定内にしない。"""
        def fetch(url):
            start = b_of(url)
            total = 1500 if start == 1 else 1501
            return ys_html([ys_item("s", f"{start}-{i}") for i in range(sw.YS_PAGE_SIZE)], total)
        pages, _t, seen, _l, inc = sw.ys_collect_category(1647, 5980, 5980, fetch=fetch, distributed=True)
        self.assertEqual((pages, len(seen), inc), (50, 1500, [(5980, 5980, 1501)]))
        self.assertFalse(sw.ys_capped_as_expected(inc))

    def test_expected_requires_every_range(self):
        ok = sw.YsCappedRange((5980, 5980, 3298))
        ok.recommended_unique = 1500
        self.assertTrue(sw.ys_capped_as_expected([ok]))
        self.assertFalse(sw.ys_capped_as_expected([]))
        self.assertFalse(sw.ys_capped_as_expected([ok, (100, 100, 1600)]))
        wide = sw.YsCappedRange((5979, 5980, 3298))
        wide.recommended_unique = 1500
        self.assertFalse(sw.ys_capped_as_expected([wide]))
        self.assertEqual(sw.YS_CAPPED_EXPECTED_MARK, sw.ys.YS_CAPPED_EXPECTED_MARK)


class IncompleteMessageTest(unittest.TestCase):
    """run_fetch_active_yahoo_shopping の YsIncomplete のメッセージ（保存は従来どおり先に行う）"""

    def setUp(self):
        self.conn = mock.MagicMock()
        patches = [mock.patch("builtins.print"),
                   mock.patch.object(sw, "get_sql_server_connection", return_value=self.conn),
                   mock.patch.object(sw, "get_vendor_item_dates_batch", return_value={}),
                   mock.patch.object(sw, "get_vendor_item_prices_batch", return_value={}),
                   mock.patch.object(sw, "handle_price_change_side_effects", side_effect=AssertionError("price"))]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.payload = {"preset": "Citizen腕時計YS", "vendor_name": sw.YS_VENDOR_NAME, "mode": "DDP",
                        "category_id": 1647, "low_usd_target": 100.0, "high_usd_target": 200.0,
                        "search_low_usd_target": 100.0, "search_high_usd_target": 200.0,
                        "ys_search": sw.YS_SEARCH_CATEGORY, "ys_distributed": 1,
                        "ys_min_price": 5980, "ys_max_price": 5980}
        self.row = {"vendor_item_id": "s_1", "seller_id": "s", "price": 5980, "title_jp": "腕時計",
                    "vendor_page": 1, "item_condition_id": 3, "shipping_days": 2, "ys_lt": 2, "ys_count": 1}

    def run_with(self, incomplete, distributed=1):
        collected = (51, 3298, 1500, [dict(self.row)], {}, {}, incomplete)
        payload = dict(self.payload, ys_distributed=distributed)
        with mock.patch.object(sw, "ys_collect_category_items", return_value=collected), \
             mock.patch.object(sw, "upsert_vendor_items") as save:
            try:
                sw.run_fetch_active_yahoo_shopping(payload, 17)
            except sw.YsIncomplete as exc:
                return exc.args[0], save
        return None, save

    def test_mark_only_for_expected(self):
        ok = sw.YsCappedRange((5980, 5980, 3298))
        ok.recommended_unique = 1500
        short = sw.YsCappedRange((5980, 5980, 3298))
        short.recommended_unique = 1400
        for inc, marked in (([ok], True), ([short], False), ([(5980, 5980, 3298)], False)):
            with self.subTest(marked=marked, unique=getattr(inc[0], "recommended_unique", None)):
                message, save = self.run_with(inc)
                self.assertTrue(message.startswith("[YS INCOMPLETE] 5980〜5980円 総件数=3298 取得=1500 保存=1"))
                self.assertEqual(sw.YS_CAPPED_EXPECTED_MARK in message, marked)
                save.assert_called_once()

    def test_not_distributed_is_unchanged(self):
        ok = sw.YsCappedRange((5980, 5980, 3298))
        ok.recommended_unique = 1500
        with mock.patch.object(sw, "compute_cost_range_jpy_from_usd_range", return_value=(5980, 5980)):
            message, save = self.run_with([ok], distributed=0)
        self.assertIsNone(message)        # 分散でないジョブは従来どおり YsIncomplete にしない
        save.assert_called_once()


if __name__ == "__main__":
    unittest.main()
