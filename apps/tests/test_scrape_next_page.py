# -*- coding: utf-8 -*-
"""
scrape_worker のメルカリ検索の終了判定（nextPageToken）のテスト。
モックのみ。メルカリ・DB には接続しない。

実行: python -m unittest apps.tests.test_scrape_next_page -v
"""

import os
import sys
import tempfile
import unittest
from unittest import mock

_TMP = tempfile.TemporaryDirectory()
_stdout, _stderr = sys.stdout, sys.stderr
with mock.patch.dict(os.environ, {"WORKER_STATUS_DIR": _TMP.name, "WORKER_NAME": "test-worker"}):
    from apps.inventory import scrape_worker as sw
sys.stdout, sys.stderr = _stdout, _stderr
sw._log_file.close()

PAYLOAD = {"preset": "P", "vendor_name": "メルカリ", "brand_id": 1, "category_id": 2, "mode": "DDP",
           "low_usd_target": 100.0, "high_usd_target": 200.0, "search_low_usd_target": 100.0, "search_high_usd_target": 200.0}


def page(n_items, start=0, token="__omit__", meta=True):
    """n_items 件のページ。token="__omit__" はキー自体を入れない。meta=False は meta を入れない"""
    js = {"items": [{"id": f"m{start + i}", "name": "t", "price": 10000, "sellerId": "s",
                     "created": 1700000000, "updated": 1700000000, "itemConditionId": 3}
                    for i in range(n_items)]}
    if meta:
        js["meta"] = {} if token == "__omit__" else {"nextPageToken": token}
    return js


class FakeSearch:
    """ページ番号（0始まり）→ 応答。範囲外は0件・最終ページ。例外を入れるとその番号で送出する"""

    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def __call__(self, page_obj, url, conn, job_id):
        idx = 0 if "page_token=" not in url else int(url.split("page_token=v1%3A")[-1].split("&")[0])
        self.calls.append(idx)
        r = self.pages[idx] if idx < len(self.pages) else page(0, token="")
        if isinstance(r, Exception):
            raise r
        return r


class Base(unittest.TestCase):
    def run_job(self, fn, pages):
        fake = FakeSearch(pages)
        upserted = []
        with mock.patch.object(sw, "fetch_page_json", fake), \
             mock.patch.object(sw, "get_sql_server_connection", return_value=mock.MagicMock()), \
             mock.patch.object(sw, "upsert_vendor_items", lambda conn, rows, now: upserted.extend(r["vendor_item_id"] for r in rows)), \
             mock.patch.object(sw, "get_vendor_item_prices_batch", return_value={}), \
             mock.patch.object(sw, "handle_listing_delete"), \
             mock.patch.object(sw, "write_status"), \
             mock.patch.object(sw.time, "sleep"), \
             mock.patch("builtins.print"):
            ret = fn(None, None, dict(PAYLOAD), 1)
        return fake.calls, upserted, ret


class HasNextTest(unittest.TestCase):
    def test_values(self):
        with mock.patch("builtins.print"):
            self.assertFalse(sw.search_has_next_page({"items": [], "meta": {"nextPageToken": ""}}))
            self.assertTrue(sw.search_has_next_page({"items": [], "meta": {"nextPageToken": "v1:1"}}))
            # 判断できない応答は「次がある」= 従来どおり次ページで確かめる
            self.assertTrue(sw.search_has_next_page({"items": [], "meta": {}}))
            self.assertTrue(sw.search_has_next_page({"items": []}))
            self.assertTrue(sw.search_has_next_page({"items": [], "meta": None}))
            self.assertTrue(sw.search_has_next_page({"items": [], "meta": {"nextPageToken": None}}))
            self.assertTrue(sw.search_has_next_page({"items": [], "meta": {"nextPageToken": 0}}))
            self.assertTrue(sw.search_has_next_page(None))


class ActiveTest(Base):
    fn = staticmethod(sw.run_fetch_active_ebay)

    def test_stop_at_empty_token(self):
        calls, ids, ret = self.run_job(self.fn, [page(120, 0, "v1:1"), page(120, 120, "v1:2"), page(50, 240, "")])
        self.assertEqual(calls, [0, 1, 2])                     # 従来は 0,1,2,3（3は0件）
        self.assertEqual(ids, [f"m{i}" for i in range(290)])
        self.assertEqual(ret, (3, 290))

    def test_partial_page_with_next_continues(self):
        # 件数が120未満でも next があれば続ける（実データで 118件・next=true がある）
        calls, ids, _ = self.run_job(self.fn, [page(118, 0, "v1:1"), page(30, 118, "")])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(len(ids), 148)

    def test_missing_token_falls_back(self):
        calls, ids, _ = self.run_job(self.fn, [page(120, 0, "v1:1"), page(50, 120)])  # キー欠落
        self.assertEqual(calls, [0, 1, 2])                     # 従来どおり0件ページまで
        self.assertEqual(len(ids), 170)

    def test_missing_meta_falls_back(self):
        calls, ids, _ = self.run_job(self.fn, [page(50, 0, meta=False)])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(len(ids), 50)

    def test_abnormal_token_falls_back(self):
        calls, ids, _ = self.run_job(self.fn, [page(50, 0, None)])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(len(ids), 50)

    def test_zero_first_page(self):
        calls, ids, ret = self.run_job(self.fn, [page(0, 0, "")])
        self.assertEqual(calls, [0])
        self.assertEqual((ids, ret), ([], (0, 0)))

    def test_empty_page_with_next_stops(self):
        calls, ids, _ = self.run_job(self.fn, [page(120, 0, "v1:1"), page(0, 120, "v1:2")])
        self.assertEqual(calls, [0, 1])

    def test_100_pages(self):
        # 実データ: 100ページ目は next=true、101ページ目が0件・next 空
        pages = [page(120, i * 120, f"v1:{i + 1}") for i in range(100)]
        calls, ids, ret = self.run_job(self.fn, pages)
        self.assertEqual(calls, list(range(101)))
        self.assertEqual(ret, (100, 12000))

    def test_api_error_is_not_empty(self):
        err = RuntimeError("FETCH_TIMEOUT: SEARCH_API_ERROR x")
        with self.assertRaises(RuntimeError):
            self.run_job(self.fn, [page(120, 0, "v1:1"), err])


class SoldTest(Base):
    fn = staticmethod(sw.run_fetch_sold_ebay)

    def test_stop_at_empty_token(self):
        calls, ids, ret = self.run_job(self.fn, [page(50, 0, "")])
        self.assertEqual(calls, [0])                           # 従来は 0,1（1は0件）
        self.assertEqual(ret, (1, 50))

    def test_two_page_cap(self):
        calls, ids, ret = self.run_job(self.fn, [page(120, 0, "v1:1"), page(120, 120, "v1:2"), page(120, 240, "v1:3")])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(ret, (2, 240))

    def test_second_page_last(self):
        calls, ids, ret = self.run_job(self.fn, [page(120, 0, "v1:1"), page(30, 120, "")])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(ret, (2, 150))

    def test_missing_token_falls_back(self):
        calls, ids, ret = self.run_job(self.fn, [page(50, 0)])
        self.assertEqual(calls, [0, 1])
        self.assertEqual(ret, (2, 50))

    def test_zero_first_page(self):
        calls, ids, ret = self.run_job(self.fn, [page(0, 0, "")])
        self.assertEqual(calls, [0])
        self.assertEqual(ret, (1, 0))

    def test_api_error_is_not_empty(self):
        err = RuntimeError("FETCH_TIMEOUT: SEARCH_API_ERROR x")
        with self.assertRaises(RuntimeError):
            self.run_job(self.fn, [err])

    def test_invalid_page_never_counts_as_success(self):
        # ページ欠落を正常終了として扱うと売切商品の確認漏れになる。
        with self.assertRaises(ValueError):
            self.run_job(self.fn, [ValueError("x"), page(30, 120, "")])


class SearchRangeAndKeepRangeTest(unittest.TestCase):
    """検索は search_*（収集範囲）、価格変化時の終了判定は low/high_usd_target（判定の範囲）を使う。"""

    def test_active_uses_search_range_for_url_and_keep_range_for_price_change(self):
        payload = dict(PAYLOAD, low_usd_target=50.0, high_usd_target=1500.0,
                       search_low_usd_target=300.0, search_high_usd_target=700.0)
        urls, side = [], []
        with mock.patch.object(sw, "make_search_url", side_effect=lambda **k: urls.append(k) or "https://x/?a=1"),              mock.patch.object(sw, "fetch_page_json", return_value=page(1, token="")),              mock.patch.object(sw, "get_sql_server_connection", return_value=mock.MagicMock()),              mock.patch.object(sw, "upsert_vendor_items", lambda conn, rows, now: None),              mock.patch.object(sw, "get_vendor_item_prices_batch", return_value={"m0": 9000}),              mock.patch.object(sw, "handle_price_change_side_effects", side_effect=lambda *a, **k: side.append(k)),              mock.patch.object(sw, "write_status"),              mock.patch.object(sw.time, "sleep"),              mock.patch("builtins.print"):
            sw.run_fetch_active_ebay(None, None, payload, 1)
        self.assertEqual((urls[0]["low_usd_target"], urls[0]["high_usd_target"]), (300.0, 700.0))
        self.assertEqual((side[0]["low_usd_target"], side[0]["high_usd_target"]), (50.0, 1500.0))

    def test_sold_uses_search_range(self):
        payload = dict(PAYLOAD, low_usd_target=50.0, high_usd_target=1500.0,
                       search_low_usd_target=300.0, search_high_usd_target=700.0)
        urls = []
        with mock.patch.object(sw, "make_search_url", side_effect=lambda **k: urls.append(k) or "https://x/?a=1"),              mock.patch.object(sw, "fetch_page_json", return_value=page(0, token="")),              mock.patch.object(sw, "get_sql_server_connection", return_value=mock.MagicMock()),              mock.patch.object(sw, "write_status"),              mock.patch.object(sw.time, "sleep"),              mock.patch("builtins.print"):
            sw.run_fetch_sold_ebay(None, None, payload, 1)
        self.assertEqual((urls[0]["low_usd_target"], urls[0]["high_usd_target"]), (300.0, 700.0))


# ---- Yahoo!ショッピング（YS）のカテゴリー横断の検索（2026-12-08）----

def ys_html(items, total):
    """カテゴリー一覧のページ（__NEXT_DATA__ の searchResults だけ）"""
    import json
    data = {"props": {"initialState": {"bff": {"searchResults": {"items": {"1": [
        {"type": "PAGER", "content": {"total": total}},
        {"type": "RESULT", "content": {"items": items}}]}}}}}}
    return f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script>'


def ys_item(store, code, price=10000, labels=None, cat_ids="13457,2495,1695,22701", catid=13457):
    return {"itemId": f"{store}_{code}", "storeId": store, "price": price, "name": "スカーフ",
            "categoryIds": cat_ids, "dataBeacon": f"_cl_module:rsltlst;catid:{catid};x:1",
            "labels": labels if labels is not None else {"hasUsed": True, "hasUsed20": True},
            "freeCondition": "FREE", "shippingCode": 2,
            "delivery": {"texts": [{"content": "2日以内に発送（休業日を除く）"}]}}


class YsDistributedTest(unittest.TestCase):
    def setUp(self):
        self.payload = dict(PAYLOAD, vendor_name=sw.YS_VENDOR_NAME, preset="長財布menYS",
                            ys_search="category", ys_distributed=1)
        self.conn = mock.MagicMock()
        self.cur = self.conn.cursor.return_value.__enter__.return_value
        self.cur.fetchone.return_value = ("created",)
        for target in ("write_status", "ys_get", "get_sql_server_connection", "handle_price_change_side_effects"):
            patch = mock.patch.object(sw, target, side_effect=AssertionError(target))
            patch.start()
            self.addCleanup(patch.stop)
        sw.write_status.side_effect = None

    def test_root_is_pending_and_wallet_is_enabled(self):
        from apps.inventory import fetch_active_ebay as fa
        self.cur.fetchall.return_value = [(sw.YS_VENDOR_NAME,)]
        preset = dict(self.payload, category_group="財布メンズ", brand_id=744, default_brand_en="Coach", is_active=True, preset="コーチ長財布menYS")
        del preset["ys_distributed"], preset["ys_search"]
        with mock.patch.object(fa, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(fa, "fetch_scrape_presets", return_value=[preset]), \
             mock.patch.object(fa, "reset_vendor_item_status_for_active_skus"), \
             mock.patch.object(fa, "YS_DISTRIBUTED", True), \
             mock.patch.object(fa, "run_inline_manual_jobs") as inline:
            fa.main([])
        inline.assert_not_called()
        sql, params = self.cur.execute.call_args.args
        self.assertIn("'pending'", sql)
        self.assertEqual(sw.json.loads(params[1]), dict(self.payload, preset="コーチ長財布menYS", brand_id=744, ys_brand_id=744))

    def test_split_first_page_only(self):
        fetch = mock.Mock(return_value=ys_html([ys_item("s", 1)], 1501))
        with self.assertRaises(sw.YsSplitRequired) as exc:
            sw.ys_collect_category(1, 100, 104, fetch=fetch, distributed=True)
        self.assertEqual(exc.exception.args, (100, 104, 1501, 1))
        fetch.assert_called_once()

    def test_last_page_uses_current_total(self):
        first = ys_html([ys_item("s", i) for i in range(30)], 41)
        last = [ys_item("s", i) for i in range(30, 40)]
        fetch = mock.Mock(side_effect=[first, ys_html(last, 40)])
        pages, _, seen, _, _ = sw.ys_collect_category(1, 1, 10000, fetch=fetch, distributed=True)
        self.assertEqual((pages, len(seen)), (2, 40))
        # 実際に最終ページが不足した場合はエラーを維持。
        fetch = mock.Mock(side_effect=[first, ys_html(last, 41)])
        with self.assertRaisesRegex(ValueError, "一覧が途中で終了"):
            sw.ys_collect_category(1, 1, 10000, fetch=fetch, distributed=True)

    def test_exact_limit_and_single_price_overflow(self):
        for total in (1500, 1501):
            def fetch(url):
                return ys_html([ys_item("s", str(i) + url) for i in range(30)], total)
            with mock.patch("builtins.print"):
                pages, _, seen, _, incomplete = sw.ys_collect_category(
                    1, 100, 100, fetch=fetch, distributed=True)
            # 1501: 価格順の1ページ目（商品は使わない）＋おすすめ順50ページ（2026-12-17）
            self.assertEqual((pages, len(seen)), (50 if total == 1500 else 51, 1500))
            self.assertEqual(incomplete, [] if total == 1500 else [(100, 100, total)])

    def finish(self):
        sw.ys_finish_job(self.conn, 17, "lock", self.payload, 1, 0, (100, 104), None)

    def test_children_keep_preset_and_exact_bounds(self):
        self.finish()
        parent, left, right = self.cur.execute.call_args_list
        self.assertIn("locked_at=?", parent.args[0])
        for call, bounds in ((left, (100, 102)), (right, (103, 104))):
            self.assertIn("'pending'", call.args[0])
            self.assertEqual(sw.json.loads(call.args[1]), dict(
                self.payload, parent_job_id=17, ys_min_price=bounds[0], ys_max_price=bounds[1]))
        self.conn.commit.assert_called_once()

    def test_lost_owner_and_second_insert_failure(self):
        self.cur.fetchone.return_value = None
        self.finish()
        self.cur.execute.assert_called_once()
        self.cur.fetchone.return_value = ("created",)
        self.cur.execute.side_effect = [None, None, ValueError("insert failed")]
        with self.assertRaises(ValueError):
            self.finish()
        self.conn.commit.assert_not_called()
        self.assertEqual(self.conn.rollback.call_count, 2)

    def test_worker_routes_distributed_job(self):
        self.conn.cursor.return_value.fetchall.return_value = [
            (17, "fetch_active_ebay", sw.json.dumps(self.payload), None)]
        with mock.patch.object(sw, "selected_method", return_value=sw.sm.REQUESTS), \
             mock.patch("apps.inventory.source_recovery.poll"), \
             mock.patch.object(sw, "sync_playwright"), mock.patch.object(sw, "CHECK_SWAP", False), \
             mock.patch.object(sw, "open_browser_if_needed", return_value=(None, None)), \
             mock.patch.object(sw, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(sw, "remove_status_file"), \
             mock.patch.object(sw, "ys_run_with_timeout", return_value=(1, 0, (100, 104), None)) as run, \
             mock.patch.dict(os.environ, {"ONESHOT": "1"}):
            sw.main()
        run.assert_called_once_with(self.payload, 17, sw.sm.REQUESTS)
        self.assertEqual(self.cur.execute.call_count, 3)

    def test_child_reuses_jpy_bounds_and_saves_before_incomplete(self):
        payload = dict(self.payload, ys_min_price=10000, ys_max_price=10000, category_id=22701)
        item = ys_item("s", "1")
        row, _, _ = sw.ys_check_list_item(item, "s", 22701, 10000, 10000)
        row.update(vendor_page=1, seller_id="s")
        collected = (50, 1501, 1500, [row], {}, {}, [(10000, 10000, 1501)])
        with mock.patch.object(sw, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(sw, "ys_collect_category_items", return_value=collected) as collect, \
             mock.patch.object(sw, "get_vendor_item_dates_batch", return_value={}), \
             mock.patch.object(sw, "get_vendor_item_prices_batch", return_value={}), \
             mock.patch.object(sw, "upsert_vendor_items") as save, \
             self.assertRaises(sw.YsIncomplete):
            sw.run_fetch_active_yahoo_shopping(payload, 17)
        # ys_brand_id の無い（従来のブランドなしの）ジョブはカテゴリー一覧（brand_id=0）。payload の brand_id は使わない
        collect.assert_called_once_with(self.conn, 22701, 10000, 10000, 17, distributed=True, brand_id=0)
        save.assert_called_once()
        self.conn.commit.assert_called_once()

    # ===== 2026-12-16 カテゴリー×ブランド（川島・貴文・谷川③・谷川④） =====

    def test_brand_url_and_plain_url(self):
        self.assertEqual(sw.ys_category_search_url(68080, 5978, 5980, 31, 1058),
                         "https://shopping.yahoo.co.jp/category/68080/1058/brand/?pf=5978&pt=5980&X=2&b=31")
        self.assertEqual(sw.ys_category_search_url(68080, 5978, 5980, 1, 0),
                         "https://shopping.yahoo.co.jp/category/68080/list/?pf=5978&pt=5980&X=2")
        self.assertEqual(sw.ys_category_search_url(68080, 5978, 5980, 1),
                         sw.ys_category_search_url(68080, 5978, 5980, 1, 0))
        # おすすめ順（YS_SORT_RECOMMENDED = None）は X を付けない。価格・ブランド・ページの指定は同じ（2026-12-17）
        self.assertEqual(sw.ys_category_search_url(68080, 5980, 5980, 1, 1058, sort=sw.YS_SORT_RECOMMENDED),
                         "https://shopping.yahoo.co.jp/category/68080/1058/brand/?pf=5980&pt=5980")
        self.assertEqual(sw.ys_category_search_url(68080, 5980, 5980, 31, 0, sort=sw.YS_SORT_RECOMMENDED),
                         "https://shopping.yahoo.co.jp/category/68080/list/?pf=5980&pt=5980&b=31")

    def test_split_reads_brand_url_on_every_page(self):
        urls = []

        def fetch(url):
            urls.append(url)
            return ys_html([ys_item("s", f"{len(urls)}_{i}") for i in range(30)], 45)
        sw.ys_collect_category(68080, 100, 200, fetch=fetch, distributed=True, brand_id=1058)
        self.assertEqual(len(urls), 2)
        self.assertTrue(all(u.startswith("https://shopping.yahoo.co.jp/category/68080/1058/brand/?") for u in urls))
        with self.assertRaises(sw.YsSplitRequired):
            sw.ys_collect_category(68080, 100, 200, fetch=mock.Mock(return_value=ys_html([ys_item("s", 1)], 1501)),
                                   distributed=True, brand_id=1058)

    def test_brand_job_children_keep_brand(self):
        self.payload = dict(self.payload, preset="セイコー腕時計YS", brand_id=1058, ys_brand_id=1058)
        self.finish()
        _, left, right = self.cur.execute.call_args_list
        for call in (left, right):
            child = sw.json.loads(call.args[1])
            self.assertEqual((child["ys_brand_id"], child["preset"], child["parent_job_id"]), (1058, "セイコー腕時計YS", 17))

    def test_brand_job_passes_brand_and_mismatch_is_excluded(self):
        payload = dict(self.payload, ys_min_price=10000, ys_max_price=10000, category_id=22701, ys_brand_id=1058,
                       preset="セイコー腕時計YS")
        collected = (1, 0, 0, [], {}, {}, [])
        with mock.patch.object(sw, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(sw, "ys_collect_category_items", return_value=collected) as collect, \
             mock.patch.object(sw, "upsert_vendor_items"):
            sw.run_fetch_active_yahoo_shopping(payload, 17)
        collect.assert_called_once_with(self.conn, 22701, 10000, 10000, 17, distributed=True, brand_id=1058)
        # 一覧の商品の brandId を照合する
        ok, other, none = (dict(ys_item("s", 1), brandId=1058), dict(ys_item("s", 2), brandId=883), ys_item("s", 3))
        seen = {it["itemId"]: (it, 1) for it in (ok, other, none)}
        with mock.patch.object(sw, "ys_collect_category", return_value=(1, 3, seen, [], [])), \
             mock.patch.object(sw, "ys_shop_check", return_value=(sw.YS_SHOP_OK, "")), \
             mock.patch("builtins.print"):
            _, _, n_seen, rows, excluded, _, _ = sw.ys_collect_category_items(None, 22701, 1, 99999, brand_id=1058)
        self.assertEqual((n_seen, [r["vendor_item_id"] for r in rows]), (3, ["s_1"]))
        self.assertEqual(excluded, {"ブランド不一致": 2})
        # ブランドなしの検索は照合しない（従来どおり）
        with mock.patch.object(sw, "ys_collect_category", return_value=(1, 3, seen, [], [])), \
             mock.patch.object(sw, "ys_shop_check", return_value=(sw.YS_SHOP_OK, "")), \
             mock.patch("builtins.print"):
            rows = sw.ys_collect_category_items(None, 22701, 1, 99999)[3]
        self.assertEqual(len(rows), 3)

    def test_child_brand_items_are_kept(self):
        # 2026-12-16 公開ページ: CITIZEN（883）の一覧に REGUNO（CITIZEN）52874 の商品が入り、絞り込みに isChild=true で出る
        facet = ('{"text":"CITIZEN","url":"https://shopping.yahoo.co.jp/category/1647/883/brand/?X=2","isSelected":true,'
                 '"isSsr":true,"count":60,"rel":"","isChild":false},'
                 '{"text":"REGUNO（CITIZEN）","url":"https://shopping.yahoo.co.jp/category/1647/52874/brand/?X=2","isSelected":false,'
                 '"isSsr":true,"count":18,"rel":"","isChild":true}')
        from apps.common import yahoo_shopping as ys
        self.assertEqual(ys.child_brand_ids(facet), {52874})
        self.assertEqual(ys.child_brand_ids(""), set())
        items = [dict(ys_item("s", 1), brandId=883), dict(ys_item("s", 2), brandId=52874), dict(ys_item("s", 3), brandId=1)]
        html = ys_html(items, 3) + facet
        with mock.patch("builtins.print"):
            _, _, seen, _, _ = sw.ys_collect_category(22701, 1, 99999, fetch=mock.Mock(return_value=html),
                                                      distributed=True, brand_id=883)
        with mock.patch.object(sw, "ys_collect_category", return_value=(1, 3, seen, [], [])), \
             mock.patch.object(sw, "ys_shop_check", return_value=(sw.YS_SHOP_OK, "")), \
             mock.patch("builtins.print"):
            _, _, _, rows, excluded, _, _ = sw.ys_collect_category_items(None, 22701, 1, 99999, brand_id=883)
        self.assertEqual(sorted(r["vendor_item_id"] for r in rows), ["s_1", "s_2"])
        self.assertEqual(excluded, {"ブランド不一致": 1})
        # 子ブランドの印はブランドの検索だけ（ブランドなしの検索では付けない）
        with mock.patch("builtins.print"):
            _, _, seen, _, _ = sw.ys_collect_category(22701, 1, 99999, fetch=mock.Mock(return_value=html), distributed=True)
        self.assertFalse(any("ysChildBrand" in it for it, _ in seen.values()))

    def _save_with_existing(self, payload, existing):
        item = ys_item("s", "1")
        row, _, _ = sw.ys_check_list_item(item, "s", 22701, 10000, 10000)
        row.update(vendor_page=1, seller_id="s")
        collected = (1, 1, 1, [row], {}, {}, [])
        with mock.patch.object(sw, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(sw, "ys_collect_category_items", return_value=collected), \
             mock.patch.object(sw, "get_vendor_item_dates_batch", return_value={}), \
             mock.patch.object(sw, "get_vendor_item_prices_batch", return_value={}), \
             mock.patch.object(sw, "ys_existing_brand_presets", return_value=existing) as look, \
             mock.patch.object(sw, "upsert_vendor_items") as save, \
             mock.patch("builtins.print"):
            sw.run_fetch_active_yahoo_shopping(payload, 17)
        return look, save.call_args.args[1][0]["preset"]

    def test_plain_job_does_not_overwrite_brand_preset(self):
        base = dict(self.payload, ys_min_price=10000, ys_max_price=10000, category_id=22701, preset="スカーフmenYS")
        # ブランドなしのジョブ: 既にブランド別の preset が付いた商品はそのまま
        look, preset = self._save_with_existing(base, {"s_1": "エルメススカーフmenYS"})
        look.assert_called_once()
        self.assertEqual(preset, "エルメススカーフmenYS")
        look, preset = self._save_with_existing(base, {})
        self.assertEqual(preset, "スカーフmenYS")
        # ブランド別のジョブは既存の preset を調べずに自分の preset を書く（旧 preset の商品もブランド別にする）
        look, preset = self._save_with_existing(dict(base, preset="エルメススカーフmenYS", ys_brand_id=77), {})
        look.assert_not_called()
        self.assertEqual(preset, "エルメススカーフmenYS")

    def test_existing_brand_presets_query(self):
        with mock.patch.object(sw, "SIMULATE", False):
            self.cur.fetchall.return_value = [("s_1", "エルメススカーフmenYS")]
            found = sw.ys_existing_brand_presets(self.conn, sw.YS_VENDOR_NAME, "スカーフmenYS", ["s_1", "s_2"])
        self.assertEqual(found, {"s_1": "エルメススカーフmenYS"})
        sql, ids, vn, p1, p2 = self.cur.execute.call_args.args
        self.assertIn("pl.brand_id <> 0", sql)
        self.assertIn("default_brand_en", sql)
        self.assertIn("category_group", sql)
        self.assertEqual((sw.json.loads(ids), vn, p1, p2), (["s_1", "s_2"], sw.YS_VENDOR_NAME, "スカーフmenYS", "スカーフmenYS"))
        self.assertEqual(sw.ys_existing_brand_presets(self.conn, sw.YS_VENDOR_NAME, "x", []), {})

    def test_fetch_active_separates_brand_and_category(self):
        from apps.inventory import fetch_active_ebay as fa
        self.cur.fetchall.return_value = [(sw.YS_VENDOR_NAME,)]
        base = {k: v for k, v in self.payload.items() if k not in ("ys_distributed", "ys_search")}
        base.update(category_group="腕時計", is_active=True)
        acc = dict(base, category_group="アクセサリー", brand_id=1219, default_brand_en="Tiffany & Co.")
        presets = [dict(acc, preset="ティファニーピアスYS"),
                   dict(acc, preset="ピアスYS", brand_id=0, default_brand_en=""),
                   dict(acc, preset="旧ピアスYS", is_active=False),
                   dict(base, preset="腕時計menYS", brand_id=0, default_brand_en=""),
                   dict(base, preset="エルメス腕時計menYS", brand_id=77, default_brand_en="HERMES"),
                   dict(base, preset="旧YS", brand_id=5, default_brand_en="")]
        with mock.patch.object(fa, "get_sql_server_connection", return_value=self.conn), \
             mock.patch.object(fa, "fetch_scrape_presets", return_value=presets), \
             mock.patch.object(fa, "reset_vendor_item_status_for_active_skus"), \
             mock.patch.object(fa, "YS_DISTRIBUTED", True), \
             mock.patch("builtins.print"):
            fa.main([])
        jobs = {sw.json.loads(c.args[1][1])["preset"]: sw.json.loads(c.args[1][1])
                for c in self.cur.execute.call_args_list if "INSERT INTO trx.scrape_job" in c.args[0]}
        self.assertEqual(jobs["ティファニーピアスYS"]["ys_brand_id"], 1219)
        self.assertNotIn("ピアスYS", jobs)
        self.assertNotIn("旧ピアスYS", jobs)
        self.assertNotIn("ys_brand_id", jobs["腕時計menYS"])
        self.assertNotIn("ys_brand_id", jobs["旧YS"])
        self.assertNotIn("エルメス腕時計menYS", jobs)

    def test_timeout_kills_only_child_and_marks_error(self):
        with mock.patch.object(sw.multiprocessing, "get_context") as context, \
             mock.patch.object(sw, "YS_JOB_TIMEOUT_SEC", 0):
            ctx = context.return_value
            ctx.Pipe.return_value = (mock.MagicMock(), mock.MagicMock())
            result = sw.ys_run_with_timeout(self.payload, 17)
            ctx.Process.return_value.kill.assert_called_once()
        sw.ys_finish_job(self.conn, 17, "lock", self.payload, *result)
        self.assertEqual(self.cur.execute.call_args.args[1], "error")
        self.assertIn("[YS TIMEOUT]", result[-1])


class YsCategoryCollectTest(unittest.TestCase):

    def collect(self, totals):
        """totals: {(lo, hi): 総件数}。各範囲は1ページ（商品1件）だけ返す"""
        urls = []

        def fetch(url):
            from urllib.parse import urlparse, parse_qs
            q = parse_qs(urlparse(url).query)
            lo, hi = int(q["pf"][0]), int(q["pt"][0])
            urls.append((lo, hi, int(q.get("b", ["1"])[0])))
            return ys_html([ys_item("s", f"{lo}-{hi}")], totals[(lo, hi)])
        with mock.patch.object(sw, "write_status"), mock.patch("builtins.print"):
            got = sw.ys_collect_category(22701, 100, 103, fetch=fetch)
        return got, urls

    def test_split_price_until_under_limit(self):
        (pages, total, seen, leaves, incomplete), urls = self.collect(
            {(100, 103): 2000, (100, 101): 900, (102, 103): 1100})
        self.assertEqual(total, 2000)
        self.assertEqual([(lo, hi) for lo, hi, _ in leaves], [(100, 101), (102, 103)])
        self.assertEqual(incomplete, [])
        self.assertEqual(urls[0], (100, 103, 1))
        self.assertIn("s_100-101", seen)

    def test_one_yen_range_over_limit_is_incomplete(self):
        totals = {(100, 103): 4000, (100, 101): 3000, (102, 103): 1000, (100, 100): 1600, (101, 101): 1400}
        (_p, _t, _s, leaves, incomplete), _u = self.collect(totals)
        self.assertEqual(incomplete, [(100, 100, 1600)])
        self.assertIn((100, 100, 1600), leaves)

    def test_long_id_skipped_without_losing_other_items(self):
        items = [ys_item("s", "a" * (n - 2)) for n in (50, 51, 101, 49)]
        seen = {it["itemId"]: (it, 1) for it in items}
        with mock.patch.object(sw, "ys_collect_category", return_value=(1, 4, seen, [], [])), \
             mock.patch.object(sw, "ys_shared_shop_check", return_value=(sw.YS_SHOP_OK, "")), \
             mock.patch("builtins.print") as log:
            result = sw.ys_collect_category_items(None, 22701, 1, 20000, distributed=True)
        self.assertEqual([r["vendor_item_id"] for r in result[3]], [items[0]["itemId"], items[3]["itemId"]])
        self.assertEqual(result[4], {"商品ID50文字超": 2})
        self.assertEqual(sum("[YS SKIP]" in str(c) for c in log.call_args_list), 2)

    def test_saved_long_ids_not_published(self):
        from apps.publish import publish_ebay as pe
        for sql in (pe.TAKE_ONE_SQL, pe.TAKE_ONE_NO_YS_SQL):
            self.assertIn("t.vendor_name <> N'Yahoo!ショッピング' OR LEN(t.vendor_item_id) <= 50", sql)
        with mock.patch.object(pe, "get_sql_server_connection") as connect:
            self.assertEqual(pe.publish_one_sku("test", "s_" + "a" * 49), 2)
            connect.assert_not_called()

    def test_used_only_and_brand_routing_for_all_accounts(self):
        from apps.publish import publish_ebay as pe
        for sql in (pe.TAKE_ONE_SQL, pe.TAKE_ONE_NO_YS_SQL, pe.YS_PROBE_SQL):
            self.assertIn("t.item_condition_id BETWEEN 2 AND 4", sql)
            self.assertIn("pl.brand_id > 0", sql)
            self.assertIn("pl.category_group NOT IN (N'アクセサリー'", sql)
            self.assertNotIn("@ys_brand_only", sql)
        for group, flag in (("川島","pl.brand_id > 0"), ("BUZZ","pl.brand_id > 0")):
            conn = mock.MagicMock()
            cur = conn.cursor.return_value.__enter__.return_value
            cur.description = [("cand_count",), ("rakuma_paused_count",)]
            cur.fetchone.return_value = (0, 0)
            with mock.patch.object(pe, "ys_publish_paused", return_value=False), \
                 mock.patch("builtins.print"):
                self.assertIsNone(pe.take_one_vendor_item(conn, group, "pc", group))
            self.assertIn(flag, cur.execute.call_args.args[0])

    def test_genre_by_category_path(self):
        row, reason, _ = sw.ys_check_list_item(ys_item("s", "1"), "s", 22701, 5000, 20000)
        self.assertIsNone(reason)
        row, reason, _ = sw.ys_check_list_item(ys_item("s", "1", cat_ids="13457,2495"), "s", 22701, 5000, 20000)
        self.assertEqual(reason, "ジャンル不一致")


class YsInvoiceAccessTest(unittest.TestCase):
    def setUp(self):
        from contextlib import ExitStack
        stack = ExitStack()
        self.addCleanup(stack.close)
        for patch in (mock.patch.object(sw, "LOG_DIR", stack.enter_context(tempfile.TemporaryDirectory())),
                      mock.patch.object(sw, "YS_WEB_INTERVAL_SEC", 0),
                      mock.patch.object(sw, "_ys_last_access", 0),
                      mock.patch.object(sw.socket, "gethostname", return_value="x162-43-29-154")):
            stack.enter_context(patch)
        self.get = stack.enter_context(mock.patch.object(sw.requests, "get"))
        self.response = self.get.return_value
        self.response.status_code = 200
        self.response.headers = {}
        self.response.text = ('<script id="__NEXT_DATA__">{"props":{"pageProps":'
                              '{"seller":{"id":"shop-1"},"bcpf":{"registrationNo":"T1234567890123"}}}}</script>')

    def test_only_invoice_on_workers(self):
        for host in ("Hp-PC", "x162-43-29-154", "mouse"):
            with mock.patch.object(sw.socket, "gethostname", return_value=host):
                self.assertEqual(sw.ys_fetch_invoice("shop-1")[1], "T1234567890123")
                self.assertFalse(self.get.call_args.kwargs["allow_redirects"])
                if host != "mouse":
                    with self.assertRaises(sw.requests.RequestException):
                        sw.ys_fetch_cancel_ratio("shop-1", "abc")
        self.assertEqual(self.get.call_count, 3)
        with self.assertRaises(ValueError):
            sw.ys_fetch_invoice("../shop")
        self.response.status_code = 302
        with self.assertRaises(sw.requests.RequestException):
            sw.ys_fetch_invoice("shop-1")

    def test_invoice_pause(self):
        self.response.status_code = 489
        self.response.raise_for_status.side_effect = sw.requests.HTTPError()
        with self.assertRaises(sw.requests.HTTPError):
            sw.ys_fetch_invoice("shop-1")
        with self.assertRaisesRegex(sw.requests.RequestException, "停止中"):
            sw.ys_fetch_invoice("shop-2")
        self.get.assert_called_once()

    def test_retry_after(self):
        self.response.headers = {"Retry-After": "60"}
        sw.ys_fetch_invoice("shop-1")
        with self.assertRaisesRegex(sw.requests.RequestException, "停止中"):
            sw.ys_fetch_invoice("shop-2")
        self.get.assert_called_once()


class YsShopCheckTest(unittest.TestCase):

    def test_judge(self):
        self.assertEqual(sw.ys_shop_judge("T7012702009518", 0.017)[0], sw.YS_SHOP_OK)
        self.assertEqual(sw.ys_shop_judge("T7012702009518", 0)[0], sw.YS_SHOP_OK)
        self.assertEqual(sw.ys_shop_judge(None, 0.0)[0], sw.YS_SHOP_NG)
        self.assertEqual(sw.ys_shop_judge("T7012702009518", 5)[0], sw.YS_SHOP_NG)
        self.assertEqual(sw.ys_shop_judge("T7012702009518", None)[0], sw.YS_SHOP_HOLD)

    class Conn:
        def __init__(self, rows):
            self.rows, self.sql, self.commits = rows, [], 0

        def cursor(self):
            conn = self

            class Cur:
                rowcount = 1

                def __enter__(self):
                    return self

                def __exit__(self, *a):
                    return False

                def execute(self, sql, *params):
                    conn.sql.append((sql.strip().split()[0], params))

                def fetchall(self):
                    return conn.rows
            return Cur()

        def commit(self):
            self.commits += 1

    def check(self, rows, invoice=None, failure=None):
        conn = self.Conn(rows)
        item = {"vendor_item_id": "shop1_code1", "item_condition_id": None}
        with mock.patch.object(sw, "ys_fetch_invoice", return_value=({"name": "N"}, invoice),
                               side_effect=failure) as fetch_invoice, \
             mock.patch.object(sw, "ys_fetch_cancel_ratio", return_value=(0.0, 2)) as fetch_ratio:
            got = sw.ys_shop_check(conn, "shop1", item)
        return got, conn, fetch_invoice, fetch_ratio

    def test_existing_ys_row_uses_db_values(self):
        got, conn, invoice, ratio = self.check([(sw.YS_VENDOR_NAME, "T1234567890123", 1.2, 0, 1)])
        self.assertEqual(got[0], sw.YS_SHOP_OK)
        invoice.assert_not_called()
        ratio.assert_not_called()
        self.assertEqual([s for s, _ in conn.sql], ["SELECT"])

    def test_same_id_of_other_vendor_is_hold(self):
        got, _, invoice, ratio = self.check([("ラクマ", None, None, 0, 0)])
        self.assertEqual(got[0], sw.YS_SHOP_HOLD)
        invoice.assert_not_called()
        ratio.assert_not_called()

    def test_new_shop_inserted_then_judged(self):
        got, conn, invoice, ratio = self.check([])
        self.assertEqual(got, (sw.YS_SHOP_NG, "インボイス登録なし"))
        self.assertEqual([s for s, _ in conn.sql], ["SELECT", "INSERT"])
        invoice.assert_called_once_with("shop1")
        ratio.assert_not_called()

    def test_unreadable_shop_is_hold_without_insert(self):
        got, conn, _, ratio = self.check([], failure=ValueError("取得失敗"))
        self.assertEqual(got[0], sw.YS_SHOP_HOLD)
        ratio.assert_not_called()
        self.assertEqual([s for s, _ in conn.sql], ["SELECT"])

    def test_expired_ratio_only(self):
        got, _, invoice, ratio = self.check([(sw.YS_VENDOR_NAME, "T1234567890123", 5.1, 0, 0)])
        invoice.assert_not_called()
        ratio.assert_called_once_with("shop1", "code1")
        self.assertEqual(got[0], sw.YS_SHOP_OK)


class YsPublishPauseTest(unittest.TestCase):
    def test_daily_stop_all_windows_hosts(self):
        from apps.publish import publish_ebay as pe
        from datetime import date
        from pathlib import Path
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pe, "_PROJECT_ROOT", Path(tmp)), \
             mock.patch.object(pe, "_ys_last_access", 0), \
             mock.patch.object(pe.socket, "gethostname", return_value="hp-pc") as host, \
             mock.patch.object(pe.ys, "jst_today", return_value=date(2026, 12, 12)) as day, \
             mock.patch.object(pe.requests, "get", return_value=mock.Mock(status_code=489)) as get:
            self.assertFalse(pe.ys_publish_paused())
            self.assertEqual(pe._ys_get("https://example.invalid/").status_code, 489)
            self.assertTrue(pe.ys_publish_paused())
            with self.assertRaises(RuntimeError):
                pe._ys_get("https://example.invalid/")
            get.assert_called_once()
            conn = mock.MagicMock()
            cur = conn.cursor.return_value.__enter__.return_value
            cur.description = [(key,) for key in ("cand_count", "rakuma_paused_count", "ys_paused_count")]
            cur.fetchone.return_value = (0, 0, 42)
            self.assertIs(pe.take_one_vendor_item(conn, "川島", "vps", "川島"), pe.TAKE_YS_PAUSED)
            self.assertIn("DECLARE @skip_ys BIT = 1;", cur.execute.call_args.args[0])
            self.assertIn("DECLARE @skip_ys BIT = 0;", pe.TAKE_ONE_SQL)
            for name in ("MOUSE", "hp-pc"):
                host.return_value = name
                with mock.patch.object(pe.time, "sleep"):
                    for age in (300, 3600, 7200):
                        with mock.patch.object(pe.time, "time", return_value=pe.time.time() + age):
                            self.assertTrue(pe.ys_pause_is_final())
                            with self.assertRaises(pe.YsPublishPaused):
                                pe._ys_get("https://example.invalid/")
            get.assert_called_once()
            day.return_value = date(2026, 12, 13)
            self.assertFalse(pe.ys_publish_paused())


class YsVpsPauseScopeTest(unittest.TestCase):
    def test_vps_489_releases_claim_without_marking_sku_failed(self):
        from pathlib import Path
        from apps.publish import publish_ebay as pe
        conn = mock.MagicMock()
        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(pe, "_PROJECT_ROOT", Path(tmp)),
            mock.patch.dict(os.environ, {"YS_PUBLISH_VPS": "1"}),
            mock.patch.object(pe.socket, "gethostname", return_value="vps"),
            mock.patch.object(pe.requests, "get", return_value=mock.Mock(status_code=489, headers={})),
            mock.patch.object(pe.time, "sleep"),
            mock.patch.object(pe, "upsert_vendor_item") as save,
            mock.patch.object(pe, "release_vendor_item") as release,
        ):
            result = pe.heavy_check_detail(conn, None, "", "s_1", "p", pe.YS_VENDOR_NAME,
                                          "", "", None, "", "", "", {}, 0, 0, 0, None, None)
            self.assertIsNone(result[0])
            release.assert_called_once_with(conn, pe.YS_VENDOR_NAME, "s_1")
            save.assert_not_called()

    def test_day_cycle_and_explicit_server_deadline(self):
        from datetime import date
        from pathlib import Path
        from apps.inventory import check_remaining_ebay as cr
        from apps.publish import publish_ebay as pe
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(pe, "_PROJECT_ROOT", Path(tmp)), \
             mock.patch.object(cr, "PROJECT_ROOT", Path(tmp)), \
             mock.patch.dict(os.environ, {"YS_PUBLISH_VPS": "1", "YS_REMAINING_CYCLE_START": "100000"}), \
             mock.patch.object(pe.socket, "gethostname", return_value="vps"), \
             mock.patch.object(pe.ys, "jst_today", return_value=date(2026, 12, 14)) as day, \
             mock.patch.object(pe.time, "time", return_value=100001) as clock, \
             mock.patch.object(pe.time, "sleep"), mock.patch.object(pe.requests, "get") as get:
            url = "https://example.invalid/"
            get.return_value = mock.Mock(status_code=489, headers={})
            pe._ys_get(url)
            self.assertFalse(cr._ys_remaining_paused())
            for seconds in (300, 3600, 7200):
                clock.return_value = 100001 + seconds
                with self.assertRaises(RuntimeError):
                    pe._ys_get(url)
            get.assert_called_once()
            day.return_value = date(2026, 12, 15)
            self.assertFalse(pe.ys_publish_paused())
            with self.assertRaises(cr.YsRemainingPaused):
                cr._ys_get(url)
            self.assertFalse(pe.ys_publish_paused())
            clock.return_value += 5
            with mock.patch.dict(os.environ, {"YS_REMAINING_CYCLE_START": str(clock.return_value)}):
                self.assertFalse(cr._ys_remaining_paused())
            clock.return_value += 7200
            self.assertTrue(cr._ys_remaining_paused())
            os.environ["YS_REMAINING_CYCLE_START"] = str(clock.return_value)
            self.assertFalse(cr._ys_remaining_paused())
            get.return_value.headers = {"Retry-After": "600"}
            pe._ys_get(url)
            self.assertTrue(cr._ys_remaining_paused())
            day.return_value = date(2026, 12, 16)
            self.assertTrue(pe.ys_publish_paused())
            clock.return_value += 600
            self.assertFalse(cr._ys_remaining_paused())
            self.assertFalse(pe.ys_publish_paused())
            from email.utils import formatdate
            get.return_value.headers = {"Retry-After": formatdate(clock.return_value + 900, usegmt=True)}
            with self.assertRaises(cr.YsRemainingPaused):
                cr._ys_get(url)
            self.assertTrue(pe.ys_publish_paused())
            clock.return_value += 900
            self.assertFalse(pe.ys_publish_paused())
            self.assertTrue(cr._ys_remaining_paused())


class YsRemainingWorkerTest(unittest.TestCase):
    def test_no_quota_and_489_returns_unfinished_item_to_mouse(self):
        from pathlib import Path
        from apps.inventory import check_remaining_ebay as cr
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(cr, "PROJECT_ROOT", Path(tmp)), \
             mock.patch.object(cr.socket, "gethostname", return_value="vps") as host:
            path = cr._ys_last_489_path()
            path.parent.mkdir()
            url = "https://example.invalid/"
            with mock.patch.object(cr.requests, "get", return_value=mock.Mock(status_code=200)) as get, \
                 mock.patch.object(cr.time, "sleep"):
                for _ in range(5):
                    self.assertEqual(cr._ys_get(url).status_code, 200)
                get.return_value.status_code = 489
                with self.assertRaises(cr.YsRemainingPaused):
                    cr._ys_get(url)
                with self.assertRaises(cr.YsRemainingPaused):
                    cr._ys_get(url)
                self.assertEqual(get.call_count, 6)
                with mock.patch.object(cr.time, "time", return_value=cr.ys.access_pauses(path)[0] + 3600):
                    get.return_value.status_code = 200
                    self.assertEqual(cr._ys_get(url).status_code, 200)
            conn, page = mock.MagicMock(), mock.MagicMock()
            row = dict(vendor_name=cr.YS_VENDOR_NAME, vendor_item_id="s_1")
            with mock.patch.object(cr, "check_ys_item_status", side_effect=cr.YsRemainingPaused()), \
                 mock.patch.object(cr, "handle_listing_delete") as end, mock.patch.object(cr, "sync_ys_lt") as lt:
                cr.process_status_and_sync(conn, page, None, row, "vps")
            sql, *args = conn.cursor.return_value.__enter__.return_value.execute.call_args.args
            self.assertIn("remaining_check_lock=NULL", sql)
            self.assertEqual(args, [cr.YS_VENDOR_NAME, "s_1", "vps"])
            end.assert_not_called()
            lt.assert_not_called()
            host.return_value = "mouse"
            self.assertFalse(cr._ys_remaining_paused())


class YsVariationLtTest(unittest.TestCase):
    def test_count_combinations_including_sold_out(self):
        item = ys_item("s", "1")
        self.assertIsNone(sw.ys.option_count(item))
        item["quickView"] = {"isVariation": False, "stock": {"items": []}}
        nodes = item["quickView"]["stock"]["items"]
        self.assertEqual(sw.ys.option_count(item), 0)
        nodes.append({"type": "黒", "items": [{"type": "M"}]})
        self.assertEqual(sw.ys.option_count(item), 1)
        nodes[0]["items"].append({"type": "L", "text": "売切れ"})
        self.assertEqual(sw.ys.option_count(item), 2)
        self.assertEqual(sw.ys_check_list_item(item, "s", 22701, 1, 20000)[1], "複数選択肢")
        nodes.append({})
        self.assertIsNone(sw.ys.option_count(item))

    def test_single_sku_and_cross_page(self):
        item = {"individualItemList": [], "applicablePrice": 39600}
        self.assertFalse(sw.ys.variant_reason(item))
        self.assertTrue(sw.ys.variant_reason(dict(item, multipleVariations={"axisCount": 2})))
        sku = {"skuId": "90535-bkc", "price": None, "stock": {"quantity": 1, "isAvailable": True},
               "image": {"isMainImage": True}}
        item["individualItemList"] = [sku]
        self.assertFalse(sw.ys.variant_reason(item))
        self.assertTrue(sw.ys.variant_reason(dict(item, multipleVariations={"axisCount": 1})))
        for image in ({}, {"isMainImage": False}):
            self.assertFalse(sw.ys.variant_reason(dict(item, individualItemList=[dict(sku, image=image)])))
        for change in ({"price": 45000}, {"stock": {"quantity": 0}},
                       {"needsReload": True}, {"isPreOrder": True}):
            self.assertTrue(sw.ys.variant_reason(dict(item, individualItemList=[dict(sku, **change)])))

    def test_lt_bounds_and_dates(self):
        from datetime import date
        today = date(2026, 12, 11)
        self.assertEqual([sw.ys.handling_days(n) for n in [None, -1, 0, 3, 4, 7, 8]],
                         [None, None, 5, 5, 10, 10, None])
        for text, expected in [("1日以内に発送", 3), ("1〜3日以内に発送", 5),
                               ("3〜5日以内に発送", 7), ("7日以内に発送", 9),
                               ("1〜3日以内に発送（休業日を除く）", 7),
                               ("24時までの注文で12/16〜12/18の間に発送予定", 9),
                               ("最短12/17お届け", 6), ("発送日情報なし", None),
                               ("24時までの注文で翌日発送", 3), ("翌日発送（休業日を除く）", 5),
                               ("翌日発送不可", None), ("入荷後に翌日発送", None)]:
            self.assertEqual(sw.ys.estimate_days(text, today), expected, text)
        self.assertEqual(sw.ys.estimate_days("最短1/2お届け", date(2026, 12, 31)), 2)
        for message, expected in [("24時までの注文で12/16までに発送予定", 6),
                                  ("13時までの注文で12/21までに発送予定", 11),
                                  ("12/16までに発送不可", None)]:
            self.assertEqual(sw.ys.detail_days({"delivery": {"messageText": message}}, date(2026, 12, 12))[0], expected)
        delivery = {"methodList": [{"shortestDate": "20261217"}], "messageText": "1日以内に発送"}
        self.assertEqual(sw.ys.detail_days({"delivery": delivery}, today)[0], 6)
        delivery["methodList"][0]["shortestDate"] = "20260231"
        self.assertIsNone(sw.ys.detail_days({"delivery": delivery}, today)[0])

    def test_remaining_only_ends_confirmed_long_delivery(self):
        stdout, stderr = sys.stdout, sys.stderr
        with mock.patch.dict(os.environ, {"NOSTOCK_LOG_DIR": _TMP.name}):
            from apps.inventory import check_remaining_ebay as cr
        if sys.stdout is not stdout:
            sys.stdout, sys.stderr = stdout, stderr
            cr._log_file.close()
        row = dict(vendor_item_id="shop_1", vendor_name=cr.YS_VENDOR_NAME, account="test",
                   listing_id="12", has_preset=True, preset="長財布menYS")
        def invoke(days, marker=None):
            def status(url, *, detail):
                detail.update(days=days, lt=sw.ys.handling_days(days), text="test")
                return ("販売中", 10000) if days is not None else ("判定不可", None)
            with mock.patch.object(cr, "check_ys_item_status", side_effect=status), \
                 mock.patch.object(cr, "sync_ys_lt") as sync, \
                 mock.patch.object(cr, "handle_listing_delete") as end, \
                 mock.patch.object(cr, "handle_listing_price_update") as price, \
                 mock.patch.object(cr, "get_vendor_item_price", return_value=10000), \
                 mock.patch.object(cr, "update_vendor_item_price_and_status"), \
                 mock.patch.object(cr, "ops_stats") as stats, mock.patch("builtins.print"):
                stats.take_pending.return_value = ("", 0)
                conn = mock.MagicMock()
                cr.process_status_and_sync(conn, mock.Mock(), None,
                    dict(row, retry_pass=bool(marker), retry_reason=marker), "test")
                price.assert_not_called()
                return sync, end, conn
        for days, marker in [(8, None), (8, cr.YS_WAIT_404), (8, cr.RETRY_WAIT_MARK), (None, cr.YS_WAIT_LT)]:
            sync, end, conn = invoke(days, marker)
            end.assert_not_called()
            sync.assert_not_called()
            if marker is None:
                self.assertEqual(conn.cursor.return_value.__enter__.return_value.execute.call_args.args[1][0],
                                 cr.YS_WAIT_LT)
        sync, end, _ = invoke(8, cr.YS_WAIT_LT)
        self.assertEqual(end.call_args.args[-1], "納期超過")
        sync.assert_not_called()
        for days, lt in [(3, 5), (4, 10), (7, 10)]:
            sync, end, _ = invoke(days, cr.YS_WAIT_LT)
            end.assert_not_called()
            self.assertEqual(sync.call_args.args[-1], lt)

    def test_policy_pair(self):
        policies = {"fulfillment_policy_id": "123", "ys_lt10_policy_id": "456"}
        self.assertEqual(sw.ys.policy_id(policies, 5), "123")
        self.assertEqual(sw.ys.policy_id(policies, 10), "456")
        with self.assertRaises(ValueError):
            sw.ys.policy_id({"fulfillment_policy_id": "123"}, 10)

    def test_offer_update_guard_and_preservation(self):
        from apps.adapters import ebay_api as api
        offer = {"offerId": "1", "sku": "s_a", "marketplaceId": "EBAY_US", "format": "FIXED_PRICE",
                 "listing": {"listingStatus": "ACTIVE", "listingId": "11"}, "status": "PUBLISHED",
                 "listingPolicies": {"fulfillmentPolicyId": "5", "paymentPolicyId": "22", "returnPolicyId": "33"},
                 "availableQuantity": 1, "categoryId": "3", "merchantLocationKey": "Default",
                 "pricingSummary": {"price": {"value": "123.00", "currency": "USD"}}}
        def put(token, offer_id, body):
            self.assertEqual(body["listingPolicies"]["paymentPolicyId"], "22")
            self.assertEqual(body["pricingSummary"], offer["pricingSummary"])
            self.assertEqual(body["availableQuantity"], 1)
            offer["listingPolicies"] = body["listingPolicies"]
            return True, {}
        with mock.patch.object(api, "get_access_token_new", return_value="token"), \
             mock.patch.object(api, "_inventory_find_offer_by_sku", return_value={"kind": "found", "offer_id": "1"}), \
             mock.patch.object(api, "_inventory_get_offer", return_value=offer), \
             mock.patch.object(api, "_inventory_put_offer", side_effect=put) as update, \
             mock.patch.object(api, "_inventory_publish_offer") as publish:
            args = ("a", "s_a", "11", {"5", "10"})
            self.assertTrue(api.sync_ys_offer_policy(*args, "10"))
            self.assertFalse(api.sync_ys_offer_policy(*args, "10"))
            self.assertTrue(api.sync_ys_offer_policy(*args, "5"))
            del offer["availableQuantity"]
            stock = {"quantity": 1, "allocationByFormat": {"fixedPrice": 1}}
            inv = {"sku": "s_a", "availability": {"shipToLocationAvailability": stock}}
            with mock.patch.object(api.requests, "get") as get:
                get.return_value.status_code = 200
                get.return_value.json.return_value = inv
                for q, fixed, sku in [(0, 1, "s_a"), (1, 0, "s_a"), (1, 1, "other")]:
                    stock["quantity"], stock["allocationByFormat"]["fixedPrice"], inv["sku"] = q, fixed, sku
                    with self.assertRaises(RuntimeError):
                        api.sync_ys_offer_policy(*args, "10")
                inv["sku"] = "s_a"
                get.return_value.status_code = 503
                with self.assertRaises(RuntimeError):
                    api.sync_ys_offer_policy(*args, "10")
                get.return_value.status_code = 200
                self.assertEqual(update.call_count, 2)
                def put_inherited(token, offer_id, body):
                    self.assertNotIn("availableQuantity", body)
                    offer["listingPolicies"] = body["listingPolicies"]
                    return True, {}
                update.side_effect = put_inherited
                self.assertTrue(api.sync_ys_offer_policy(*args, "10"))
            offer["listing"]["listingId"] = "22"
            with self.assertRaises(RuntimeError):
                api.sync_ys_offer_policy(*args, "10")
            self.assertEqual(update.call_count, 3)
            publish.assert_not_called()


def ys_zero_html(code="zeroMatchCategory", results="null", error=True):
    """検索0件の応答（2026-12-16 実測の形）。results="null"/"missing"、error=False で searchError なし。"""
    import json
    bff = {"searchHeader": {}}
    if results == "null":
        bff["searchResults"] = None
    if error:
        bff["searchError"] = {"queryMessage": "", "errorCode": code, "reSearchInfo": {"conditions": []}}
    data = {"props": {"initialState": {"bff": bff}}}
    return f'<script id="__NEXT_DATA__" type="application/json">{json.dumps(data)}</script>'


class YsZeroMatchTest(unittest.TestCase):
    """カテゴリー一覧の検索0件（searchResults=null + zeroMatchCategory）だけを正常0件にする。"""

    def setUp(self):
        for target, value in (("write_status", None), ("print", None)):
            patch = mock.patch.object(sw, target) if target != "print" else mock.patch("builtins.print")
            patch.start()
            self.addCleanup(patch.stop)

    def test_parse_zero_match_only_when_allowed(self):
        self.assertEqual(sw.ys_parse_search_page(ys_zero_html(), allow_zero_match=True), ([], 0))
        with self.assertRaises(TypeError):
            sw.ys_parse_search_page(ys_zero_html())  # 既定（2ページ目以降）は従来どおり例外

    def test_parse_unknown_null_missing_or_other_code_stays_error(self):
        for html, exc in ((ys_zero_html(error=False), TypeError),
                          (ys_zero_html(code="zeroMatchKeyword"), TypeError),
                          (ys_zero_html(code=None), TypeError),
                          (ys_zero_html(results="missing"), KeyError)):
            with self.assertRaises(exc):
                sw.ys_parse_search_page(html, allow_zero_match=True)

    def test_parse_normal_page_unchanged(self):
        html = ys_html([ys_item("s", 1), ys_item("s", 2)], 2)
        self.assertEqual(sw.ys_parse_search_page(html, allow_zero_match=True), sw.ys_parse_search_page(html))
        self.assertEqual(len(sw.ys_parse_search_page(html)[0]), 2)

    def test_distributed_zero_range_finishes_with_zero(self):
        fetch = mock.Mock(return_value=ys_zero_html())
        pages, total, seen, leaves, incomplete = sw.ys_collect_category(1647, 7261, 7261, fetch=fetch, distributed=True)
        self.assertEqual((pages, total, seen, leaves, incomplete), (1, 0, {}, [(7261, 7261, 0)], []))
        fetch.assert_called_once()

    def test_zero_match_on_later_page_is_error_not_truncation(self):
        first = ys_html([ys_item("s", i) for i in range(30)], 41)
        for distributed in (True, False):
            # 2ページ目の null は同じURLを1回だけ取り直す（2026-12-17）。取り直しても null なら従来どおり例外
            fetch = mock.Mock(side_effect=[first, ys_zero_html(), ys_zero_html()])
            with mock.patch.object(sw.time, "sleep"), self.assertRaises(TypeError):
                sw.ys_collect_category(1, 1, 10000, fetch=fetch, distributed=distributed)
            self.assertEqual(fetch.call_count, 3)

    def test_split_keeps_items_of_other_ranges(self):
        from urllib.parse import urlparse, parse_qs

        def fetch(url):
            q = parse_qs(urlparse(url).query)
            lo, hi = int(q["pf"][0]), int(q["pt"][0])
            if (lo, hi) == (100, 103):
                return ys_html([ys_item("s", "root")], 2000)
            if (lo, hi) == (100, 101):
                return ys_zero_html()
            return ys_html([ys_item("s", f"{lo}-{hi}")], 1)
        pages, total, seen, leaves, incomplete = sw.ys_collect_category(22701, 100, 103, fetch=fetch)
        self.assertEqual(total, 2000)
        self.assertIn("s_102-103", seen)
        self.assertIn((100, 101, 0), leaves)
        self.assertEqual(incomplete, [])

    def test_store_search_zero_first_page(self):
        with mock.patch.object(sw, "ys_get", return_value=mock.Mock(text=ys_zero_html())):
            self.assertEqual(sw.ys_collect("s", 1, 100, 200), (1, 0, 0, [], {}))

    def test_zero_job_finishes_done_without_marking_anything(self):
        payload = dict(PAYLOAD, vendor_name=sw.YS_VENDOR_NAME, preset="腕時計menYS", category_id=1647,
                       ys_search="category", ys_distributed=1, ys_min_price=7261, ys_max_price=7261)
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = ("created",)
        with mock.patch.object(sw, "get_sql_server_connection", return_value=conn), \
             mock.patch.object(sw, "ys_get", return_value=mock.Mock(text=ys_zero_html())), \
             mock.patch.object(sw, "ys_mark_excluded") as excluded, \
             mock.patch.object(sw, "handle_price_change_side_effects", side_effect=AssertionError), \
             mock.patch.object(sw, "upsert_vendor_items") as save:
            result = sw.run_fetch_active_yahoo_shopping(payload, 17)
        self.assertEqual(result, (1, 0))
        excluded.assert_called_once_with(conn, {})
        save.assert_called_once()
        self.assertEqual(save.call_args.args[1], [])  # 0件: 販売中・売切とも書かない
        cur.execute.assert_not_called()  # listings 照会・YS 追加 UPDATE なし
        sw.ys_finish_job(conn, 17, "lock", payload, *result, None, None)
        self.assertEqual(cur.execute.call_args.args[1], "done")


class YsPageRefetchTest(unittest.TestCase):
    """検索ページ単位の再取得（2026-12-17。job 9350592 の途中ページ searchResults=null、job 9351063 の HTTP 500）。"""

    TOTAL = 95  # start=1,31,61,91 の4ページ

    def setUp(self):
        for target in ("write_status",):
            patch = mock.patch.object(sw, target)
            patch.start()
            self.addCleanup(patch.stop)
        printer = mock.patch("builtins.print")
        self.print = printer.start()
        self.addCleanup(printer.stop)
        sleeper = mock.patch.object(sw.time, "sleep")
        self.sleep = sleeper.start()
        self.addCleanup(sleeper.stop)

    @staticmethod
    def start_of(url):
        from urllib.parse import urlparse, parse_qs
        return int(parse_qs(urlparse(url).query).get("b", ["1"])[0])

    def page(self, start):
        n = min(30, self.TOTAL - start + 1)
        return ys_html([ys_item("s", f"{start}-{i}") for i in range(n)], self.TOTAL)

    def make_fetch(self, faults):
        """faults: {start: [1回目の結果, 2回目の結果, ...]}。結果は "ok" / html 文字列 / 例外。"""
        calls = {}

        def fetch(url):
            start = self.start_of(url)
            calls[start] = calls.get(start, 0) + 1
            plan = faults.get(start, [])
            outcome = plan[calls[start] - 1] if calls[start] <= len(plan) else "ok"
            if isinstance(outcome, BaseException):
                raise outcome
            return self.page(start) if outcome == "ok" else outcome
        return fetch, calls

    @staticmethod
    def http_error(status):
        import requests
        resp = requests.models.Response()
        resp.status_code = status
        resp.url = "https://shopping.yahoo.co.jp/category/1617/list/"
        return requests.HTTPError(f"{status} Server Error", response=resp)

    def logs(self):
        return [" ".join(str(a) for a in c.args) for c in self.print.call_args_list]

    def test_null_mid_page_then_ok_keeps_pages_without_duplicates(self):
        for distributed in (True, False):
            with self.subTest(distributed=distributed):
                self.sleep.reset_mock(); self.print.reset_mock()
                fetch, calls = self.make_fetch({61: [ys_zero_html(), "ok"]})
                pages, total, seen, leaves, incomplete = sw.ys_collect_category(
                    1617, 41651, 42774, fetch=fetch, distributed=distributed)
                self.assertEqual(calls, {1: 1, 31: 1, 61: 2, 91: 1})
                self.assertEqual((pages, total, len(seen), leaves, incomplete), (4, 95, 95, [(41651, 42774, 95)], []))
                self.assertEqual(seen["s_61-0"][1], 3)  # 取り直したページも3ページ目として数える
                self.sleep.assert_called_once_with(sw.YS_PAGE_REFETCH_WAIT_SEC)
                log = self.logs()
                self.assertTrue(any("[YS REFETCH] start=61" in m and "errorCode=zeroMatchCategory" in m for m in log))
                self.assertTrue(any("[YS REFETCH OK] start=61 items=30" in m for m in log))

    def test_null_without_error_code_logs_none(self):
        fetch, calls = self.make_fetch({31: [ys_zero_html(error=False), "ok"]})
        sw.ys_collect_category(1617, 1, 100, fetch=fetch, distributed=True)
        self.assertEqual(calls[31], 2)
        self.assertTrue(any("errorCode=None" in m for m in self.logs()))

    def test_http_500_then_ok_on_any_page(self):
        for start in (1, 61, 91):
            with self.subTest(start=start):
                self.sleep.reset_mock()
                fetch, calls = self.make_fetch({start: [self.http_error(500), "ok"]})
                pages, total, seen, _, _ = sw.ys_collect_category(1617, 19800, 19800, fetch=fetch, distributed=True)
                self.assertEqual((pages, total, len(seen)), (4, 95, 95))
                self.assertEqual(calls[start], 2)
                self.assertEqual(sum(calls.values()), 5)
                self.sleep.assert_called_once_with(3)
                self.assertTrue(any(f"[YS REFETCH] start={start} 理由=HTTP 500" in m for m in self.logs()))

    def test_second_failure_goes_to_job_error(self):
        cases = (([ys_zero_html(), ys_zero_html()], TypeError),
                 ([self.http_error(500), self.http_error(500)], __import__("requests").HTTPError),
                 ([self.http_error(500), ys_zero_html()], TypeError),
                 ([ys_zero_html(), self.http_error(489)], __import__("requests").HTTPError),
                 ([self.http_error(500), ConnectionError("reset")], ConnectionError))
        for plan, exc in cases:
            with self.subTest(plan=[type(p).__name__ for p in plan]):
                self.sleep.reset_mock(); self.print.reset_mock()
                fetch, calls = self.make_fetch({61: plan})
                with self.assertRaises(exc):
                    sw.ys_collect_category(1617, 41651, 42774, fetch=fetch, distributed=True)
                self.assertEqual(calls, {1: 1, 31: 1, 61: 2})  # 3回目は取らず、次のページにも進まない
                self.sleep.assert_called_once_with(3)
                self.assertTrue(any("[YS REFETCH NG] start=61" in m for m in self.logs()))

    def test_out_of_scope_failures_are_not_refetched(self):
        import requests
        cases = ((61, self.http_error(489), requests.HTTPError),
                 (61, self.http_error(503), requests.HTTPError),
                 (61, self.http_error(404), requests.HTTPError),
                 (61, requests.ConnectionError("reset"), requests.ConnectionError),
                 (61, requests.Timeout("timeout"), requests.Timeout),
                 (61, "<html>no next data</html>", ValueError),
                 (61, ys_zero_html(results="missing"), KeyError),
                 (1, ys_zero_html(code="zeroMatchKeyword"), TypeError),  # 1ページ目の別の null は従来どおり
                 (1, ys_zero_html(error=False), TypeError))
        for start, outcome, exc in cases:
            with self.subTest(start=start, outcome=str(outcome)[:30]):
                self.sleep.reset_mock()
                fetch, calls = self.make_fetch({start: [outcome, "ok"]})
                with self.assertRaises(exc):
                    sw.ys_collect_category(1617, 41651, 42774, fetch=fetch, distributed=True)
                self.assertEqual(calls[start], 1)
                self.sleep.assert_not_called()

    def test_zero_match_first_page_stays_normal_zero(self):
        fetch, calls = self.make_fetch({1: [ys_zero_html()]})
        self.assertEqual(sw.ys_collect_category(1647, 7261, 7261, fetch=fetch, distributed=True),
                         (1, 0, {}, [(7261, 7261, 0)], []))
        self.assertEqual(calls, {1: 1})
        self.sleep.assert_not_called()

    def test_normal_pages_called_once_each(self):
        fetch, calls = self.make_fetch({})
        sw.ys_collect_category(1617, 1, 100, fetch=fetch, distributed=True)
        self.assertEqual(calls, {1: 1, 31: 1, 61: 1, 91: 1})
        self.sleep.assert_not_called()

    def test_real_ys_get_http_500_is_refetched_once(self):
        """ys_get の raise_for_status（実際の HTTPError）経由でも同じ URL を1回だけ取り直す。"""
        import requests

        def resp(status, text=""):
            r = requests.models.Response()
            r.status_code, r._content, r.encoding = status, text.encode("utf-8"), "utf-8"
            r.url = "https://shopping.yahoo.co.jp/category/1617/list/"
            return r
        self.TOTAL = 20
        with mock.patch.object(sw.requests, "get", side_effect=[resp(500), resp(200, self.page(1))]) as get:
            pages, total, seen, _, _ = sw.ys_collect_category(1617, 100, 200, distributed=True)
        self.assertEqual((pages, total, len(seen)), (1, 20, 20))
        self.assertEqual(get.call_count, 2)
        self.assertEqual(get.call_args_list[0].args[0], get.call_args_list[1].args[0])
        self.assertIn(mock.call(3), self.sleep.call_args_list)
        with mock.patch.object(sw.requests, "get", side_effect=[resp(489), resp(200, self.page(1))]) as get:
            with self.assertRaises(requests.HTTPError):
                sw.ys_collect_category(1617, 100, 200, distributed=True)
        self.assertEqual(get.call_count, 1)

    def test_job_error_message_unchanged_after_second_failure(self):
        """取り直しても失敗したジョブは従来どおり traceback で error（YS INCOMPLETE や done にしない）。"""
        payload = dict(PAYLOAD, vendor_name=sw.YS_VENDOR_NAME, preset="ネックレスYS", category_id=1617, brand_id=0,
                       ys_search="category", ys_distributed=1, ys_min_price=41651, ys_max_price=42774)
        fetch, calls = self.make_fetch({61: [ys_zero_html(), ys_zero_html()]})

        class Sender:
            sent = []
            def __enter__(self): return self
            def __exit__(self, *a): return False
            def send(self, v): self.sent.append(v)
        sender = Sender()
        with mock.patch.object(sw, "ys_get", side_effect=lambda url: mock.Mock(text=fetch(url))), \
             mock.patch.object(sw, "get_sql_server_connection", return_value=mock.MagicMock()), \
             mock.patch.object(sw, "upsert_vendor_items", side_effect=AssertionError("save")):
            sw.ys_part_process(sender, payload, 9350592)
        pages, items, split, message = sender.sent[0]
        self.assertEqual((pages, items, split), (None, None, None))
        self.assertIn("TypeError", message)
        self.assertNotIn("YS INCOMPLETE", message)
        self.assertEqual(calls, {1: 1, 31: 1, 61: 2})


class YsRecommendedSortTest(unittest.TestCase):
    """1円の範囲で総件数 > 1,500 のときだけ、同じ条件のおすすめ順（X なし）で先頭 1,500 件を読む（2026-12-17）。"""

    def setUp(self):
        for patch in (mock.patch.object(sw, "write_status"), mock.patch.object(sw.time, "sleep")):
            patch.start()
            self.addCleanup(patch.stop)
        printer = mock.patch("builtins.print")
        self.print = printer.start()
        self.addCleanup(printer.stop)

    def logs(self):
        return [" ".join(str(a) for a in c.args) for c in self.print.call_args_list]

    @staticmethod
    def q_of(url):
        from urllib.parse import urlparse, parse_qs
        return parse_qs(urlparse(url).query)

    def make_fetch(self, totals, default_total=10):
        """totals: {(lo, hi): 総件数}。商品ID に並び順（X の値・なしは rec）・価格・開始位置を入れる"""
        urls = []

        def fetch(url):
            urls.append(url)
            q = self.q_of(url)
            lo, hi = int(q["pf"][0]), int(q["pt"][0])
            total = totals.get((lo, hi), default_total)
            start = int(q.get("b", ["1"])[0])
            n = max(0, min(sw.YS_PAGE_SIZE, min(total, sw.YS_RESULT_LIMIT) - start + 1))
            order = q.get("X", ["rec"])[0]
            return ys_html([ys_item("s", f"{order}-{lo}-{hi}-{start}-{i}") for i in range(n)], total)
        return fetch, urls

    def test_boundary_1500_stays_price_order(self):
        for distributed in (True, False):
            with self.subTest(distributed=distributed):
                self.print.reset_mock()
                fetch, urls = self.make_fetch({(5980, 5980): 1500})
                pages, total, seen, leaves, inc = sw.ys_collect_category(
                    68080, 5980, 5980, fetch=fetch, distributed=distributed, brand_id=1058)
                self.assertEqual((pages, total, len(seen), inc), (50, 1500, 1500, []))
                self.assertTrue(all(self.q_of(u)["X"] == ["2"] for u in urls))
                self.assertFalse(any("[YS RECOMMEND]" in m for m in self.logs()))

    def test_boundary_1501_reads_recommended_order(self):
        for distributed in (True, False):
            with self.subTest(distributed=distributed):
                self.print.reset_mock()
                fetch, urls = self.make_fetch({(5980, 5980): 1501})
                pages, total, seen, leaves, inc = sw.ys_collect_category(
                    68080, 5980, 5980, fetch=fetch, distributed=distributed, brand_id=1058)
                self.assertEqual(len(urls), 51)
                self.assertEqual(self.q_of(urls[0])["X"], ["2"])
                self.assertEqual([int(self.q_of(u).get("b", ["1"])[0]) for u in urls[1:]], list(range(1, 1501, 30)))
                for u in urls[1:]:
                    q = self.q_of(u)
                    self.assertNotIn("X", q)
                    self.assertEqual((q["pf"], q["pt"]), (["5980"], ["5980"]))
                    self.assertTrue(u.startswith("https://shopping.yahoo.co.jp/category/68080/1058/brand/?"))
                self.assertEqual((pages, total, len(seen)), (51, 1501, 1500))
                self.assertTrue(all(k.startswith("s_rec-5980-5980-") for k in seen))  # 価格順の商品を混ぜない
                self.assertEqual(inc, [(5980, 5980, 1501)])
                self.assertEqual(leaves, [(5980, 5980, 1501)])
                log = self.logs()
                self.assertEqual(sum("[YS INCOMPLETE]" in m for m in log), 1)
                self.assertEqual(sum("[YS RECOMMEND]" in m for m in log), 1)

    def test_multi_price_range_still_splits(self):
        fetch, urls = self.make_fetch({(5978, 5980): 1600})
        with self.assertRaises(sw.YsSplitRequired) as exc:
            sw.ys_collect_category(68080, 5978, 5980, fetch=fetch, distributed=True, brand_id=1058)
        self.assertEqual(exc.exception.args, (5978, 5980, 1600, 1))
        self.assertEqual(len(urls), 1)
        fetch, urls = self.make_fetch({(100, 101): 2000, (100, 100): 1600, (101, 101): 400})
        pages, total, seen, leaves, inc = sw.ys_collect_category(22701, 100, 101, fetch=fetch)
        self.assertEqual((total, inc), (2000, [(100, 100, 1600)]))
        by = {}
        for u in urls:
            q = self.q_of(u)
            by.setdefault((q["pf"][0], q["pt"][0]), []).append(q.get("X", [None])[0])
        self.assertEqual(by[("100", "101")], ["2"])
        self.assertEqual(by[("100", "100")], ["2"] + [None] * 50)
        self.assertEqual(by[("101", "101")], ["2"] * 14)
        self.assertEqual(len(seen), 1900)
        self.assertFalse(any(k.startswith(("s_2-100-100-", "s_2-100-101-")) for k in seen))

    def test_recommended_total_drops_to_limit_is_complete(self):
        def fetch(url):
            q = self.q_of(url)
            total = 1501 if "X" in q else 1500
            start = int(q.get("b", ["1"])[0])
            n = min(30, total - start + 1)
            return ys_html([ys_item("s", f"{q.get('X', ['rec'])[0]}-{start}-{i}") for i in range(n)], total)
        pages, total, seen, leaves, inc = sw.ys_collect_category(1647, 5980, 5980, fetch=fetch, distributed=True)
        self.assertEqual((pages, len(seen), inc), (51, 1500, []))

    def test_zero_and_small_single_price_unchanged(self):
        fetch, urls = self.make_fetch({(7261, 7261): 0})
        self.assertEqual(sw.ys_collect_category(1647, 7261, 7261, fetch=fetch, distributed=True),
                         (1, 0, {}, [(7261, 7261, 0)], []))
        fetch, urls = self.make_fetch({(100, 100): 45})
        pages, total, seen, leaves, inc = sw.ys_collect_category(1, 100, 100, fetch=fetch, distributed=True)
        self.assertEqual((pages, len(seen), inc), (2, 45, []))
        self.assertTrue(all(self.q_of(u)["X"] == ["2"] for u in urls))

    def test_recommended_page_null_is_refetched_once(self):
        """既存の途中ページ searchResults=null の1回再取得は、おすすめ順のページにもそのまま効く。"""
        calls = {}

        def fetch(url):
            q = self.q_of(url)
            start = int(q.get("b", ["1"])[0])
            key = (q.get("X", ["rec"])[0], start)
            calls[key] = calls.get(key, 0) + 1
            if key == ("rec", 31) and calls[key] == 1:
                return ys_zero_html()
            return ys_html([ys_item("s", f"{key[0]}-{start}-{i}") for i in range(30)], 1501)
        pages, total, seen, _, inc = sw.ys_collect_category(1647, 5980, 5980, fetch=fetch, distributed=True)
        self.assertEqual((pages, len(seen), inc), (51, 1500, [(5980, 5980, 1501)]))
        self.assertEqual(calls[("rec", 31)], 2)
        self.assertTrue(any("[YS REFETCH OK] start=31" in m for m in self.logs()))

    def test_recommended_first_page_zero_is_error(self):
        """価格順で 1,501件の範囲のおすすめ順1ページ目が zeroMatchCategory でも、0件の完全な範囲にしない（2026-12-19）。"""
        def fetch(url):
            if "X" not in self.q_of(url):
                return ys_zero_html()
            return ys_html([ys_item("s", f"2-{i}") for i in range(30)], 1501)
        for distributed in (True, False):
            with self.subTest(distributed=distributed):
                with self.assertRaises(ValueError):
                    sw.ys_collect_category(1647, 5980, 5980, fetch=fetch, distributed=distributed)


if __name__ == "__main__":
    unittest.main()
