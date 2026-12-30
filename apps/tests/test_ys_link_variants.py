# -*- coding: utf-8 -*-
"""
Yahoo!ショッピングの別ページ型バリエーション（色違い等が同じストアの別の商品ページ）の出品終了（2026-12-19）のテスト。
通信・DB・eBay はモック。
  - 商品データ（item.multipleVariations）に、自分と同じストアの別の商品ページへの参照がある時だけ 別ページ選択肢
  - 初回は後回し、同じサイクルの60秒以上あとの再取得でも 別ページ選択肢 の時だけ既存の handle_listing_delete
  - axisCount・真偽値だけ・空・異常構造・他店・自分が無い・別商品への転送・取得失敗・別理由・復帰 は終了しない
  - 複数SKU（複数バリエーション）とは状態・後回しの印を分ける
実例: 谷川④ 138014460692 joshin_4549526303180-51-57677（2色: ブラック/ホワイト）、
      138014452743 joshin_4549526415593-51-57677（5色）。12/19 の [YS_VARIANT] は
      理由=別ページの選択肢あり multipleVariations=True individualItemList=list(0)。
注意: multipleVariations の生の JSON のキー名は未確認（公開ページの色の選択欄のリンク先だけ確認済み）。
      下の SHAPES は、参照の持ち方（URL・パス・srid）ごとの想定の形。
実行: python -m unittest apps.tests.test_ys_link_variants
"""
import json
import sys
import unittest
from unittest import mock

import requests

_o, _e = sys.stdout, sys.stderr
from apps.inventory import check_remaining_ebay as cr  # noqa: E402  import 時に stdout をログへ差し替えるので戻す
sys.stdout, sys.stderr = _o, _e

HOST = "https://store.shopping.yahoo.co.jp"
SELLER = "joshin"
BLACK = "4549526303180-51-57677"          # 谷川④ 138014460692（2色のうちブラック）
WHITE = "4549526303197-51-57677"
URL = f"{HOST}/{SELLER}/{BLACK}.html"
SKU = f"{SELLER}_{BLACK}"
# 谷川④ 138014452743（5色のうちホワイト（2BJF））
W2 = "4549526415593-51-57677"
FIVE = ["4549526347719-51-57677", "4549526415548-51-57677", W2, "4549526347764-51-57677", "4549526347665-51-57677"]
URL5 = f"{HOST}/{SELLER}/{W2}.html"


def u(code, seller=SELLER):
    return f"{HOST}/{seller}/{code}.html"


FLAG = {"isDisplayMultipleVariations": True}   # 12/19 実測（2件とも true）


def real_mv(current, codes):
    """12/19 の実測の形（probe_joshin.py の出力のキー）: variationItems と currentVariationItem.variations[0].values[*]."""
    return dict(FLAG, variationItems=[{"name": f"色{i}"} for i, _ in enumerate(codes)],
                currentVariationItem={"variations": [{"name": "カラー", "values": [
                    {"name": f"色{i}", "targetVariationItemUrl": u(c), "isSelected": c == current}
                    for i, c in enumerate(codes)]}]})


SHAPES = {
    "実測の形（targetVariationItemUrl）": real_mv(BLACK, [BLACK, WHITE]),
    "URL のリスト": dict(FLAG, axisCount=1, currentVariationItem={"url": u(BLACK), "name": "ブラック"},
                         variationItemList=[{"url": u(BLACK), "name": "ブラック"}, {"url": u(WHITE), "name": "ホワイト"}]),
    "srid": dict(FLAG, axisCount=1, currentVariationItem={"srid": BLACK},
                 axisList=[{"name": "カラー", "valueList": [{"srid": BLACK, "name": "ブラック"},
                                                           {"srid": WHITE, "name": "ホワイト"}]}]),
    "パス・クエリ付き": dict(FLAG, items=[{"link": f"/{SELLER}/{BLACK}.html"}, {"link": f"/{SELLER}/{WHITE}.html?sc_i=x"}]),
    "プロトコル省略・画像 URL 混在": dict(FLAG, items=[{"url": f"//store.shopping.yahoo.co.jp/{SELLER}/{BLACK}.html",
                                               "image": "https://item-shopping.c.yimg.jp/i/l/joshin_x"},
                                              {"url": u(WHITE), "image": "https://item-shopping.c.yimg.jp/i/l/joshin_y"}]),
}


class Resp:
    def __init__(self, status, next_data=None, location=None):
        self.status_code = status
        self.headers = {"Location": location} if location else {}
        self.is_redirect = 300 <= status < 400 and bool(location)
        body = "" if next_data is None else json.dumps(next_data)
        self.text = f'<html><script id="__NEXT_DATA__" type="application/json">{body}</script></html>' \
            if next_data is not None else "<html></html>"


def item(code=BLACK, mv=None, skus=None, seller=SELLER, **extra):
    # 12/19 の実ログと同じ前提: 販売中・在庫あり・在庫品・価格あり・ストア営業中・individualItemList=list(0)
    it = {"srid": code, "isOnSale": True, "applicablePrice": 14630, "isNormalPurchaseDisable": False,
          "stock": {"isAvailable": True, "quantity": None},
          "delivery": {"shippingType": "InStock", "isBackOrder": False},
          "individualItemList": [] if skus is None else skus, "multipleVariations": mv}
    it.update(extra)
    return it


def page(it, seller=SELLER):
    return Resp(200, {"page": "/storefront/[sellerid]/item/[srid]",
                      "props": {"pageProps": {"item": it, "seller": {"id": seller, "isOpen": True,
                                                                     "isSuspend": False, "isClose": False}}}})


def check(resp, url=URL, detail=True):
    printed = []
    with mock.patch.object(cr, "_ys_get", side_effect=resp if isinstance(resp, list) else [resp]), \
            mock.patch.object(cr, "_ys_control_url", return_value=None), \
            mock.patch.object(cr.ys, "detail_days", return_value=(2, "最短12/21お届け")), \
            mock.patch.object(cr.ops_stats, "note_cause") as nc, \
            mock.patch("builtins.print", side_effect=lambda *a, **k: printed.append(" ".join(map(str, a)))):
        result = cr.check_ys_item_status(url, detail={} if detail else None)
    return result, printed, nc


class LinkVariantJudgeTest(unittest.TestCase):
    def test_two_colors_each_shape_is_link_variant(self):
        for name, mv in SHAPES.items():
            with self.subTest(name):
                result, printed, nc = check(page(item(mv=mv)))
                self.assertEqual(result, (cr.YS_LINKV_STATUS, None))
                self.assertTrue(any(p.startswith("[YS_LINKV]") and "2商品" in p for p in printed), printed)
                self.assertTrue(any(p.startswith("[YS_VARIANT]") and "理由=別ページの選択肢あり" in p for p in printed))
                nc.assert_not_called()   # 判定不可の原因には数えない

    def test_five_colors(self):
        for name, mv in {"実測の形": real_mv(W2, FIVE),
                         "srid と URL": dict(FLAG, currentVariationItem={"srid": W2},
                                             variationItemList=[{"url": u(c)} for c in FIVE])}.items():
            with self.subTest(name):
                result, printed, _ = check(page(item(code=W2, mv=mv)), url=URL5)
                self.assertEqual(result, (cr.YS_LINKV_STATUS, None))
                self.assertTrue(any("5商品" in p for p in printed), printed)

    def test_display_flag_must_be_true(self):
        for name, flag in {"false": False, "なし": None, "文字列 true": "true", "1": 1}.items():
            with self.subTest(name):
                mv = real_mv(BLACK, [BLACK, WHITE])
                if flag is None:
                    del mv["isDisplayMultipleVariations"]
                else:
                    mv["isDisplayMultipleVariations"] = flag
                result, printed, nc = check(page(item(mv=mv)))
                self.assertEqual(result, ("判定不可", None))
                self.assertTrue(any("isDisplayMultipleVariations が true でない" in p for p in printed), printed)
                nc.assert_called_once_with("YS 選択肢・SKUの再確認が必要")

    def test_variant_log_shows_keys_not_values(self):
        _, printed, _ = check(page(item(mv=SHAPES["URL のリスト"])))
        line = [p for p in printed if p.startswith("[YS_VARIANT]")][0]
        self.assertIn("multipleVariations=True(keys=axisCount,currentVariationItem,isDisplayMultipleVariations,"
                      "variationItemList)", line)
        self.assertNotIn(WHITE, line)

    def test_uncertain_cases_stay_undetermined(self):
        # dict の場合は isDisplayMultipleVariations=true を付けて、表示フラグ以外の理由で終了しないことを確かめる
        cases = {
            "真偽値 True": True,
            "数値": 2,
            "文字列": "x",
            "list": [{"url": u(BLACK)}, {"url": u(WHITE)}],
            "axisCount だけ": {"axisCount": 2},
            "axisCount と名前だけ": {"axisCount": 1, "axisList": [{"name": "カラー", "valueList": [{"name": "白"}]}]},
            "参照が自分だけ": {"variationItemList": [{"url": u(BLACK)}]},
            "自分が重複しているだけ": {"a": {"srid": BLACK}, "b": [{"url": u(BLACK)}]},
            "自分が無い（別商品だけ）": {"variationItemList": [{"url": u(WHITE)}, {"url": u("4549526303203-51-57677")}]},
            "他のストアの商品ページ": {"variationItemList": [{"url": u(BLACK)}, {"url": u(WHITE, seller="other")}]},
            "srid が null": {"items": [{"srid": BLACK}, {"srid": None}, {"url": u(WHITE)}]},
            "srid が数値": {"items": [{"srid": BLACK}, {"srid": 123}]},
            "srid が空": {"items": [{"srid": BLACK}, {"srid": " "}, {"url": u(WHITE)}]},
            "srid が list": {"srid": [BLACK, WHITE]},
            "商品コードの形式が不正": {"items": [{"url": u(BLACK)}, {"url": f"{HOST}/{SELLER}/%E3%81%82.html"}]},
            "他のパス": {"items": [{"url": u(BLACK)}, {"link": "/category/2496/list.html"}]},
            "ストアトップ・商品一覧のリンクだけ": {"items": [{"url": u(BLACK)}, {"url": f"{HOST}/{SELLER}/"},
                                                     {"url": "https://shopping.yahoo.co.jp/product/j/4549526303197"}]},
            "深すぎる": {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"h": {"i": [{"url": u(WHITE)}]}}}}}}}},
                        "srid": BLACK},
            "大きすぎる": {"srid": BLACK, "x": [{"url": u(WHITE)}] + [{"n": i} for i in range(cr.YS_LINKV_MAX_NODES)]},
        }
        for name, mv in cases.items():
            with self.subTest(name):
                if isinstance(mv, dict):
                    mv = dict(FLAG, **mv)
                result, printed, nc = check(page(item(mv=mv)))
                self.assertEqual(result, ("判定不可", None))
                self.assertFalse(any(p.startswith("[YS_LINKV]") and "→" in p for p in printed), printed)
                if isinstance(mv, dict):
                    self.assertFalse(any("isDisplayMultipleVariations" in p and "終了しない" in p for p in printed))
                nc.assert_called_once_with("YS 選択肢・SKUの再確認が必要")   # 集計の原因名は従来どおり

    def test_page_with_skus_is_not_link_variant_nor_multi(self):
        # このページにも SKU がある（複数SKUと区別できない）→ 別ページ選択肢にも 複数バリエーション にもしない
        for skus in ([{"skuId": "a"}, {"skuId": "b"}], [{"skuId": "a"}], None):
            with self.subTest(skus=skus):
                it = item(mv=SHAPES["URL のリスト"])
                it["individualItemList"] = skus
                result, printed, _ = check(page(it))
                self.assertEqual(result, ("判定不可", None))
                self.assertFalse(any(p.startswith(("[YS_MULTI]",)) for p in printed))
                self.assertFalse(any(p.startswith("[YS_LINKV]") and "→" in p for p in printed))

    def test_multi_sku_stays_multi(self):
        result, _, _ = check(page(item(skus=[{"skuId": "a"}, {"skuId": "b"}])))
        self.assertEqual(result, (cr.YS_MULTI_STATUS, None))

    def test_empty_multiple_variations_is_single_item_as_before(self):
        # 既存どおり: multipleVariations が null・空 dict は別ページの選択肢ではない（単品として販売中）
        for mv in (None, {}):
            with self.subTest(mv=mv):
                self.assertEqual(check(page(item(mv=mv)))[0], ("販売中", 14630))

    def test_redirect_or_other_item_or_failure_is_undetermined(self):
        mv = SHAPES["URL のリスト"]
        cases = {
            "別の色の商品ページへの転送": Resp(301, location=u(WHITE)),
            "別商品（srid が違う）": page(item(code=WHITE, mv=mv)),
            "他のストアのページ": page(item(mv=mv), seller="other"),
            "503": Resp(503),
            "通信エラー": requests.Timeout("t"),
            "__NEXT_DATA__ なし": Resp(200),
        }
        for name, resp in cases.items():
            with self.subTest(name):
                self.assertEqual(check(resp)[0], ("判定不可", None))

    def test_unavailable_or_not_in_stock_is_unchanged(self):
        mv = SHAPES["URL のリスト"]
        self.assertEqual(check(page(item(mv=mv, stock={"isAvailable": False})))[0], ("売り切れ", None))
        self.assertEqual(check(page(item(mv=mv, delivery={"shippingType": "BackOrder", "isBackOrder": True})))[0],
                         ("納期超過", None))

    def test_without_detail_is_unchanged(self):
        # detail なし（get_status 経由。日数・選択肢を見ない既存の経路）は従来どおり 販売中
        self.assertEqual(check(page(item(mv=SHAPES["URL のリスト"])), detail=False)[0], ("販売中", 14630))


class LinkVariantFlowTest(unittest.TestCase):
    """process_status_and_sync: 初回は後回し、60秒以上あとの再取得でも 別ページ選択肢 の時だけ既存の終了処理。"""

    def run_sync(self, status=None, retry_reason=None, pages=None, sku=SKU):
        row = {"vendor_name": cr.YS_VENDOR_NAME, "vendor_item_id": sku, "account": "谷川④",
               "listing_id": "138014460692", "preset": "p", "mode": "DDP", "low_usd_target": 100.0,
               "high_usd_target": 2000.0, "has_preset": True, "retry_pass": retry_reason is not None,
               "retry_reason": retry_reason}
        calls = mock.MagicMock()
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        if pages is None:
            judge = mock.patch.object(cr, "check_ys_item_status", return_value=(status, None))
        else:
            judge = mock.patch.object(cr, "_ys_get", side_effect=pages)
        with judge, \
                mock.patch.object(cr, "_ys_control_url", return_value=None), \
                mock.patch.object(cr.ys, "detail_days", return_value=(2, "最短12/21お届け")), \
                mock.patch.object(cr, "sync_ys_lt", calls.sync_lt), \
                mock.patch.object(cr, "get_vendor_item_price", return_value=14630), \
                mock.patch.object(cr, "update_vendor_item_price_and_status", calls.update), \
                mock.patch.object(cr, "handle_listing_delete", calls.delete), \
                mock.patch.object(cr, "handle_listing_price_update", calls.price), \
                mock.patch.object(cr.ops_stats, "issue", calls.issue), mock.patch.object(cr.ops_stats, "count"), \
                mock.patch.object(cr.ops_stats, "resolve_undetermined_if_rechecked"), \
                mock.patch("builtins.print"):
            cr.process_status_and_sync(conn, mock.MagicMock(), None, row, "w")
        return calls, cur

    def test_first_pass_is_deferred(self):
        calls, cur = self.run_sync(cr.YS_LINKV_STATUS)
        calls.delete.assert_not_called()
        calls.update.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_LINKV)

    def test_confirmed_on_recheck_ends_with_existing_path(self):
        calls, _ = self.run_sync(cr.YS_LINKV_STATUS, retry_reason=cr.YS_WAIT_LINKV)
        calls.delete.assert_called_once()
        self.assertEqual(calls.delete.call_args.args[1:], (SKU, cr.YS_VENDOR_NAME, cr.YS_LINKV_STATUS))
        calls.update.assert_called_once()   # status=別ページ選択肢 を記録してから終了（既存の 4. → 5.）
        self.assertEqual(calls.update.call_args.args[1:], (cr.YS_VENDOR_NAME, SKU, None, cr.YS_LINKV_STATUS))

    def test_recheck_recovered_or_other_reason_does_not_end(self):
        # 復帰（販売中）は実際の判定を通す test_two_pass_recheck_changed_does_not_end で確認
        for status in ("判定不可", cr.YS_MULTI_STATUS, cr.YS_NOLT_STATUS, cr.YS_SUSPEND_STATUS, "納期超過", "削除"):
            with self.subTest(status):
                calls, _ = self.run_sync(status, retry_reason=cr.YS_WAIT_LINKV)
                calls.delete.assert_not_called()

    def test_link_variant_after_other_mark_does_not_end(self):
        for mark in (cr.RETRY_WAIT_MARK, cr.YS_WAIT_LT, cr.YS_WAIT_404, cr.YS_WAIT_NOLT, cr.YS_WAIT_SUSPEND,
                     cr.YS_WAIT_MULTI):
            with self.subTest(mark):
                calls, _ = self.run_sync(cr.YS_LINKV_STATUS, retry_reason=mark)
                calls.delete.assert_not_called()
                calls.issue.assert_called_once()   # 判定不可（原因が変わった）として記録し、次回再確認

    def test_two_pass_with_real_judgement(self):
        mv = SHAPES["URL のリスト"]
        calls, cur = self.run_sync(pages=[page(item(mv=mv))])
        calls.delete.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_LINKV)
        calls, _ = self.run_sync(pages=[page(item(mv=mv))], retry_reason=cr.YS_WAIT_LINKV)
        self.assertEqual(calls.delete.call_args.args[1:], (SKU, cr.YS_VENDOR_NAME, cr.YS_LINKV_STATUS))

    def test_two_pass_recheck_changed_does_not_end(self):
        mv = SHAPES["URL のリスト"]
        cases = {
            "復帰（別ページの選択肢が無くなった）": [page(item(mv=None))],
            "別の色の商品ページへの転送": [Resp(301, location=u(WHITE))],
            "取得失敗": [requests.ConnectionError("x")],
            "参照が自分だけになった": [page(item(mv={"variationItemList": [{"url": u(BLACK)}]}))],
            "複数SKU に変わった": [page(item(skus=[{"skuId": "a"}, {"skuId": "b"}]))],
            "売り切れ（別理由）": [page(item(mv=mv, stock={"isAvailable": False}))],
        }
        for name, pages in cases.items():
            with self.subTest(name):
                calls, _ = self.run_sync(pages=pages, retry_reason=cr.YS_WAIT_LINKV)
                if name == "売り切れ（別理由）":
                    # 売り切れは従来どおり（YS も1回で終了）。別ページ選択肢の理由では終了しない
                    self.assertEqual(calls.delete.call_args.args[1:], (SKU, cr.YS_VENDOR_NAME, "売り切れ"))
                else:
                    calls.delete.assert_not_called()

    def test_retry_mark_is_picked_up_in_same_cycle_after_60s(self):
        self.assertIn(cr.YS_WAIT_LINKV, cr.RETRY_MARKS)
        self.assertLessEqual(len(cr.YS_WAIT_LINKV), max(len(m) for m in cr.RETRY_MARKS if m != cr.YS_WAIT_LINKV))
        self.assertNotIn(cr.YS_WAIT_LINKV, (cr.YS_WAIT_MULTI,))
        self.assertEqual(cr.YS_CONFIRM_STATUSES[cr.YS_LINKV_STATUS], cr.YS_WAIT_LINKV)
        self.assertEqual(cr.YS_CONFIRM_STATUSES[cr.YS_MULTI_STATUS], cr.YS_WAIT_MULTI)   # 複数SKU と混同しない
        conn = mock.MagicMock()
        conn.cursor.return_value.fetchall.return_value = []
        with mock.patch.object(cr, "_ys_remaining_paused", return_value=False):
            cr.pull_remaining_targets(conn, "MOUSE")
        sql = conn.cursor.return_value.execute.call_args.args[0]
        self.assertIn(f"N'{cr.YS_WAIT_LINKV}'", sql)
        self.assertIn(f"DATEADD(SECOND, -{cr.RETRY_WAIT_SEC}, SYSDATETIME())", sql)
        self.assertEqual(cr.RETRY_WAIT_SEC, 60)
        self.assertIn("v.remaining_check_at IS NULL", sql)

    def test_marked_row_is_retry_pass(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.fetchall.return_value = [
            (cr.YS_VENDOR_NAME, SKU, "谷川④", "138014460692", "p", "DDP", 1, 2, "p", cr.YS_WAIT_LINKV, 1)]
        with mock.patch.object(cr, "_ys_remaining_paused", return_value=False):
            rows = cr.pull_remaining_targets(conn, "MOUSE")
        self.assertTrue(rows[0]["retry_pass"])
        self.assertEqual(rows[0]["retry_reason"], cr.YS_WAIT_LINKV)

    def test_monitoring_consistency(self):
        from apps.inventory import ops_alerts as oa
        self.assertIn(cr.YS_LINKV_STATUS, oa.ENDED_VENDOR_STATUSES)   # 終了に失敗して残れば知らせる
        self.assertIn(cr.YS_MULTI_STATUS, oa.ENDED_VENDOR_STATUSES)
        rx = __import__("re")
        like = lambda p, t: rx.match("^" + rx.escape(p).replace("%", ".*").replace("_", ".") + "$", t, rx.S)  # noqa: E731
        self.assertTrue(any(like(p, f"YS {cr.YS_LINKV_STATUS}（再取得で確認）") for p in oa.YS_NOT_OUTAGE_CAUSES))
        self.assertFalse(any(like(p, "YS 選択肢・SKUの再確認が必要") for p in oa.YS_NOT_OUTAGE_CAUSES))
        # 2回目で原因が変わった時（判定不可のメールの対象）も障害には数えない（複数バリエーションと同じ扱い）
        self.assertTrue(any(like(p, f"YS {cr.YS_LINKV_STATUS}（後回しの前と原因が違う・次回再確認）")
                            for p in oa.YS_NOT_OUTAGE_CAUSES))


if __name__ == "__main__":
    unittest.main()
