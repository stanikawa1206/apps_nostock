# -*- coding: utf-8 -*-
"""
Yahoo!ショッピングの在庫判定（check_ys_item_status）の 2026-12-16 追加分のテスト。通信・DB・eBay はモック。
  ① 404×2 で同じストアの対照商品が DB に無い時だけ、ストアトップが正規の営業ページなら削除
  ② 明示的な取り寄せ（shippingType=BackOrder かつ isBackOrder=true）は 納期超過（後回しの再取得でも同じ時だけ終了）
  ③ 2026-12-18: 明示的な受注生産（shippingType=MadeToOrder かつ isBackOrder=true）も ② と同じ。
     選択肢・SKUの再確認は具体的な理由を [YS_VARIANT] でログに残す（集計の原因名は従来どおり）
実行: python -m unittest apps.tests.test_ys_remaining_status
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
J_URL = f"{HOST}/j-field/263n8200-bk-f.html"
J_TOP = f"{HOST}/j-field/"
P_URL = f"{HOST}/premium-pony/bst-61.html"


class Resp:
    def __init__(self, status, next_data=None, location=None):
        self.status_code = status
        self.headers = {"Location": location} if location else {}
        self.is_redirect = 300 <= status < 400 and bool(location)
        body = "" if next_data is None else json.dumps(next_data)
        self.text = f'<html><script id="__NEXT_DATA__" type="application/json">{body}</script></html>' \
            if next_data is not None else "<html></html>"


def notfound():
    return Resp(404, {"page": "/storefront/[sellerid]/item/[srid]", "props": {"pageProps": {"error": {"errorType": "notfound"}}}})


def store_top(seller="j-field", page=cr.YS_STORE_TOP_PAGE, sellerid=None, is_open=True, suspend=False, close=False,
              error=None, redirect=None):
    return Resp(200, {"page": page, "query": {"sellerid": sellerid or seller},
                      "props": {"pageProps": {"error": error, "redirect": redirect,
                                              "seller": {"id": seller, "isOpen": is_open, "isSuspend": suspend,
                                                         "isClose": close}}}})


def item_page(seller="premium-pony", code="bst-61", shipping="InStock", back=False, available=True, qty=1,
              on_sale=True, price=11000, is_open=True):
    it = {"srid": code, "isOnSale": on_sale, "applicablePrice": price, "isNormalPurchaseDisable": False,
          "stock": {"isAvailable": available, "quantity": qty},
          "delivery": {"shippingType": shipping, "isBackOrder": back}}
    return Resp(200, {"page": "/storefront/[sellerid]/item/[srid]",
                      "props": {"pageProps": {"item": it, "seller": {"id": seller, "isOpen": is_open,
                                                                    "isSuspend": False, "isClose": False}}}})


class Base(unittest.TestCase):
    def run_check(self, responses, control=None, detail=None):
        """responses: URL → 応答（または例外）のリスト（呼ばれた順に返す）"""
        calls = []
        queue = {k: list(v) for k, v in responses.items()}

        def fake_get(url):
            calls.append(url)
            r = queue[url].pop(0)
            if isinstance(r, BaseException):
                raise r
            return r

        with mock.patch.object(cr, "_ys_get", side_effect=fake_get), \
                mock.patch.object(cr, "_ys_control_url", return_value=control) as cu, \
                mock.patch("builtins.print"):
            url = next(iter(responses))
            result = cr.check_ys_item_status(url, detail=detail)
        return result, calls, cu


class StoreTopFallbackTest(Base):
    def test_real_case_no_control_and_open_store_top_is_deleted(self):
        result, calls, _ = self.run_check({J_URL: [notfound(), notfound()], J_TOP: [store_top()]})
        self.assertEqual(result, ("削除", None))
        self.assertEqual(calls, [J_URL, J_URL, J_TOP])

    def test_store_top_must_be_legitimate_open_page(self):
        bad = {
            "notfound への転送": Resp(302, location="https://shopping.yahoo.co.jp/err/notfound.html"),
            "他店への転送": Resp(301, location=f"{HOST}/other-store/"),
            "単なる 200（__NEXT_DATA__ なし）": Resp(200),
            "200 だが別ページ": store_top(page="/storefront/[sellerid]/item/[srid]"),
            "200 だが sellerid 違い": store_top(sellerid="other-store"),
            "200 だが seller 違い（他店）": store_top(seller="other-store", sellerid="j-field"),
            "休業": store_top(is_open=False),
            "isOpen 不明": store_top(is_open=None),
            "停止": store_top(suspend=True),
            "閉店": store_top(close=True),
            "エラー": store_top(error={"errorType": "x"}),
            "redirect": store_top(redirect={"destination": "/x"}),
            "制限 489": Resp(489),
            "5xx": Resp(503),
            "429": Resp(429),
            "通信エラー": requests.ConnectionError("down"),
        }
        for name, resp in bad.items():
            with self.subTest(name):
                result, calls, _ = self.run_check({J_URL: [notfound(), notfound()], J_TOP: [resp]})
                self.assertEqual(result, ("判定不可", None))
                self.assertEqual(calls[-1], J_TOP)

    def test_pause_still_propagates(self):
        with self.assertRaises(cr.YsRemainingPaused):
            self.run_check({J_URL: [notfound(), notfound()], J_TOP: [cr.YsRemainingPaused(J_TOP)]})

    def test_existing_control_path_unchanged_and_no_store_top(self):
        ctrl = f"{HOST}/j-field/other1.html"
        ok_ctrl = item_page(seller="j-field", code="other1")
        result, calls, _ = self.run_check({J_URL: [notfound(), notfound()], ctrl: [ok_ctrl]}, control=ctrl)
        self.assertEqual(result, ("削除", None))
        self.assertNotIn(J_TOP, calls)
        # 対照商品があって正常でない時は、ストアトップが正常でも削除しない（従来どおり）
        result, calls, _ = self.run_check({J_URL: [notfound(), notfound()], ctrl: [Resp(503)], J_TOP: [store_top()]},
                                          control=ctrl)
        self.assertEqual(result, ("判定不可", None))
        self.assertNotIn(J_TOP, calls)

    def test_control_also_notfound_only_same_store_suspend_redirect(self):
        top = f"{HOST}/nissenzai/"
        url, ctrl = top + "zzy4625e1594.html", top + "zzy4324a0925.html"

        def run(response):
            result, calls, _ = self.run_check(
                {url: [notfound(), notfound()], ctrl: [notfound()], top: [response]}, control=ctrl)
            self.assertEqual(calls, [url, url, ctrl, top])
            return result

        for location in ("/nissenzai/suspend.html", top + "suspend.html"):
            self.assertEqual(run(Resp(302, location=location)), ("ストア休止", None))
        for other in (store_top(seller="nissenzai"), notfound(), Resp(503), Resp(429),
                      Resp(302, location="/other/suspend.html"),
                      Resp(302, location="https://example.invalid/nissenzai/suspend.html"),
                      Resp(302, location="/nissenzai/suspend.html.bak"),
                      Resp(302, location="http://["), requests.Timeout("timeout")):
            with self.subTest(other=other):
                self.assertEqual(run(other), ("判定不可", None))
        with self.assertRaises(cr.YsRemainingPaused):
            run(cr.YsRemainingPaused(top))

    def test_single_404_or_non_notfound_is_not_deleted(self):
        result, calls, cu = self.run_check({J_URL: [notfound(), Resp(503)], J_TOP: [store_top()]})
        self.assertEqual(result, ("判定不可", None))
        cu.assert_not_called()
        self.assertNotIn(J_TOP, calls)
        result, calls, _ = self.run_check({J_URL: [Resp(404, {"props": {"pageProps": {"error": {"errorType": "other"}}}})],
                                           J_TOP: [store_top()]})
        self.assertEqual(result, ("判定不可", None))
        self.assertNotIn(J_TOP, calls)

    def test_control_db_error_still_holds(self):
        with mock.patch.object(cr, "_ys_get", side_effect=[notfound(), notfound(), store_top()]), \
                mock.patch.object(cr, "_ys_control_url", side_effect=RuntimeError("db")), \
                mock.patch("builtins.print"):
            self.assertEqual(cr.check_ys_item_status(J_URL), ("判定不可", None))


class BackOrderTest(Base):
    def test_real_case_explicit_back_order_is_lead_time_over(self):
        # 12/16 実測: isOnSale=True isAvailable=True quantity=0 shippingType=BackOrder isBackOrder=True
        result, _, _ = self.run_check({P_URL: [item_page(shipping="BackOrder", back=True, qty=0)]}, detail={})
        self.assertEqual(result, ("納期超過", None))

    def test_not_explicit_back_order_is_not_ended(self):
        cases = {
            "BackOrder だが isBackOrder=false": dict(shipping="BackOrder", back=False, qty=0),
            "BackOrder だが isBackOrder 不明": dict(shipping="BackOrder", back=None, qty=0),
            "isBackOrder=true だが shippingType 不明": dict(shipping=None, back=True, qty=0),
            # 2026-12-20: Waiting は入荷待ちとして終了対象になったため、未知の値で確認する
            "isBackOrder=true だが別の shippingType": dict(shipping="Unknown", back=True, qty=0),
            "取り寄せでも販売中の表示でない": dict(shipping="BackOrder", back=True, on_sale=False),
            "取り寄せでも isOnSale 不明": dict(shipping="BackOrder", back=True, on_sale=None),
        }
        for name, kw in cases.items():
            with self.subTest(name):
                result, _, _ = self.run_check({P_URL: [item_page(**kw)]})
                self.assertEqual(result, ("判定不可", None))

    def test_quantity_zero_alone_does_not_end(self):
        result, _, _ = self.run_check({P_URL: [item_page(qty=0)]})
        self.assertNotIn(result[0], ("納期超過", "削除", "売り切れ"))

    def test_existing_results_unchanged(self):
        self.assertEqual(self.run_check({P_URL: [item_page()]})[0], ("販売中", 11000))
        self.assertEqual(self.run_check({P_URL: [item_page(available=False, shipping="BackOrder", back=True)]})[0],
                         ("売り切れ", None))
        self.assertEqual(self.run_check({P_URL: [item_page(shipping="BackOrder", back=True, is_open=False)]})[0],
                         ("判定不可", None))   # ストア休止は従来どおり判定不可
        self.assertEqual(self.run_check({P_URL: [Resp(503)]})[0], ("判定不可", None))
        self.assertEqual(self.run_check({P_URL: [requests.Timeout("t")]})[0], ("判定不可", None))

    def test_unknown_lead_time_still_holds(self):
        with mock.patch.object(cr.ys, "detail_days", return_value=(None, "")):
            result, _, _ = self.run_check({P_URL: [item_page()]}, detail={})
        self.assertEqual(result, ("判定不可", None))


A_URL = f"{HOST}/a-little/2027fo.html"
TODAY = __import__("datetime").date(2026, 12, 16)


def preorder_delivery(**over):
    """a-little/2027fo の 2026-12-16 実測の delivery（holidayList 等は省略）。"""
    d = {"additionalText": "発売予定日：2026/12/28", "shippingType": "InStock", "isBackOrder": False,
         "messageText": "発売して0〜2日後に発送予定", "inventoryMessage": "入荷待ち", "hasDeliveryDate": False,
         "methodList": [{"messageText": "ー", "deliveryMethodNo": 2, "deliveryMethodName": "予約商品",
                         "shortestDate": None, "deadlineTime": None, "canSpecifyDate": False}]}
    d.update(over)
    return d


def preorder_page(on_sale=True, available=True, is_open=True, **over):
    it = {"srid": "2027fo", "isOnSale": on_sale, "applicablePrice": 6000, "isNormalPurchaseDisable": False,
          "stock": {"isAvailable": available, "quantity": 4}, "delivery": preorder_delivery(**over)}
    return Resp(200, {"page": "/storefront/[sellerid]/item/[srid]",
                      "props": {"pageProps": {"item": it, "seller": {"id": "a-little", "isOpen": is_open,
                                                                    "isSuspend": False, "isClose": False}}}})


class PreorderRuleTest(unittest.TestCase):
    def date(self, **over):
        return cr.ys.preorder_release_date({"delivery": preorder_delivery(**over)}, today=TODAY)

    def test_real_case(self):
        self.assertEqual(self.date(), __import__("datetime").date(2026, 12, 28))
        self.assertEqual(self.date(additionalText="発売予定日:2027/1/5"), __import__("datetime").date(2027, 1, 5))

    def test_not_explicit_preorder(self):
        later = {"deliveryMethodName": "通常配送", "shortestDate": "20261218"}
        cases = {
            "発売日が過去": dict(additionalText="発売予定日：2026/12/01"),
            "発売日が今日": dict(additionalText="発売予定日：2026/12/16"),
            "発売日が1年超先": dict(additionalText="発売予定日：2028/01/05"),
            "暦にない日付": dict(additionalText="発売予定日：2026/13/40"),
            "発売予定日なし": dict(additionalText=""),
            "発売日が曖昧": dict(additionalText="発売予定日：12月下旬"),
            "本文キーワードだけ": dict(additionalText="予約受付中 発売予定 2026/12/28"),
            "配送方法が通常": dict(methodList=[later]),
            "予約と通常の混在": dict(methodList=[preorder_delivery()["methodList"][0], later]),
            "予約でも最短到着日あり": dict(methodList=[{"deliveryMethodName": "予約商品", "shortestDate": "20261229"}]),
            "配送方法なし": dict(methodList=[]),
            "配送方法が不明な形": dict(methodList=None),
        }
        for name, over in cases.items():
            with self.subTest(name):
                self.assertIsNone(self.date(**over))
        self.assertIsNone(cr.ys.preorder_release_date({}, today=TODAY))
        self.assertIsNone(cr.ys.preorder_release_date({"delivery": "x"}, today=TODAY))

    def test_inventory_message_alone_is_not_preorder(self):
        d = {"delivery": {"shippingType": "InStock", "inventoryMessage": "入荷待ち", "messageText": "予約 入荷待ち",
                          "methodList": [{"deliveryMethodName": "通常配送", "shortestDate": None}]}}
        self.assertIsNone(cr.ys.preorder_release_date(d, today=TODAY))


class PreorderCheckTest(Base):
    def run_pre(self, page, detail=None):
        with mock.patch.object(cr.ys, "jst_today", return_value=TODAY):
            return self.run_check({A_URL: [page]}, detail=detail)[0]

    def test_real_case_is_lead_time_over(self):
        self.assertEqual(self.run_pre(preorder_page(), detail={}), ("納期超過", None))

    def test_ambiguous_cases_are_not_ended(self):
        # 過去の発売日 → 予約（納期超過）ではなく 納期不明（2026-12-17: 日数を特定できない文言。後回しの再取得でも同じ時に終了）
        self.assertEqual(self.run_pre(preorder_page(additionalText="発売予定日：2026/12/01"), detail={}),
                         ("納期不明", None))
        self.assertEqual(self.run_pre(preorder_page(on_sale=False)), ("判定不可", None))
        self.assertEqual(self.run_pre(preorder_page(is_open=False)), ("判定不可", None))   # ストア休止は従来どおり
        self.assertEqual(self.run_pre(preorder_page(available=False)), ("売り切れ", None))  # 従来どおり

    def test_network_or_redirect_is_not_ended(self):
        with mock.patch.object(cr.ys, "jst_today", return_value=TODAY):
            # 2026-12-17: 同じストアの suspend.html への転送はストア休止（後回しの再取得でも同じ時だけ終了。
            # test_ys_end_nolt_suspend）。他の転送・通信失敗は従来どおり判定不可
            self.assertEqual(self.run_check({A_URL: [Resp(302, location="/a-little/suspend.html")]})[0],
                             ("ストア休止", None))
            self.assertEqual(self.run_check({A_URL: [Resp(302, location="/other/suspend.html")]})[0],
                             ("判定不可", None))
            self.assertEqual(self.run_check({A_URL: [requests.Timeout("t")]})[0], ("判定不可", None))

    def test_publish_side_does_not_list_preorder(self):
        # 新規・再出品の防止（既存）: 予約商品は到着日数が決まらず、出品前の確認で 保留(納期不明) になる
        self.assertEqual(cr.ys.detail_days({"delivery": preorder_delivery()}, today=TODAY)[0], None)


class SyncFlowTest(unittest.TestCase):
    """process_status_and_sync: 初回は後回し、後回しの再取得でも同じ時だけ既存の終了処理（handle_listing_delete）。"""

    def run_sync(self, status, retry_reason=None, sku="premium-pony_bst-61"):
        row = {"vendor_name": cr.YS_VENDOR_NAME, "vendor_item_id": sku, "account": "川島",
               "listing_id": "237243072676", "preset": "p", "mode": "DDP", "low_usd_target": 100.0,
               "high_usd_target": 2000.0, "has_preset": True, "retry_pass": retry_reason is not None,
               "retry_reason": retry_reason}
        calls = mock.MagicMock()
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        with mock.patch.object(cr, "check_ys_item_status", return_value=(status, None)), \
                mock.patch.object(cr, "get_vendor_item_price", return_value=11000), \
                mock.patch.object(cr, "update_vendor_item_price_and_status", calls.update), \
                mock.patch.object(cr, "handle_listing_delete", calls.delete), \
                mock.patch.object(cr.ops_stats, "issue"), mock.patch.object(cr.ops_stats, "count"), \
                mock.patch.object(cr.ops_stats, "resolve_undetermined_if_rechecked"), \
                mock.patch("builtins.print"):
            cr.process_status_and_sync(conn, mock.MagicMock(), None, row, "w")
        return calls, cur

    def test_back_order_first_pass_is_deferred(self):
        calls, cur = self.run_sync("納期超過")
        calls.delete.assert_not_called()
        calls.update.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_LT)

    def test_back_order_confirmed_on_recheck_ends_with_existing_path(self):
        calls, _ = self.run_sync("納期超過", retry_reason=cr.YS_WAIT_LT)
        calls.delete.assert_called_once()
        self.assertEqual(calls.delete.call_args.args[1:], ("premium-pony_bst-61", cr.YS_VENDOR_NAME, "納期超過"))

    def test_notfound_first_pass_is_deferred_and_recheck_deletes(self):
        calls, cur = self.run_sync("削除", sku="j-field_263n8200-bk-f")
        calls.delete.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_404)
        calls, _ = self.run_sync("削除", retry_reason=cr.YS_WAIT_404, sku="j-field_263n8200-bk-f")
        self.assertEqual(calls.delete.call_args.args[1:], ("j-field_263n8200-bk-f", cr.YS_VENDOR_NAME, "削除"))

    def test_other_retry_reason_does_not_end(self):
        calls, _ = self.run_sync("納期超過", retry_reason=cr.YS_WAIT_404)
        calls.delete.assert_not_called()


# ---------- 2026-12-18: 明示的な受注生産（BUZZ 820490076828 l-co_43-1597） ----------
L_URL = f"{HOST}/l-co/43-1597.html"


def made_to_order_page(**kw):
    kw.setdefault("seller", "l-co")
    kw.setdefault("code", "43-1597")
    kw.setdefault("price", 29700)
    return item_page(**kw)


class MadeToOrderTest(Base):
    def test_real_case_is_lead_time_over(self):
        # 12/17 実測: isOnSale=True isAvailable=True quantity=0 shippingType=MadeToOrder isBackOrder=True
        page = made_to_order_page(shipping="MadeToOrder", back=True, qty=0)
        self.assertEqual(self.run_check({L_URL: [page]}, detail={})[0], ("納期超過", None))
        page = made_to_order_page(shipping="MadeToOrder", back=True, qty=0)
        self.assertEqual(self.run_check({L_URL: [page]})[0], ("納期超過", None))   # detail なし（get_status 経由）

    def test_not_explicit_made_to_order_is_not_ended(self):
        cases = {
            "MadeToOrder だが isBackOrder=false": dict(shipping="MadeToOrder", back=False),
            "MadeToOrder だが isBackOrder 不明": dict(shipping="MadeToOrder", back=None),
            "受注生産でも販売中の表示でない": dict(shipping="MadeToOrder", back=True, on_sale=False),
            "受注生産でも isOnSale 不明": dict(shipping="MadeToOrder", back=True, on_sale=None),
            "大文字小文字違い（未知の値）": dict(shipping="madetoorder", back=True),
            "shippingType が壊れた値（list）": dict(shipping=["MadeToOrder"], back=True),
        }
        for name, kw in cases.items():
            with self.subTest(name):
                self.assertEqual(self.run_check({L_URL: [made_to_order_page(**kw)]})[0], ("判定不可", None))

    def test_existing_results_unchanged(self):
        self.assertEqual(self.run_check({L_URL: [made_to_order_page(shipping="MadeToOrder", back=True,
                                                                     available=False)]})[0], ("売り切れ", None))
        self.assertEqual(self.run_check({L_URL: [made_to_order_page(shipping="MadeToOrder", back=True,
                                                                     is_open=False)]})[0], ("判定不可", None))
        self.assertEqual(self.run_check({L_URL: [made_to_order_page()]})[0], ("販売中", 29700))
        # 取り寄せは従来どおり
        self.assertEqual(self.run_check({L_URL: [made_to_order_page(shipping="BackOrder", back=True)]})[0],
                         ("納期超過", None))

    def test_recheck_flow_same_as_back_order(self):
        # 初回は後回し（60秒以上あとの再取得）、再取得でも 納期超過 の時だけ既存の終了処理
        sync = SyncFlowTest("test_back_order_first_pass_is_deferred")
        calls, cur = sync.run_sync("納期超過", sku="l-co_43-1597")
        calls.delete.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_LT)
        calls, _ = sync.run_sync("納期超過", retry_reason=cr.YS_WAIT_LT, sku="l-co_43-1597")
        self.assertEqual(calls.delete.call_args.args[1:], ("l-co_43-1597", cr.YS_VENDOR_NAME, "納期超過"))
        # 再取得で判定不可・別の原因なら終了しない
        for status in ("判定不可", cr.YS_NOLT_STATUS):
            with self.subTest(status):
                calls, _ = sync.run_sync(status, retry_reason=cr.YS_WAIT_LT, sku="l-co_43-1597")
                calls.delete.assert_not_called()

    def test_new_listing_is_blocked(self):
        # 新規・再出品の防止（既存の経路で止まることの回帰テスト）
        from apps.publish import publish_ebay as pe
        rec = {"item_condition_id": None, "ys_shipping_type": "MadeToOrder", "ys_back_order": True}
        self.assertEqual(pe.ys_listing_ng_reason(rec, None)[0], "配送条件NG")
        # 検索（scrape_worker.YS_UNAVAILABLE_LABELS の hasMadeToOrder）でも除外済み。12/17 の worker ログで
        # 「[YS SKIP] l-co_43-1597 在庫なし・取り寄せ・予約 hasMadeToOrder」を確認（import 時の副作用があるためここでは読まない）
        self.assertTrue(cr.ys.variant_reason({"individualItemList": [
            {"skuId": "x", "stock": {"isAvailable": True}, "delivery": {"shippingType": "MadeToOrder"}}],
            "applicablePrice": 1}, check_sku_stock=False))


# ---------- 2026-12-20: 入荷待ち（谷川④ 138016813027 10keiya_169707） ----------
K_URL = f"{HOST}/10keiya/169707.html"


def waiting_page(**kw):
    kw.setdefault("seller", "10keiya")
    kw.setdefault("code", "169707")
    kw.setdefault("shipping", "Waiting")
    kw.setdefault("back", True)
    kw.setdefault("qty", 28)
    return item_page(**kw)


class WaitingTest(Base):
    def test_real_case_is_lead_time_over(self):
        # 12/20 実測: isAvailable=True quantity=28 shippingType=Waiting isBackOrder=True
        self.assertEqual(self.run_check({K_URL: [waiting_page()]}, detail={})[0], ("納期超過", None))
        self.assertEqual(self.run_check({K_URL: [waiting_page()]})[0], ("納期超過", None))

    def test_sold_out_has_priority(self):
        # 12/07 turuya783/325564: Waiting・isBackOrder=true でも isAvailable=false なら売り切れ（従来どおり）
        self.assertEqual(self.run_check({K_URL: [waiting_page(available=False, qty=0)]})[0], ("売り切れ", None))

    def test_not_explicit_waiting_is_not_ended(self):
        cases = {
            "Waiting だが isBackOrder=false": dict(back=False),
            "Waiting だが isBackOrder 不明": dict(back=None),
            "Waiting だが isBackOrder が文字列": dict(back="true"),
            "販売中の表示でない": dict(on_sale=False),
            "isOnSale 不明": dict(on_sale=None),
            "isAvailable 不明": dict(available=None),
            "大文字小文字違い": dict(shipping="waiting"),
            "壊れた値（list）": dict(shipping=["Waiting"]),
            "ストア営業中でない": dict(is_open=False),
        }
        for name, kw in cases.items():
            with self.subTest(name):
                self.assertEqual(self.run_check({K_URL: [waiting_page(**kw)]})[0], ("判定不可", None))

    def test_network_failure_is_not_ended(self):
        for name, resp in {"5xx": Resp(503), "429": Resp(429), "タイムアウト": requests.Timeout("t"),
                           "通信エラー": requests.ConnectionError("down"), "__NEXT_DATA__ なし": Resp(200)}.items():
            with self.subTest(name):
                self.assertEqual(self.run_check({K_URL: [resp]})[0], ("判定不可", None))

    def test_existing_results_unchanged(self):
        self.assertEqual(self.run_check({K_URL: [waiting_page(shipping="InStock", back=False)]})[0],
                         ("販売中", 11000))
        for st in ("BackOrder", "MadeToOrder"):
            with self.subTest(st):
                self.assertEqual(self.run_check({K_URL: [waiting_page(shipping=st)]})[0], ("納期超過", None))

    def test_recheck_flow_same_as_back_order(self):
        # 初回は後回し（RETRY_WAIT_SEC=60秒以上あとの再取得）、再取得でも 納期超過 の時だけ既存の終了処理
        self.assertGreaterEqual(cr.RETRY_WAIT_SEC, 60)
        sync = SyncFlowTest("test_back_order_first_pass_is_deferred")
        calls, cur = sync.run_sync("納期超過", sku="10keiya_169707")
        calls.delete.assert_not_called()
        calls.update.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_LT)
        calls, _ = sync.run_sync("納期超過", retry_reason=cr.YS_WAIT_LT, sku="10keiya_169707")
        self.assertEqual(calls.delete.call_args.args[1:], ("10keiya_169707", cr.YS_VENDOR_NAME, "納期超過"))
        # 再取得で判定不可・別の原因なら終了しない（在庫品への復帰は test_existing_results_unchanged の 販売中）
        for status in ("判定不可", cr.YS_NOLT_STATUS):
            with self.subTest(status):
                calls, _ = sync.run_sync(status, retry_reason=cr.YS_WAIT_LT, sku="10keiya_169707")
                calls.delete.assert_not_called()

    def test_new_listing_is_blocked(self):
        # 新規・再出品は既存の経路（InStock 以外は 配送条件NG）で除外済み。変更なしの回帰テスト
        from apps.publish import publish_ebay as pe
        rec = {"item_condition_id": None, "ys_shipping_type": "Waiting", "ys_back_order": True}
        self.assertEqual(pe.ys_listing_ng_reason(rec, None)[0], "配送条件NG")
        rec = {"item_condition_id": None, "ys_shipping_type": "Waiting", "ys_back_order": False}
        self.assertEqual(pe.ys_listing_ng_reason(rec, None)[0], "配送条件NG")
        self.assertTrue(cr.ys.variant_reason({"individualItemList": [
            {"skuId": "x", "stock": {"isAvailable": True}, "delivery": {"shippingType": "Waiting"}}],
            "applicablePrice": 1}, check_sku_stock=False))


# ---------- 2026-12-18: 選択肢・SKUの再確認の具体的な理由のログ（川島 237248662683 redrose_31ck190002） ----------
class VariantReasonLogTest(Base):
    def run_variant(self, extra):
        # 12/18 実測の値: isOnSale=True isAvailable=True quantity=None shippingType=InStock isBackOrder=False
        it = {"srid": "31ck190002", "isOnSale": True, "applicablePrice": 11800, "isNormalPurchaseDisable": False,
              "stock": {"isAvailable": True, "quantity": None},
              "delivery": {"shippingType": "InStock", "isBackOrder": False}}
        it.update(extra)
        resp = Resp(200, {"page": "/storefront/[sellerid]/item/[srid]",
                          "props": {"pageProps": {"item": it, "seller": {"id": "redrose", "isOpen": True,
                                                                        "isSuspend": False, "isClose": False}}}})
        url = f"{HOST}/redrose/31ck190002.html"
        printed = []
        with mock.patch.object(cr, "_ys_get", return_value=resp), \
                mock.patch.object(cr, "_ys_control_url", return_value=None), \
                mock.patch.object(cr.ys, "detail_days", return_value=(2, "最短12/20お届け")), \
                mock.patch.object(cr.ops_stats, "note_cause") as nc, \
                mock.patch("builtins.print", side_effect=lambda *a, **k: printed.append(" ".join(map(str, a)))):
            result = cr.check_ys_item_status(url, detail={})
        return result, printed, nc

    def test_reason_is_logged_and_cause_unchanged(self):
        sku = {"skuId": "s1", "stock": {"isAvailable": True, "quantity": 7}, "delivery": {"shippingType": "InStock"},
               "price": 12800}
        result, printed, nc = self.run_variant({"individualItemList": [sku]})
        self.assertEqual(result, ("判定不可", None))
        line = [p for p in printed if p.startswith("[YS_VARIANT]")]
        self.assertEqual(len(line), 1, printed)
        self.assertIn("理由=SKU価格不一致", line[0])
        self.assertIn("sku.price=12800", line[0])
        self.assertNotIn("quantity", line[0])   # 数量は使わない・出さない
        nc.assert_called_once_with("YS 選択肢・SKUの再確認が必要")   # 集計の原因名は従来どおり

    def test_each_reason(self):
        cases = {
            # 異なる skuId の複数SKUは 複数バリエーション（MultiVariationTest）。ここは skuId が重複して不確実なもの
            "複数SKU": {"individualItemList": [{"skuId": "a"}, {"skuId": "a"}]},
            "SKU一覧不明": {"individualItemList": None},
            "別ページの選択肢あり": {"multipleVariations": [{"x": 1}], "individualItemList": []},
            "SKU在庫・配送未確定": {"individualItemList": [{"skuId": "a", "isPreOrder": True}]},
        }
        for reason, extra in cases.items():
            with self.subTest(reason):
                result, printed, _ = self.run_variant(extra)
                self.assertEqual(result, ("判定不可", None))
                self.assertTrue(any(p.startswith("[YS_VARIANT]") and f"理由={reason}" in p for p in printed), printed)

    def test_single_item_is_not_logged(self):
        result, printed, _ = self.run_variant({"individualItemList": []})
        self.assertEqual(result, ("販売中", 11800))
        self.assertFalse(any(p.startswith("[YS_VARIANT]") for p in printed))


# ---------- 2026-12-18: 明確な複数バリエーションは再取得で確認して終了 ----------
class MultiVariationTest(Base):
    run_variant = VariantReasonLogTest.run_variant   # 継承すると VariantReasonLogTest のテストが二重に走るため

    def test_definite_multi_is_multi_status(self):
        cases = {
            "異なる skuId 2件": {"individualItemList": [{"skuId": "31ck190002"}, {"skuId": "31ck190006"}]},
            "異なる skuId 3件（価格・在庫の値は問わない）": {"individualItemList": [
                {"skuId": "a", "price": 1}, {"skuId": "b", "stock": {"isAvailable": False}}, {"skuId": "c"}]},
        }
        for name, extra in cases.items():
            with self.subTest(name):
                result, printed, nc = self.run_variant(extra)
                self.assertEqual(result, (cr.YS_MULTI_STATUS, None))
                self.assertTrue(any(p.startswith("[YS_MULTI]") for p in printed), printed)
                nc.assert_not_called()   # 判定不可の原因には数えない

    def test_uncertain_cases_stay_undetermined(self):
        cases = {
            "skuId 重複": {"individualItemList": [{"skuId": "a"}, {"skuId": " a "}]},
            "skuId 欠け": {"individualItemList": [{"skuId": "a"}, {}]},
            "skuId 空文字": {"individualItemList": [{"skuId": "a"}, {"skuId": " "}]},
            "skuId が文字列でない": {"individualItemList": [{"skuId": "a"}, {"skuId": 2}]},
            "SKU が dict でない": {"individualItemList": [{"skuId": "a"}, "b"]},
            # 別ページの選択肢は axisCount（軸の数）・真偽値だけでは終了しない（2026-12-19: 同じストアの自分と別の
            # 商品ページへの参照が要る。apps/tests/test_ys_link_variants.py）
            "別ページ axisCount=1": {"multipleVariations": {"axisCount": 1}, "individualItemList": []},
            "別ページ axisCount=2": {"multipleVariations": {"axisCount": 2}, "individualItemList": []},
            "別ページ＋異なる skuId 2件": {"multipleVariations": {"axisCount": 2},
                                       "individualItemList": [{"skuId": "a"}, {"skuId": "b"}]},
            "axisCount=0": {"multipleVariations": {"axisCount": 0}},
            "axisCount なし": {"multipleVariations": {"x": 1}},
            "axisCount が bool": {"multipleVariations": {"axisCount": True}},
            "axisCount が文字列": {"multipleVariations": {"axisCount": "2"}},
            "multipleVariations が list": {"multipleVariations": [{"axisCount": 2}]},
            "単なる価格違い（単一SKU）": {"individualItemList": [{"skuId": "a", "price": 12800,
                                                             "delivery": {"shippingType": "InStock"}}]},
            "SKU一覧不明": {"individualItemList": None},
            "SKU在庫・配送未確定": {"individualItemList": [{"skuId": "a", "isPreOrder": True}]},
        }
        for name, extra in cases.items():
            with self.subTest(name):
                result, printed, nc = self.run_variant(extra)
                self.assertEqual(result, ("判定不可", None))
                self.assertFalse(any(p.startswith("[YS_MULTI]") for p in printed), printed)
                nc.assert_called_once_with("YS 選択肢・SKUの再確認が必要")

    def test_network_failure_is_not_multi(self):
        result, _, _ = self.run_check({f"{HOST}/redrose/31ck190002.html": [Resp(503)]}, detail={})
        self.assertEqual(result, ("判定不可", None))
        result, _, _ = self.run_check({f"{HOST}/redrose/31ck190002.html": [requests.Timeout("t")]}, detail={})
        self.assertEqual(result, ("判定不可", None))

    def test_without_detail_is_not_multi(self):
        # detail なし（get_status 経由。日数・選択肢を見ない既存の経路）は従来どおり 販売中
        data = {"page": "/storefront/[sellerid]/item/[srid]", "props": {"pageProps": {
            "item": {"srid": "31ck190002", "isOnSale": True, "applicablePrice": 11800, "isNormalPurchaseDisable": False,
                     "stock": {"isAvailable": True}, "delivery": {"shippingType": "InStock", "isBackOrder": False},
                     "individualItemList": [{"skuId": "a"}, {"skuId": "b"}]},
            "seller": {"id": "redrose", "isOpen": True, "isSuspend": False, "isClose": False}}}}
        self.assertEqual(self.run_check({f"{HOST}/redrose/31ck190002.html": [Resp(200, data)]})[0], ("販売中", 11800))


class MultiVariationFlowTest(unittest.TestCase):
    """process_status_and_sync: 初回は後回し、60秒以上あとの再取得でも 複数バリエーション の時だけ既存の終了処理。"""
    SKU = "redrose_31ck190002"

    def sync(self, status, retry_reason=None):
        return SyncFlowTest("test_back_order_first_pass_is_deferred").run_sync(status, retry_reason=retry_reason,
                                                                                 sku=self.SKU)

    def test_first_pass_is_deferred(self):
        calls, cur = self.sync(cr.YS_MULTI_STATUS)
        calls.delete.assert_not_called()
        calls.update.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_MULTI)
        self.assertIn(cr.YS_WAIT_MULTI, cr.RETRY_MARKS_SQL)   # 後回しの再取得の対象になる
        self.assertLessEqual(len(cr.YS_WAIT_MULTI), max(len(m) for m in cr.RETRY_MARKS if m != cr.YS_WAIT_MULTI))

    def test_confirmed_on_recheck_ends_with_existing_path(self):
        calls, _ = self.sync(cr.YS_MULTI_STATUS, retry_reason=cr.YS_WAIT_MULTI)
        calls.delete.assert_called_once()
        self.assertEqual(calls.delete.call_args.args[1:], (self.SKU, cr.YS_VENDOR_NAME, cr.YS_MULTI_STATUS))

    def test_recheck_recovered_or_other_reason_does_not_end(self):
        for status in ("判定不可", cr.YS_NOLT_STATUS, "納期超過", "削除"):
            with self.subTest(status):
                calls, _ = self.sync(status, retry_reason=cr.YS_WAIT_MULTI)
                calls.delete.assert_not_called()

    def test_multi_after_other_mark_does_not_end(self):
        for mark in (cr.RETRY_WAIT_MARK, cr.YS_WAIT_LT, cr.YS_WAIT_404, cr.YS_WAIT_NOLT, cr.YS_WAIT_SUSPEND,
                     cr.YS_WAIT_LINKV):   # 2026-12-19: 別ページ選択肢の印の後の 複数バリエーション も終了しない
            with self.subTest(mark):
                calls, _ = self.sync(cr.YS_MULTI_STATUS, retry_reason=mark)
                calls.delete.assert_not_called()

    def test_monitoring_consistency(self):
        from apps.inventory import ops_alerts as oa
        self.assertIn(cr.YS_MULTI_STATUS, oa.ENDED_VENDOR_STATUSES)   # 終了に失敗して残れば知らせる
        rx = __import__("re")
        like = lambda p, t: rx.match("^" + rx.escape(p).replace("%", ".*").replace("_", ".") + "$", t, rx.S)  # noqa: E731
        self.assertTrue(any(like(p, "YS 複数バリエーション（再取得で確認）") for p in oa.YS_NOT_OUTAGE_CAUSES))
        self.assertFalse(any(like(p, "YS 選択肢・SKUの再確認が必要") for p in oa.YS_NOT_OUTAGE_CAUSES))


if __name__ == "__main__":
    unittest.main()
