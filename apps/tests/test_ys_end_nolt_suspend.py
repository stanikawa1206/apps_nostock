# -*- coding: utf-8 -*-
"""
Yahoo!ショッピングの出品済み商品の「納期不明」「同じストアの休止」の出品終了（2026-12-17）のテスト。
通信・DB・eBay はモック（eBay の終了は handle_listing_delete の中の _end_listing_once をモックし、既存の終了経路を通す）。
  - 正常に取得した同じ商品で納期の表示が明示的に未定 → 納期不明、同じストアの suspend.html への転送・isSuspend → ストア休止
  - 初回は終了せず後回し（同じサイクルの RETRY_WAIT_SEC 秒以上あと）、再取得でも同じ原因の時だけ既存の終了処理へ
  - 回復・原因の変化・通信失敗・489・5xx・無関係な転送・不完全データ・解析できない表示は終了しない
  - この2つの判定不可はメールしない（過去の未解決の明細を含む）。他の判定不可・終了失敗の通知は従来どおり
実行: python -m unittest apps.tests.test_ys_end_nolt_suspend
"""
import json
import sys
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import mock

import requests

_o, _e = sys.stdout, sys.stderr
from apps.inventory import check_remaining_ebay as cr  # noqa: E402  import 時に stdout をログへ差し替えるので戻す
from apps.inventory import daily_check as dc  # noqa: E402
from apps.inventory import ops_alerts as oa  # noqa: E402
from apps.inventory import ops_stats  # noqa: E402
from apps.adapters import mercari_item_status as mis  # noqa: E402
sys.stdout, sys.stderr = _o, _e

HOST = "https://store.shopping.yahoo.co.jp"
A_URL = f"{HOST}/a-little/w88020.html"
SKU = "a-little_w88020"
NOW = datetime(2026, 12, 17, 15, 0)


class Resp:
    def __init__(self, status, next_data=None, location=None):
        self.status_code = status
        self.headers = {"Location": location} if location else {}
        self.is_redirect = 300 <= status < 400 and bool(location)
        self.text = ("<html></html>" if next_data is None else
                     f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(next_data)}</script></html>')


def page(delivery=None, srid="w88020", seller="a-little", is_open=True, suspend=False, close=False, on_sale=True):
    d = {"shippingType": "InStock", "isBackOrder": False, "methodList": [], "messageText": "入荷次第発送"}
    if delivery is not None:
        d = dict(d, **delivery)
    it = {"srid": srid, "isOnSale": on_sale, "applicablePrice": 23100, "isNormalPurchaseDisable": False,
          "stock": {"isAvailable": True, "quantity": 7}, "delivery": d}
    return Resp(200, {"page": "/storefront/[sellerid]/item/[srid]",
                      "props": {"pageProps": {"item": it, "seller": {"id": seller, "isOpen": is_open,
                                                                    "isSuspend": suspend, "isClose": close}}}})


def check(*responses, detail=True):
    queue = list(responses)

    def fake_get(url):
        r = queue.pop(0)
        if isinstance(r, BaseException):
            raise r
        return r

    with mock.patch.object(cr, "_ys_get", side_effect=fake_get), \
            mock.patch.object(cr, "_ys_control_url", return_value=None), \
            mock.patch("builtins.print"):
        return cr.check_ys_item_status(A_URL, detail={} if detail else None)


class StoreSuspendCheckTest(unittest.TestCase):
    def test_redirect_to_same_store_suspend_page(self):
        # 12/17 実測: HTTP 302 Location=/a-little/suspend.html
        self.assertEqual(check(Resp(302, location="/a-little/suspend.html")), ("ストア休止", None))
        self.assertEqual(check(Resp(301, location=f"{HOST}/a-little/suspend.html")), ("ストア休止", None))
        self.assertEqual(check(Resp(307, location="suspend.html")), ("ストア休止", None))   # 相対（同じ店の下）

    def test_unrelated_or_unclear_redirects_are_not_suspension(self):
        cases = {
            "他店の suspend": "/other-store/suspend.html",
            "他ホストの suspend": "https://shopping.yahoo.co.jp/a-little/suspend.html",
            "http の suspend": "http://store.shopping.yahoo.co.jp/a-little/suspend.html",
            "クエリ付き": "/a-little/suspend.html?x=1",
            "notfound": "https://shopping.yahoo.co.jp/err/notfound.html",
            "ストアトップ": "/a-little/",
            "別ページ": "/a-little/suspend.htm",
            "ログイン": "https://login.yahoo.co.jp/?.done=/a-little/suspend.html",
        }
        for name, loc in cases.items():
            with self.subTest(name):
                self.assertEqual(check(Resp(302, location=loc)), ("判定不可", None))
        self.assertEqual(check(Resp(304, location="/a-little/suspend.html")), ("判定不可", None))
        self.assertEqual(check(Resp(302)), ("判定不可", None))   # Location なし

    def test_page_suspend_flag(self):
        self.assertEqual(check(page(is_open=False, suspend=True)), ("ストア休止", None))
        unclear = {
            "休業（isOpen=false のみ）": dict(is_open=False),
            "閉店": dict(is_open=False, close=True),
            "休止と閉店": dict(is_open=False, suspend=True, close=True),
            "isOpen=true と isSuspend の矛盾": dict(is_open=True, suspend=True),
            "isSuspend 不明": dict(is_open=False, suspend=None),
        }
        for name, kw in unclear.items():
            with self.subTest(name):
                self.assertEqual(check(page(**kw)), ("判定不可", None))

    def test_suspend_flag_on_other_item_or_store_is_not_suspension(self):
        self.assertEqual(check(page(srid="other", is_open=False, suspend=True)), ("判定不可", None))
        self.assertEqual(check(page(seller="other-store", is_open=False, suspend=True)), ("判定不可", None))

    def test_network_limits_and_server_errors_are_not_ended(self):
        for name, r in {"489": Resp(489), "503": Resp(503), "429": Resp(429), "500": Resp(500),
                        "タイムアウト": requests.Timeout("t"), "接続失敗": requests.ConnectionError("c"),
                        "__NEXT_DATA__ なし": Resp(200), "壊れた JSON": SimpleNamespace(
                            status_code=200, headers={}, is_redirect=False,
                            text='<script id="__NEXT_DATA__">{broken</script>')}.items():
            with self.subTest(name):
                self.assertEqual(check(r), ("判定不可", None))

    def test_pause_still_propagates(self):
        with self.assertRaises(cr.YsRemainingPaused):
            check(cr.YsRemainingPaused(A_URL))


# 実例（_work_in_progress/yahoo_shopping_shops_20261203/probe_20261205/raw・a-little の 12/16 実測）の配送データ
REAL_5980WATCH = {  # 発送日情報なし・最短到着日なし（正常な商品ページ）
    "additionalText": None, "isGoodDelivery": False, "goodDeliveryLabel": "None", "shippingType": "InStock",
    "messageText": "発送日情報なし", "shippingManageNo": "", "holidayList": [], "isHolidayShipping": False,
    "inventoryMessage": "", "isBackOrder": False, "hasDeliveryDate": False,
    "methodList": [{"messageText": "ー", "deliveryMethodNo": 1, "deliveryMethodName": "佐川急便", "shortestDate": None,
                    "deadlineTime": None, "canSpecifyDate": False, "destinationType": "Normal", "deliveryTextList": []}]}
REAL_ALITTLE = {  # 発売して0〜2日後に発送予定（発売予定日が無い・過ぎた予約の表示）
    "additionalText": "", "shippingType": "InStock", "isBackOrder": False, "messageText": "発売して0〜2日後に発送予定",
    "inventoryMessage": "入荷待ち", "hasDeliveryDate": False, "holidayList": [],
    "methodList": [{"messageText": "ー", "deliveryMethodNo": 2, "deliveryMethodName": "予約商品", "shortestDate": None,
                    "deadlineTime": None, "canSpecifyDate": False}]}
REAL_BRANDDEPOT = {  # 12時までの注文で12/14までに発送予定（最短到着日あり → 通常は 販売中）
    "additionalText": None, "shippingType": "InStock", "isBackOrder": False,
    "messageText": "12時までの注文で12/14までに発送予定", "shippingManageNo": "7",
    "holidayList": [20792, 20793, 20799, 20800, 20806, 20807, 20813, 20814, 20819, 20820, 20821, 20827, 20828],
    "isHolidayShipping": False, "inventoryMessage": "", "hasDeliveryDate": False,
    "methodList": [{"messageText": "最短 2026/12/19(土)〜", "deliveryMethodNo": 4, "deliveryMethodName": "佐川急便",
                    "shortestDate": "20261219", "canSpecifyDate": True, "destinationType": "Normal"}]}


def real(base, **over):
    d = json.loads(json.dumps(base))
    d.update(over)
    return d


class NoLeadTimeCheckTest(unittest.TestCase):
    def run_real(self, delivery):
        with mock.patch.object(cr.ys, "jst_today", return_value=NOW.date()), \
                mock.patch.object(cr.ys, "variant_reason", return_value=""):
            return check(page(delivery))

    def test_real_normal_pages_without_lead_time_are_nolt(self):
        self.assertEqual(self.run_real(REAL_5980WATCH), ("納期不明", None))
        self.assertEqual(self.run_real(REAL_ALITTLE), ("納期不明", None))

    def test_empty_or_unspecifiable_lead_time_is_nolt(self):
        texts = ["", None, "ー", "なし", "未定", "発送日未定", "入荷次第発送", "お取り寄せ（発送日未定）", "予約受付中",
                 "受注生産", "入荷後3日以内に発送", "発売後1〜2週間で発送予定", "準備ができ次第発送", "お届け日は後日ご連絡"]
        for t in texts:
            with self.subTest(t):
                self.assertEqual(self.run_real(real(REAL_5980WATCH, messageText=t)), ("納期不明", None))

    def test_definite_lead_time_or_negation_is_not_ended(self):
        texts = [
            "12時までの注文で12/14までに発送予定",          # 実例（日付が過ぎて到着日を計算できない）
            "24時までの注文で12/8〜12/10の間に発送予定",     # 実例（komehyo）
            "ご注文から2〜3日で発送", "1週間以内に発送", "12月20日発送", "即日発送します", "翌営業日に発送",
            "予約商品ではありません。2日以内に発送", "予約不要", "入荷済み", "在庫ありのため即納", "発売中",
            "取り寄せではございません", "入荷待ちですが最短明日発送",
        ]
        for t in texts:
            with self.subTest(t):
                self.assertEqual(self.run_real(real(REAL_5980WATCH, messageText=t)), ("判定不可", None))
        # 営業日の表示で休業日カレンダーが無い（数えられない）→ 終了しない。カレンダーがあれば従来どおり 販売中
        self.assertEqual(self.run_real(real(REAL_5980WATCH, messageText="3営業日以内に発送", holidayList=None)),
                         ("判定不可", None))
        self.assertEqual(self.run_real(real(REAL_5980WATCH, messageText="3営業日以内に発送")), ("販売中", 23100))

    def test_broken_or_incomplete_delivery_data_is_not_ended(self):
        cases = {
            "delivery が文字列": "x",
            "messageText が数値": real(REAL_5980WATCH, messageText=3),
            "messageText の項目なし": {k: v for k, v in REAL_5980WATCH.items() if k != "messageText"},
            "methodList の項目なし": {k: v for k, v in REAL_5980WATCH.items() if k != "methodList"},
            "methodList が辞書": real(REAL_5980WATCH, methodList={"x": 1}),
            "methodList の要素が文字列": real(REAL_5980WATCH, methodList=["x"]),
            "shortestDate が辞書": real(REAL_5980WATCH, methodList=[{"shortestDate": {"d": 1}}]),
            "holidayList が文字列": real(REAL_5980WATCH, holidayList="x"),
            "到着日の形式不正": real(REAL_5980WATCH, methodList=[{"shortestDate": "2026-12-19"}]),
            "到着日が暦にない": real(REAL_5980WATCH, methodList=[{"shortestDate": "20261340"}]),
            "到着日が過去": real(REAL_5980WATCH, methodList=[{"shortestDate": "20200101"}]),
        }
        for name, d in cases.items():
            with self.subTest(name):
                it_page = page()
                nd = json.loads(it_page.text.split('application/json">', 1)[1].rsplit("</script>", 1)[0])
                nd["props"]["pageProps"]["item"]["delivery"] = d
                with mock.patch.object(cr.ys, "jst_today", return_value=NOW.date()):
                    self.assertEqual(check(Resp(200, nd)), ("判定不可", None))

    def test_broken_page_json_schema_is_not_ended(self):
        item = {"srid": "w88020", "isOnSale": True, "applicablePrice": 23100, "isNormalPurchaseDisable": False,
                "stock": {"isAvailable": True, "quantity": 7}, "delivery": REAL_5980WATCH}
        seller = {"id": "a-little", "isOpen": True, "isSuspend": False, "isClose": False}
        cases = {
            "最上位が配列": [1],
            "props が文字列": {"props": "x"},
            "pageProps が配列": {"props": {"pageProps": [1]}},
            "item が配列": {"props": {"pageProps": {"item": [item], "seller": seller}}},
            "seller が文字列": {"props": {"pageProps": {"item": item, "seller": "a-little"}}},
            "stock が文字列": {"props": {"pageProps": {"item": dict(item, stock="x"), "seller": seller}}},
        }
        for name, nd in cases.items():
            with self.subTest(name):
                self.assertEqual(check(Resp(200, nd)), ("判定不可", None))
        ok = {"props": {"pageProps": {"item": item, "seller": seller}}}
        self.assertEqual(check(Resp(200, ok)), ("納期不明", None))   # 同じデータが正常な形なら 納期不明

    def test_real_page_with_arrival_date_is_on_sale(self):
        self.assertEqual(self.run_real(REAL_BRANDDEPOT), ("販売中", 23100))

    def test_missing_price_stock_or_item_is_not_nolt(self):
        for name, over in {"価格なし": {"applicablePrice": None}, "在庫数の項目なし": {"stock": {}},
                           "在庫なしの表示": {"stock": {"isAvailable": None}}, "購入不可": {"isNormalPurchaseDisable": True},
                           "販売中の表示なし": {"isOnSale": None}}.items():
            with self.subTest(name):
                p = page(REAL_5980WATCH)
                nd = json.loads(p.text.split('application/json">', 1)[1].rsplit("</script>", 1)[0])
                nd["props"]["pageProps"]["item"].update(over)
                self.assertEqual(check(Resp(200, nd)), ("判定不可", None))

    def test_normal_lead_time_unchanged(self):
        with mock.patch.object(cr.ys, "variant_reason", return_value=""), \
                mock.patch.object(cr.ys, "jst_today", return_value=NOW.date()):
            self.assertEqual(check(page({"methodList": [{"shortestDate": "20261219"}], "messageText": ""})),
                             ("販売中", 23100))

    def test_other_item_or_unclear_stock_is_not_nolt(self):
        self.assertEqual(check(page(srid="other")), ("判定不可", None))          # 同じ商品でない
        self.assertEqual(check(page({"shippingType": None})), ("判定不可", None))  # 在庫品か不明
        self.assertEqual(check(page(on_sale=False)), ("判定不可", None))

    def test_without_detail_does_not_judge_lead_time(self):
        self.assertEqual(check(page(), detail=False), ("販売中", 23100))   # 従来どおり（YS は常に detail あり）

    def test_existing_back_order_and_preorder_paths_unchanged(self):
        self.assertEqual(check(page({"shippingType": "BackOrder", "isBackOrder": True})), ("納期超過", None))


class SyncEndFlowTest(unittest.TestCase):
    """process_status_and_sync → 既存の handle_listing_delete（eBay の終了 _end_listing_once はモック）。"""

    def sync(self, status, retry_reason=None, end_result=(True, None, False), price=None):
        row = {"vendor_name": cr.YS_VENDOR_NAME, "vendor_item_id": SKU, "account": "川島",
               "listing_id": "237250000001", "preset": "p", "mode": "DDP", "low_usd_target": 100.0,
               "high_usd_target": 2000.0, "has_preset": True, "retry_pass": retry_reason is not None,
               "retry_reason": retry_reason}

        def fake_check(url, detail=None):
            if status == "販売中":
                detail.update(days=2, text="最短12/19お届け", lt=5)
            return status, price

        m = SimpleNamespace(update=mock.MagicMock(), issue=mock.MagicMock(), end=mock.MagicMock(return_value=end_result),
                            record=mock.MagicMock(), conn=mock.MagicMock())
        m.cur = m.conn.cursor.return_value.__enter__.return_value
        with mock.patch.object(cr, "check_ys_item_status", side_effect=fake_check), \
                mock.patch.object(cr, "get_vendor_item_price", return_value=23100), \
                mock.patch.object(cr, "update_vendor_item_price_and_status", m.update), \
                mock.patch.object(cr, "sync_ys_lt"), \
                mock.patch.object(ops_stats, "issue", m.issue), mock.patch.object(ops_stats, "count"), \
                mock.patch.object(ops_stats, "resolve_undetermined_if_rechecked"), \
                mock.patch.object(mis, "get_active_listing_for_action", return_value=("237250000001", "川島")), \
                mock.patch.object(mis, "_end_listing_once", m.end), \
                mock.patch.object(mis, "record_listing_ended", m.record), \
                mock.patch.object(mis, "EBAY_RETRY_WAITS", (0,)), \
                mock.patch("builtins.print"):
            cr.process_status_and_sync(m.conn, mock.MagicMock(), None, row, "MOUSE")
        return m

    def marks(self, m):
        return [c.args[1][0] for c in m.cur.execute.call_args_list
                if "remaining_check_by = ?" in c.args[0] and "remaining_check_lock = SYSDATETIME()" in c.args[0]]

    def test_first_pass_is_deferred_without_ending_or_issue(self):
        for status, mark in (("納期不明", cr.YS_WAIT_NOLT), ("ストア休止", cr.YS_WAIT_SUSPEND)):
            with self.subTest(status):
                m = self.sync(status)
                m.end.assert_not_called()
                m.update.assert_not_called()      # status・価格は書かない
                m.issue.assert_not_called()       # 判定不可の明細（メールの元）も作らない
                self.assertEqual(self.marks(m), [mark])
                self.assertFalse(any("remaining_check_at" in c.args[0] for c in m.cur.execute.call_args_list))

    def test_same_cause_on_recheck_goes_to_existing_end_path(self):
        for status, mark in (("納期不明", cr.YS_WAIT_NOLT), ("ストア休止", cr.YS_WAIT_SUSPEND)):
            with self.subTest(status):
                m = self.sync(status, retry_reason=mark)
                m.end.assert_called_once_with("川島", "237250000001", SKU, status)
                m.record.assert_called_once()
                self.assertEqual(m.record.call_args.args[5], status)          # delete_reason
                self.assertEqual(m.update.call_args.args[-1], status)          # vendor_item.status
                m.issue.assert_not_called()
                self.assertTrue(any("remaining_check_at = SYSDATETIME()" in c.args[0]
                                    for c in m.cur.execute.call_args_list))

    def test_recovered_on_recheck_is_not_ended(self):
        m = self.sync("販売中", retry_reason=cr.YS_WAIT_NOLT, price=23100)
        m.end.assert_not_called()
        self.assertEqual(m.update.call_args.args[-1], "販売中")
        m = self.sync("販売中", retry_reason=cr.YS_WAIT_SUSPEND, price=23100)
        m.end.assert_not_called()

    def test_cause_change_on_recheck_is_not_ended(self):
        cases = [("ストア休止", cr.YS_WAIT_NOLT), ("納期不明", cr.YS_WAIT_SUSPEND), ("判定不可", cr.YS_WAIT_NOLT),
                 ("判定不可", cr.YS_WAIT_SUSPEND), ("納期不明", cr.RETRY_WAIT_MARK), ("ストア休止", cr.RETRY_WAIT_MARK),
                 ("納期不明", cr.YS_WAIT_LT), ("ストア休止", cr.YS_WAIT_404), ("納期超過", cr.YS_WAIT_NOLT),
                 ("削除", cr.YS_WAIT_SUSPEND)]
        for status, mark in cases:
            with self.subTest(f"{mark}→{status}"):
                m = self.sync(status, retry_reason=mark)
                m.end.assert_not_called()
                self.assertEqual(m.update.call_args.args[-1], "判定不可")   # 出品維持・次回再確認
                m.issue.assert_called_once()

    def test_cause_changed_between_the_two_conditions_is_not_mailed(self):
        m = self.sync("ストア休止", retry_reason=cr.YS_WAIT_NOLT)
        kind, vendor, sku, cause = m.issue.call_args.args[:4]
        self.assertEqual((kind, sku), ("判定不可", SKU))
        self.assertTrue(cause.startswith("YS ストア休止（後回しの前と原因が違う"))
        self.assertTrue(dc.undetermined_mail_excluded(vendor, cause))
        m = self.sync("判定不可", retry_reason=cr.YS_WAIT_SUSPEND)
        self.assertFalse(dc.undetermined_mail_excluded(cr.YS_VENDOR_NAME, m.issue.call_args.args[3]))

    def test_end_failure_is_still_recorded_for_alerts(self):
        m = self.sync("ストア休止", retry_reason=cr.YS_WAIT_SUSPEND, end_result=(False, "eBay error 1047", False))
        m.end.assert_called_once()
        m.record.assert_not_called()
        kinds = [c.args[0] for c in m.issue.call_args_list]
        self.assertEqual(kinds, ["出品終了失敗"])
        self.assertIn("ストア休止", m.issue.call_args.args[3])
        self.assertIn("ストア休止", oa.ENDED_VENDOR_STATUSES)   # 出品中のまま残れば 仕入不可出品中 で知らせる
        self.assertIn("納期不明", oa.ENDED_VENDOR_STATUSES)

    def test_existing_lead_time_over_and_404_flows_unchanged(self):
        m = self.sync("納期超過")
        self.assertEqual(self.marks(m), [cr.YS_WAIT_LT])
        m = self.sync("納期超過", retry_reason=cr.YS_WAIT_LT)
        m.end.assert_called_once_with("川島", "237250000001", SKU, "納期超過")
        m = self.sync("削除")
        self.assertEqual(self.marks(m), [cr.YS_WAIT_404])
        m = self.sync("削除", retry_reason=cr.YS_WAIT_404)
        m.end.assert_called_once_with("川島", "237250000001", SKU, "削除")


class RetryIntervalTest(unittest.TestCase):
    def setUp(self):
        p = mock.patch.object(cr, "_ys_remaining_paused", return_value=False)
        p.start()
        self.addCleanup(p.stop)

    def test_new_marks_wait_retry_seconds_in_same_cycle(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.fetchall.return_value = []
        cr.pull_remaining_targets(conn, "MOUSE")
        sql = conn.cursor.return_value.execute.call_args.args[0]
        for mark in (cr.YS_WAIT_NOLT, cr.YS_WAIT_SUSPEND):
            self.assertIn(mark, cr.RETRY_MARKS)
            self.assertIn(f"N'{mark}'", sql)
            self.assertLessEqual(len(mark), len("x162-43-15-160"))   # remaining_check_by の既存の値の長さ以内
        self.assertIn(f"DATEADD(SECOND, -{cr.RETRY_WAIT_SEC}, SYSDATETIME())", sql)
        self.assertEqual(cr.RETRY_WAIT_SEC, 60)
        # 後回しの再取得は remaining_check_at を書かない同じサイクルの中（reset_remaining_flags がサイクルの開始で印を消す）
        self.assertIn("v.remaining_check_at IS NULL", sql)

    def test_marked_rows_are_flagged_as_retry_pass(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.fetchall.return_value = [
            ("Yahoo!ショッピング", SKU, "川島", "1", "p", "DDP", 1, 2, "p", cr.YS_WAIT_SUSPEND)]
        rows = cr.pull_remaining_targets(conn, "MOUSE")
        self.assertTrue(rows[0]["retry_pass"])
        self.assertEqual(rows[0]["retry_reason"], cr.YS_WAIT_SUSPEND)


def issue(cause, occ=3, vendor="Yahoo!ショッピング", sku=SKU, issue_id=1, notified_at=None):
    return SimpleNamespace(issue_id=issue_id, vendor_name=vendor, vendor_item_id=sku, account="川島",
                           listing_id="237250000001", cause=cause, first_at=NOW - timedelta(hours=20), last_at=NOW,
                           occurrences=occ, notified_at=notified_at)


class MailSuppressionTest(unittest.TestCase):
    EXCLUDED = ("YS 納期不明", "YS 納期不明（再取得で確認）", "YS 納期不明（後回しの前と原因が違う・次回再確認）",
                "YS ストア休止（後回しの前と原因が違う・次回再確認）",
                "YS HTTP 302 リダイレクト Location=/a-little/suspend.html",       # 過去の未解決の明細（12/17）
                "YS HTTP 301 リダイレクト Location=https://store.shopping.yahoo.co.jp/x/suspend.html")
    MAILED = ("YS 納期を確認できない（納期の表示を解析できない 発売して0〜2日後に発送予定）",
              "YS 納期を確認できない（配送の表示なし）", "YS ストア営業中でない isOpen=False isSuspend=False isClose=True",
              "YS HTTP 302 リダイレクト Location=https://shopping.yahoo.co.jp/err/notfound.html",
              "YS HTTP 302 リダイレクト Location=/a-little/suspend.html.bak", "YS HTTP 503", "YS ReadTimeout: x",
              "YS 404×2 だが同じストアの対照商品が無く、ストアトップ HTTP 302", "YS 在庫品か確定できない", "")

    def test_rule(self):
        for c in self.EXCLUDED:
            self.assertTrue(dc.undetermined_mail_excluded("Yahoo!ショッピング", c), c)
            self.assertFalse(dc.undetermined_mail_excluded("メルカリ", c), c)
        for c in self.MAILED:
            self.assertFalse(dc.undetermined_mail_excluded("Yahoo!ショッピング", c), c)
        self.assertFalse(dc.undetermined_mail_excluded("Yahoo!ショッピング", None))

    def notify(self, rows):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value
        cur.execute.return_value.fetchall.return_value = rows
        with mock.patch.object(dc, "send_mail", return_value=True) as sm, mock.patch("builtins.print"):
            total = dc.notify_undetermined_remaining(conn, NOW - timedelta(minutes=40))
        return total, sm, [c.args[0] for c in cur.execute.call_args_list]

    def test_past_unresolved_issues_of_the_two_conditions_are_not_mailed(self):
        rows = [issue(c, issue_id=i) for i, c in enumerate(self.EXCLUDED, start=1)]
        total, sm, sqls = self.notify(rows)
        self.assertEqual(total, len(rows))
        sm.assert_not_called()
        self.assertFalse(any("notified_at = SYSDATETIME()" in s for s in sqls))

    def test_other_undetermined_issues_are_still_mailed(self):
        rows = [issue("YS 納期不明", issue_id=1, sku="a-little_w88022"),
                issue("YS HTTP 503", issue_id=2, sku="j-field_x"),
                issue("items/get 応答なし", vendor="メルカリ", issue_id=3, sku="m1")]
        total, sm, sqls = self.notify(rows)
        self.assertEqual(total, 3)
        subject, body = sm.call_args.args
        self.assertIn("2件", subject)
        self.assertIn("j-field/x.html", body)
        self.assertNotIn("w88022", body)
        self.assertTrue(any("IN (2, 3)" in s for s in sqls))


class OutageAlertCauseTest(unittest.TestCase):
    def _like(self, pattern, text):
        import re
        rx = "^" + re.escape(pattern).replace("%", ".*").replace("_", ".") + "$"
        return re.match(rx, text, re.S) is not None

    def test_causes(self):
        not_outage = ("YS 納期不明（再取得で確認）", "YS ストア休止（再取得で確認）",
                      "YS 納期を確認できない（納期の表示を解析できない x）",
                      "YS HTTP 302 リダイレクト Location=/a-little/suspend.html")
        counted = ("YS ストア営業中でない isOpen=False isSuspend=False isClose=False", "YS HTTP 503", "ReadTimeout")
        for c in not_outage:
            self.assertTrue(any(self._like(p, c) for p in oa.YS_NOT_OUTAGE_CAUSES), c)
        for c in counted:
            self.assertFalse(any(self._like(p, c) for p in oa.YS_NOT_OUTAGE_CAUSES), c)


if __name__ == "__main__":
    unittest.main()
