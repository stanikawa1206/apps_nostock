# -*- coding: utf-8 -*-
"""
2026-12-15 の改修のテスト: YS の価格更新が画像の解像度不足(25002)で失敗した時だけ、
同じ出品の画像を /i/l/ 等の実寸確認済み URL に直して価格更新を1回だけ再試行する。
モックのみ。eBay・DB・Yahoo の画像サーバーには接続しない。

実行: python -m unittest apps.tests.test_ys_image_repair -v
"""
import contextlib
import copy
import hashlib
import io
import unittest
from io import BytesIO
from unittest import mock

from PIL import Image

from apps.adapters import ebay_api as ea
from apps.adapters import mercari_item_status as mis
from apps.publish import ys_images as yi

N = "https://item-shopping.c.yimg.jp/i/n/"
L = "https://item-shopping.c.yimg.jp/i/l/"
PLACEHOLDER = b"GIF89a placeholder bytes"
RES_ERR = ("publish_error_25002:A user error has occurred. The resolution for provided picture(s) is too low. "
           "Please provide pictures that are at least 500 pixels on the longest side.")


def jpeg(w, h):
    buf = BytesIO()
    Image.new("RGB", (w, h), (200, 100, 50)).save(buf, "JPEG", quality=90)
    return buf.getvalue()


class Resp:
    def __init__(self, status, content=b"", data=None):
        self.status_code, self.content, self._data = status, content, data

    def json(self):
        if self._data is None:
            raise ValueError("no json")
        return self._data


def fake_get(table):
    def _get(url, headers=None, timeout=None):
        v = table.get(url, (200, PLACEHOLDER))
        if isinstance(v, Exception):
            raise v
        return Resp(*v)
    return _get


class Base(unittest.TestCase):
    def setUp(self):
        self._p = mock.patch.multiple(yi, _placeholder_probed=True,
                                      _PLACEHOLDER_SHA256={hashlib.sha256(PLACEHOLDER).hexdigest()})
        self._p.start()
        self._out = contextlib.redirect_stdout(io.StringIO())
        self._out.__enter__()

    def tearDown(self):
        self._out.__exit__(None, None, None)
        self._p.stop()


class RepairUrlsTest(Base):
    def test_order_kept_small_replaced_others_untouched(self):
        other = "https://pub.r2.dev/x.jpg"
        t = {L + "a": (200, jpeg(600, 600)), L + "b": (200, jpeg(600, 600))}
        m = {}
        out, why = yi.repair_image_urls([N + "a", other, N + "b"], get=fake_get(t), replaced_map=m)
        self.assertEqual(out, [L + "a", other, L + "b"])
        self.assertEqual(m, {N + "a": L + "a", N + "b": L + "b"})
        self.assertIn("置換2枚", why)

    def test_placeholder_and_small_dropped_no_substitute(self):
        # b は /i/l/ が代替画像・元も 410px → 外す（代わりの画像は入れない）
        t = {L + "a": (200, jpeg(600, 600)), N + "b": (200, jpeg(410, 410))}
        out, why = yi.repair_image_urls([N + "a", N + "b"], get=fake_get(t))
        self.assertEqual(out, [L + "a"])
        self.assertIn("除外1枚", why)

    def test_all_unusable_is_not_repaired(self):
        out, why = yi.repair_image_urls([N + "a", N + "b"], get=fake_get({}))
        self.assertIsNone(out)
        self.assertIn("使える YS の画像なし", why)

    def test_nothing_to_change(self):
        out, why = yi.repair_image_urls([L + "a"], get=fake_get({L + "a": (200, jpeg(600, 600))}))
        self.assertIsNone(out)

    def test_timeout_changes_nothing(self):
        ticks = iter([0, 0, 1000])
        t = {L + "a": (200, jpeg(600, 600))}
        out, why = yi.repair_image_urls([N + "a", N + "b"], get=fake_get(t), clock=lambda: next(ticks))
        self.assertIsNone(out)
        self.assertIn("時間切れ", why)


class ResolutionErrorTest(unittest.TestCase):
    def test_only_resolution_25002(self):
        self.assertTrue(ea.is_picture_resolution_failure(RES_ERR))
        self.assertTrue(ea.is_picture_resolution_failure(RES_ERR.replace("publish_", "inventory_put_", 1)))
        for e in ("publish_error_25002:System error. Unable to process your request.",
                  "inventory_put_error_25002:You've reached the amount you can list",
                  "publish_error_25002:identical items from the same seller",
                  "publish_error_25019:The resolution for provided picture(s) is too low",
                  "offer_not_found_for_sku", "", None):
            self.assertFalse(ea.is_picture_resolution_failure(e), e)


SKU, LID, ACC = "ys-store_item1", "920248442455", "貴文"
ITEM = {"sku": SKU, "locale": "en_US", "groupIds": ["g"], "condition": "USED_EXCELLENT",
        "availability": {"shipToLocationAvailability": {"quantity": 1}},
        "product": {"title": "T", "description": "D", "aspects": {"Brand": ["X"]},
                    "imageUrls": [N + "a", N + "b"]}}
OFFER = {"sku": SKU, "offerId": "O1", "marketplaceId": "EBAY_US", "status": "PUBLISHED",
         "listing": {"listingStatus": "ACTIVE", "listingId": LID}}


class RepairListingTest(Base):
    def run_repair(self, offer=OFFER, after_change=None, put_status=204):
        state = {"item": copy.deepcopy(ITEM), "puts": []}

        def rget(url, headers=None, timeout=None):
            return Resp(200, data=copy.deepcopy(state["item"]))

        def rput(url, headers=None, json=None, timeout=None):
            state["puts"].append(copy.deepcopy(json))
            if put_status < 400:
                state["item"] = dict(copy.deepcopy(json), sku=SKU, groupIds=["g"])
                if after_change:
                    after_change(state["item"])
                return Resp(put_status, data={})
            return Resp(put_status, data={"errors": [{"errorId": 25002, "message": "bad"}]})

        imgs = {L + "a": (200, jpeg(600, 600)), L + "b": (200, jpeg(600, 600))}
        with mock.patch.object(ea, "get_access_token_new", return_value="tok"), \
                mock.patch.object(ea, "_inventory_find_offer_by_sku", return_value={"kind": "found", "offer_id": "O1"}), \
                mock.patch.object(ea, "_inventory_get_offer", return_value=copy.deepcopy(offer)), \
                mock.patch.object(ea.requests, "get", side_effect=rget), \
                mock.patch.object(ea.requests, "put", side_effect=rput):
            return ea.repair_ys_listing_images(ACC, SKU, LID, get=fake_get(imgs)), state

    def test_success_changes_only_images(self):
        rep, st = self.run_repair()
        self.assertTrue(rep["ok"], rep)
        self.assertEqual(rep["new"], [L + "a", L + "b"])
        self.assertEqual(rep["replaced"], {N + "a": L + "a", N + "b": L + "b"})
        body = st["puts"][0]
        self.assertNotIn("sku", body)
        self.assertNotIn("groupIds", body)
        self.assertEqual(body["availability"], ITEM["availability"])     # 数量はそのまま
        self.assertEqual({k: v for k, v in body["product"].items() if k != "imageUrls"},
                         {k: v for k, v in ITEM["product"].items() if k != "imageUrls"})

    def test_listing_mismatch_no_put(self):
        rep, st = self.run_repair(offer=dict(OFFER, listing={"listingStatus": "ACTIVE", "listingId": "999"}))
        self.assertFalse(rep["ok"])
        self.assertEqual(st["puts"], [])

    def test_ended_offer_no_put(self):
        rep, st = self.run_repair(offer=dict(OFFER, listing={"listingStatus": "ENDED", "listingId": LID}))
        self.assertFalse(rep["ok"])
        self.assertEqual(st["puts"], [])

    def test_put_error_is_failure(self):
        rep, _ = self.run_repair(put_status=400)
        self.assertFalse(rep["ok"])
        self.assertIn("PUT 400", rep["reason"])

    def test_other_field_changed_is_failure(self):
        def sold(item):
            item["availability"] = {"shipToLocationAvailability": {"quantity": 0}}
        rep, _ = self.run_repair(after_change=sold)
        self.assertFalse(rep["ok"])
        self.assertIn("画像以外", rep["reason"])


class HandleTest(unittest.TestCase):
    def setUp(self):
        mis._ys_image_repair_tried.clear()

    def run_handle(self, first, vendor="Yahoo!ショッピング", repair=None, retry=None, prev_error=None):
        conn = mock.MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (prev_error,)
        results = [dict(first)] + ([dict(retry)] if retry else [])
        repair = repair or {"ok": True, "reason": "置換2枚・除外0枚", "replaced": {N + "a": L + "a"}}
        out = {"raised": False}
        with mock.patch.object(mis, "get_active_listing_for_action", return_value=(LID, ACC)), \
                mock.patch.object(mis, "update_ebay_price_rest", side_effect=results) as upd, \
                mock.patch.object(mis, "repair_ys_listing_images", return_value=repair) as rep, \
                mock.patch.object(mis, "_replace_vendor_item_images", return_value=1) as dbimg, \
                mock.patch.object(mis, "_record_price_update_pending") as rec, \
                mock.patch.object(mis, "_clear_price_update_pending") as clear, \
                mock.patch.object(mis, "_delete_listing_after_price_failure") as delete, \
                mock.patch.object(mis, "mark_listing_deleted_if_ended", return_value=False), \
                mock.patch.object(mis, "_get_listing_start_price", return_value=mis.Decimal("129.99")), \
                mock.patch.object(mis.policy_event, "record"), \
                mock.patch.object(mis.ops_stats, "count"), \
                mock.patch.object(mis, "send_mail"), \
                mock.patch.object(mis.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()):
            try:
                mis.handle_listing_price_update(conn, SKU, vendor, 139.99)
            except RuntimeError:
                out["raised"] = True
        delete.assert_not_called()
        out.update(upd=upd.call_count, rep=rep.call_count, db=dbimg.call_count, clear=clear.call_count,
                   rec=rec.call_args)
        return out

    FAIL = {"success": False, "sku": SKU, "error": RES_ERR, "old_price": "129.99"}

    def test_ys_resolution_repaired_and_price_retried_once(self):
        r = self.run_handle(self.FAIL, retry={"success": True, "sku": SKU})
        self.assertEqual((r["upd"], r["rep"], r["db"], r["clear"], r["raised"]), (2, 1, 1, 1, False))
        self.assertIsNone(r["rec"])

    def test_retry_failure_goes_to_existing_pending_with_note(self):
        r = self.run_handle(self.FAIL, retry=self.FAIL)
        self.assertEqual((r["upd"], r["rep"], r["raised"], r["clear"]), (2, 1, True, 0))
        self.assertIn(mis.YS_IMAGE_REPAIR_MARK, r["rec"].args[4])

    def test_repair_failure_no_price_retry(self):
        r = self.run_handle(self.FAIL, repair={"ok": False, "reason": "使える YS の画像なし"})
        self.assertEqual((r["upd"], r["rep"], r["db"], r["raised"]), (1, 1, 0, True))
        self.assertIn("使える YS の画像なし", r["rec"].args[4])

    def test_other_vendor_unchanged(self):
        r = self.run_handle(self.FAIL, vendor="メルカリ")
        self.assertEqual((r["upd"], r["rep"], r["raised"]), (1, 0, True))

    def test_other_error_unchanged(self):
        r = self.run_handle(dict(self.FAIL, error="publish_error_25002:A user error has occurred."))
        self.assertEqual((r["upd"], r["rep"], r["raised"]), (1, 0, True))

    def test_once_per_listing_in_process(self):
        self.run_handle(self.FAIL, retry=self.FAIL)
        r = self.run_handle(self.FAIL)
        self.assertEqual((r["upd"], r["rep"]), (1, 0))
        self.assertIn("再実施なし", r["rec"].args[4])

    def test_not_repeated_after_previous_attempt_recorded(self):
        prev = f"{mis.PRICE_PENDING_PREFIX}[未通知:値上げ・要確認]:{RES_ERR} / {mis.YS_IMAGE_REPAIR_MARK}失敗: x"
        r = self.run_handle(self.FAIL, prev_error=prev)
        self.assertEqual((r["upd"], r["rep"]), (1, 0))


class VendorItemImagesTest(unittest.TestCase):
    def test_only_replaced_urls_change(self):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        row = [N + "a", N + "b", N + "c"] + [None] * 17
        cur.fetchone.return_value = row
        cur.rowcount = 1
        n = mis._replace_vendor_item_images(conn, SKU, {N + "a": L + "a", N + "c": L + "c"})
        self.assertEqual(n, 1)
        params = cur.execute.call_args_list[1].args[1]
        self.assertEqual(list(params[:3]), [L + "a", N + "b", L + "c"])
        self.assertEqual(params[-2:], (SKU, "Yahoo!ショッピング"))


if __name__ == "__main__":
    unittest.main()
