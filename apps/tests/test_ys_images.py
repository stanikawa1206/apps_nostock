# -*- coding: utf-8 -*-
"""
2026-12-15 の改修のテスト: Yahoo!ショッピングの出品画像を /i/l/ 優先・実寸で選ぶ（apps.publish.ys_images）。
eBay・DB には接続しない。最後の KnownRealImages だけ Yahoo の画像サーバーに実際に接続する
（既知の商品の画像 4+4 枚。接続できなければ skip）。

実行: python -m unittest apps.tests.test_ys_images -v
"""
import json
import unittest
from io import BytesIO
from unittest import mock

import requests
from PIL import Image

from apps.publish import publish_ebay as pe
from apps.publish import ys_images as yi

N = "https://item-shopping.c.yimg.jp/i/n/"
L = "https://item-shopping.c.yimg.jp/i/l/"
PLACEHOLDER = b"GIF89a placeholder bytes"


def jpeg(w, h):
    buf = BytesIO()
    Image.new("RGB", (w, h), (200, 100, 50)).save(buf, "JPEG", quality=90)
    return buf.getvalue()


class Resp:
    def __init__(self, status, content=b""):
        self.status_code, self.content = status, content


def fake_get(table, calls=None):
    """URL → (status, bytes) / 例外。表に無い URL は代替画像（Yahoo の実際の挙動と同じく HTTP 200）。"""
    def _get(url, headers=None, timeout=None):
        if calls is not None:
            calls.append(url)
        v = table.get(url, (200, PLACEHOLDER))
        if isinstance(v, Exception):
            raise v
        return Resp(*v)
    return _get


class Base(unittest.TestCase):
    def setUp(self):
        # 代替画像の確認（プロセスで1回の取得）はテストごとにやり直し、偽の代替画像を既知の値に入れる
        import hashlib
        self._p = mock.patch.multiple(yi, _placeholder_probed=False,
                                      _PLACEHOLDER_SHA256=set(yi._PLACEHOLDER_SHA256))
        self._p.start()
        yi._PLACEHOLDER_SHA256.add(hashlib.sha256(PLACEHOLDER).hexdigest())

    def tearDown(self):
        self._p.stop()


class LargeUrl(unittest.TestCase):
    def test_mapping(self):
        self.assertEqual(yi.large_url(N + "s_a_1_d_2026"), L + "s_a_1_d_2026")
        self.assertEqual(yi.large_url("https://item-shopping.c.yimg.jp/i/j/s_a"), L + "s_a")
        self.assertIsNone(yi.large_url(L + "s_a"))                                  # 既に /i/l/
        self.assertIsNone(yi.large_url("https://example.com/i/n/s_a"))              # 別のホスト
        self.assertIsNone(yi.large_url(N + "s_a?x=1"))                              # 想定外の形は変えない


class Select(Base):
    def test_normal_uses_large_in_order(self):
        t = {L + "a": (200, jpeg(600, 600)), L + "b": (200, jpeg(600, 450)), L + "c": (200, jpeg(600, 600))}
        self.assertEqual(yi.select_ys_images([N + "a", N + "b", N + "c"], 20, fake_get(t)),
                         [L + "a", L + "b", L + "c"])

    def test_fallback_to_original_when_large_unusable(self):
        t = {L + "a": (404, b""), N + "a": (200, jpeg(500, 300)),     # 大: 404 → 元: 長辺500で可
             N + "b": (200, jpeg(800, 800)),                         # 大: 代替画像 → 元で可
             L + "c": (200, jpeg(410, 410)), N + "c": (200, jpeg(700, 700))}  # 大が小さい → 元で可
        self.assertEqual(yi.select_ys_images([N + "a", N + "b", N + "c"], 20, fake_get(t)),
                         [N + "a", N + "b", N + "c"])

    def test_rejects_small_broken_failed_and_placeholder(self):
        good = jpeg(600, 600)
        t = {L + "small": (200, jpeg(410, 410)), N + "small": (200, jpeg(410, 410)),
             L + "broken": (200, good[: len(good) // 2]), N + "broken": (200, b"not an image"),
             L + "err": requests.ConnectionError("reset"), N + "err": requests.Timeout("t"),
             L + "http": (500, b""), N + "http": (403, b""),
             # placeholder: 両方とも表に無い → 代替画像
             L + "ok": (200, good)}
        srcs = [N + x for x in ("small", "broken", "err", "http", "placeholder", "ok")]
        self.assertEqual(yi.select_ys_images(srcs, 20, fake_get(t)), [L + "ok"])

    def test_all_rejected_returns_empty(self):
        t = {L + "a": (200, jpeg(300, 300)), N + "a": (200, jpeg(410, 410))}
        self.assertEqual(yi.select_ys_images([N + "a"], 20, fake_get(t)), [])

    def test_limit_and_no_extra_fetch(self):
        calls = []
        t = {L + str(i): (200, jpeg(600, 600)) for i in range(5)}
        out = yi.select_ys_images([N + str(i) for i in range(5)], 2, fake_get(t, calls))
        self.assertEqual(out, [L + "0", L + "1"])
        self.assertNotIn(L + "2", calls)

    def test_non_yahoo_url_measured_as_is(self):
        u = "https://example.com/x.jpg"
        self.assertEqual(yi.select_ys_images([u], 20, fake_get({u: (200, jpeg(500, 100))})), [u])

    def test_deadline_stops_remaining(self):
        t = {L + str(i): (200, jpeg(600, 600)) for i in range(3)}
        ticks = iter([0, 0, 61, 61, 61])
        out = yi.select_ys_images([N + str(i) for i in range(3)], 20, fake_get(t), clock=lambda: next(ticks))
        self.assertEqual(out, [L + "0"])

    def test_placeholder_probe_adds_runtime_hash(self):
        other = b"another placeholder"
        t = {yi._PLACEHOLDER_PROBE_URL: (200, other), L + "a": (200, other), N + "a": (200, jpeg(600, 600))}
        self.assertEqual(yi.select_ys_images([N + "a"], 20, fake_get(t)), [N + "a"])


def ys_page(images):
    pp = {"props": {"pageProps": {
        "item": {"isOnSale": True, "stock": {"isAvailable": True, "quantity": 1}, "applicablePrice": 42262,
                 "name": "財布", "images": {"displayItemImageList": images}, "individualItemList": []},
        "seller": {"isOpen": True, "id": "shop"}}}}
    r = mock.Mock(status_code=200)
    r.text = '<script id="__NEXT_DATA__" type="application/json">' + json.dumps(pp) + "</script>"
    return r


class ParseDetailYs(Base):
    def run_parse(self, images, table, calls=None):
        with mock.patch.object(pe, "_ys_get", return_value=ys_page(images)), \
             mock.patch.object(yi.requests, "get", side_effect=fake_get(table, calls)):
            return pe.parse_detail_ys("shop_abc", "preset", pe.YS_VENDOR_NAME)

    def test_uses_measured_large_urls_and_keeps_metadata_filter(self):
        calls = []
        imgs = [{"src": N + "a", "width": "600", "height": "600"},
                {"src": N + "tiny", "width": "300", "height": "300"},   # 従来の除外条件（取得しない）
                {"src": N + "b", "width": "600", "height": "600"}]
        t = {L + "a": (200, jpeg(600, 600)), L + "b": (200, jpeg(600, 600))}
        rec = self.run_parse(imgs, t, calls)
        self.assertEqual(rec["images"], [L + "a", L + "b"])
        self.assertFalse(any("tiny" in c for c in calls))

    def test_no_usable_image_skips_listing(self):
        imgs = [{"src": N + "a", "width": "600", "height": "600"}]      # ページは600、実際は410（実例と同じ）
        t = {L + "a": (200, jpeg(410, 410)), N + "a": (200, jpeg(410, 410))}
        with self.assertRaisesRegex(Exception, r"no valid images \(all <500px or error\)"):
            self.run_parse(imgs, t)


class KnownRealImages(unittest.TestCase):
    """2026-12-15 実測の商品（locondo-shopping_co1659dm011564）。/i/n/ は 410px、/i/l/ は 600px。"""
    NAMES = ["locondo-shopping_co1659dm011564", "locondo-shopping_co1659dm011564_1_d_20260721010929",
             "locondo-shopping_co1659dm011564_2_d_20260721010919", "locondo-shopping_co1659dm011564_3_d_20260721010928"]

    def setUp(self):
        try:
            requests.head("https://item-shopping.c.yimg.jp/", timeout=5)
        except requests.RequestException:
            self.skipTest("Yahoo の画像サーバーに接続できない")

    def test_real(self):
        self.assertFalse(yi.measure(N + self.NAMES[0])[0])                         # 410x410 は不合格
        self.assertEqual(yi.select_ys_images([N + n for n in self.NAMES], 20), [L + n for n in self.NAMES])
        self.assertFalse(yi.measure(L + "zz_nostock_missing_image_test")[0])       # 代替画像は不合格


if __name__ == "__main__":
    unittest.main()
