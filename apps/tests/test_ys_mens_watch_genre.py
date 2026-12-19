# -*- coding: utf-8 -*-
"""
2026-12-18: YS のメンズ腕時計（1647）がメンズのプリセットで NG(カテゴリー不一致) になる欠陥の回帰テスト。
メンズ腕時計のジャンルの経路は 13457 > 2496 > 5192 > 1647 で、メンズファッション（2495）を含まない
（logs/publish_ebay_local_20261217.log の実測）。ys_listing_ng_reason だけを呼ぶ（通信・DB・eBay なし）。

実行: python -m unittest apps.tests.test_ys_mens_watch_genre -v
"""
import unittest

from apps.publish import publish_ebay as pe

MENS_WATCH = [13457, 2496, 5192, 1647]        # 12/17 のログの値そのまま
LADIES_WATCH = [13457, 2496, 5192, 68080]
MENS_CLOTHES = [13457, 2495, 1695, 22701]
LADIES_CLOTHES = [13457, 2494, 2523]
ACCESSORY = [13457, 2496]                     # 腕時計・アクセサリーの上位だけ（1647 でも 2495 でもない）


def rec(genres):
    # 状態・在庫・送料・納期はすべて通る値にして、ジャンルの判定だけを見る
    return {"item_condition_id": 3, "ys_used_condition": "Excellent", "ys_back_order": False,
            "ys_shipping_type": "InStock", "ys_postage_free": True, "ys_postage": "東京都 0円",
            "ys_lead_days": 3, "shipping_days": "最短3日", "ys_genre_ids": genres}


class YsMensWatchGenreTest(unittest.TestCase):

    def test_mens_watch_passes_for_men(self):
        for category in ("31387", 31387):
            self.assertIsNone(pe.ys_listing_ng_reason(rec(MENS_WATCH), "Men", category))

    def test_watch_is_rejected_for_mens_wallet(self):
        self.assertEqual(pe.ys_listing_ng_reason(rec(MENS_WATCH), "Men", "2996")[0], "NG(カテゴリー不一致)")

    def test_mens_clothes_still_pass(self):
        self.assertIsNone(pe.ys_listing_ng_reason(rec(MENS_CLOTHES), "Men"))

    def test_non_mens_genres_still_ng_for_men(self):
        for name, genres in (("レディース腕時計", LADIES_WATCH), ("レディース服", LADIES_CLOTHES),
                             ("上位ジャンルだけ", ACCESSORY), ("ジャンルなし", []), ("None", None)):
            with self.subTest(name):
                head, detail = pe.ys_listing_ng_reason(rec(genres), "Men", "31387")
                self.assertEqual(head, "NG(カテゴリー不一致)")
                self.assertIn(str(genres), detail)

    def test_other_departments_unchanged(self):
        # Women・空・None は従来どおりジャンルを見ない（レディースへの振り替えはしない）
        for dept in ("Women", "Unisex Adult", "", None):
            for genres in (MENS_WATCH, LADIES_WATCH, MENS_CLOTHES, []):
                with self.subTest(dept=dept, genres=genres):
                    self.assertIsNone(pe.ys_listing_ng_reason(rec(genres), dept))

    def test_earlier_checks_take_priority(self):
        # 送料・納期などの既存の NG はジャンル判定より先（従来の順番のまま）
        r = rec(MENS_WATCH)
        r["ys_postage_free"] = False
        self.assertEqual(pe.ys_listing_ng_reason(r, "Men")[0], "配送条件NG")
        r = rec(LADIES_WATCH)
        r["ys_lead_days"] = None
        self.assertEqual(pe.ys_listing_ng_reason(r, "Men")[0], "保留(納期不明)")

    def test_constants(self):
        self.assertEqual(pe.YS_MENS_GENRE_ID, 2495)
        self.assertEqual(pe.YS_MENS_WATCH_GENRE_ID, 1647)


if __name__ == "__main__":
    unittest.main()
