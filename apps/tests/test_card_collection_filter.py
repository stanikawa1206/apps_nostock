import unittest

from apps.common import card_games
from apps.inventory.scrape_worker import new_card_skips


class Filter(unittest.TestCase):
    def test_box_and_pack(self):
        for t in ("シュリンク付き ポケモンカード", "３ＢＯＸ", "未開封ボックス",
                  "1カートン", "構築済みデッキ", "20パック", "バラパック", "オリパ", "空箱"):
            self.assertEqual(card_games.collection_kind(t), "box_pack", t)

    def test_bulk(self):
        for t in ("引退品", "まとめ売り", "大量セット"):
            self.assertEqual(card_games.collection_kind(t), "bulk")

    def test_keep_singles_and_pairs(self):
        for t in ("PSA10 ピカチュウ 25TH ANNIVERSARY GOLDEN BOX", "PSA10 2枚 連番 まとめ売り",
                  "BOX封入 プロモ", "BOX 004/019", "拡張パック", "デッキ 045/071",
                  "BOX収録 SR", "構築済みデッキ カードのみ", "PSA9 連番", None):
            self.assertEqual(card_games.collection_kind(t), "check", t)

    def test_new_only(self):
        items = [dict(vendor_item_id=k, title_jp="2BOX") for k in "abc"]
        items.append(dict(vendor_item_id="d", title_jp="PSA10 2枚"))
        for vendor, cat in (("ラクマ", "823"), ("ＰａｙＰａｙフリマ", 2420), ("Yahoo!ショッピング", 2420)):
            payload = dict(vendor_name=vendor, category_id=cat, preset="test")
            self.assertEqual(new_card_skips(payload, iter(items), {"a": (None, None)}, {"b": None}),
                             {"c": "box_pack"})
            self.assertFalse(new_card_skips(dict(payload, category_id=9), items, {}))
            self.assertFalse(new_card_skips(dict(payload, vendor_name="メルカリ"), items, {}))
