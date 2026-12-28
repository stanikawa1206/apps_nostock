import unittest
from unittest.mock import MagicMock, patch

from apps.publish import publish_ebay as pe, source_checks as sc
from apps.adapters.ebay_api import register_inventory_item


class Pairs(unittest.TestCase):
    def setUp(self):
        self.rec = dict(title_jp="PSA10 連番 ピカチュウ リザードン",
                        description="ポケモンカードのPSA10鑑定済みカード2枚セットです。",
                        yahoo_category_id=2420)

    def test_pair(self):
        for v in (sc.Y, sc.R):
            self.assertTrue(sc.psa_pair(v, "トレカ", self.rec))
        self.assertTrue(sc.psa_pair(sc.YS, "トレカ", dict(self.rec, ys_genre_ids=[2420],
                                                         ys_registered_brand_id="67473")))
        self.assertTrue(sc.psa_pair(sc.Y, "遊戯王カード", dict(self.rec, title_jp="遊戯王 PSA10 2枚セット",
                                                     description="遊戯王 2枚ともPSA10")))

    def test_conflict(self):
        for word in ["PSA9", "PSA10・8", "PSA10/9/10", "3連番", "4枚", "BOX", "未鑑定",
                     "偽造", "遊戯王", "バラ売り", "ケースのみ", "レプリカ", "PSA10狙い"]:
            with self.subTest(word=word):
                self.assertFalse(sc.psa_pair(sc.Y, "トレカ", dict(self.rec, title_jp=self.rec["title_jp"] + " " + word)))
        for key, value in [("枚数", "1枚"), ("グレーディング", "PSA9"), ("種別", "シングルカード")]:
            spec = [{"name": key, "specRefs": [{"name": value}]}]
            self.assertFalse(sc.psa_pair(sc.Y, "トレカ", dict(self.rec, yahoo_specs=spec)))
        for desc in ("ポケモン PSA10 連番", "ポケモンカード2枚セット", "ポケモン PSA10とPSA9 2枚セット"):
            self.assertFalse(sc.psa_pair(sc.Y, "トレカ", dict(self.rec, description=desc)))
        self.assertFalse(sc.psa_pair(sc.Y, "トレカ", dict(self.rec, yahoo_category_id=1)))
        self.assertFalse(sc.psa_pair("メルカリ", "トレカ", self.rec))

    def test_payload(self):
        for group, game in (("トレカ", "Pokémon TCG"), ("遊戯王カード", "Yu-Gi-Oh! TCG")):
            row = {"CustomLabel": "T", "*Title": "PSA10 2 Cards " + "Pikachu " * 12,
                   "category_id": "183455", "*Description": "test", "PicURL": "https://example.org/1.jpg"}
            pe._pair_payload(row, group)
            with patch("apps.adapters.ebay_api.requests.put") as put:
                put.return_value.status_code = 200
                register_inventory_item(row, token="dummy")
                data = put.call_args.kwargs["json"]
            self.assertEqual(data["condition"], "USED_EXCELLENT")
            self.assertNotIn("conditionDescriptors", data)
            self.assertEqual(data["product"]["aspects"]["Game"], [game])
            self.assertEqual(data["product"]["aspects"]["Number of Cards"], ["2"])
            self.assertEqual(data["availability"]["shipToLocationAvailability"]["quantity"], 1)
            self.assertLessEqual(len(data["product"]["title"]), 80)
            self.assertTrue(data["product"]["title"].startswith("PSA 10 2-Card Lot"))


class Paused(unittest.TestCase):
    def test_fallback(self):
        cur = MagicMock()
        cur.fetchone.return_value = ("changed", None)
        self.assertEqual(pe._paused_candidate_sql(cur), pe.TAKE_ONE_NO_YS_SQL)

    def test_empty_recheck(self):
        cur = MagicMock()
        cur.description = [("cand_count",), ("ys_paused_count",)]
        cur.fetchone.side_effect = [(0, 0), (0, 12), (1, 0), (0, 0)]
        with patch.object(pe, "_paused_candidate_sql", return_value="fast"):
            self.assertEqual(pe._take_with_pause(cur, True, ())[0], (0, 12))
            cur.execute.assert_called_with(pe.TAKE_ONE_NO_YS_SQL, ())
            self.assertEqual(pe._take_with_pause(cur, True, ())[0], (1, 0))
            cur.execute.assert_called_with("fast", ())
            pe._take_with_pause(cur, False, ())
            cur.execute.assert_called_with(pe.TAKE_ONE_SQL, ())
            self.assertEqual(cur.execute.call_count, 4)
