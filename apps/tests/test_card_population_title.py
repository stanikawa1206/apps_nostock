import unittest

from apps.publish.publish_ebay import _card_title_source, _remove_card_population, finalize_title_en


class CardPopulationTest(unittest.TestCase):
    def test_cached_title(self):
        jp = "世界11枚 PSA10 ヴァンパイア・ロード"
        self.assertEqual(finalize_title_en("11 Cards PSA10 Vampire Lord", jp, "183454"),
                         "PSA10 Vampire Lord")

    def test_translation_and_retry(self):
        self.assertEqual(_card_title_source("全世界で１１枚 PSA10 11/100", 183454), "PSA10 11/100")
        for phrase in ["Only 11 Cards in the World", "POP 11", "11 cards worldwide"]:
            self.assertEqual(_remove_card_population(phrase + " PSA10 11/100", "世界１１枚", 183454),
                             "PSA10 11/100")

    def test_keep_actual_quantity_number_and_other_categories(self):
        for text in ["2 Cards", "111 Cards", "#11 Cards", "1/11 Cards", "PSA10 2 Card Lot"]:
            self.assertEqual(_remove_card_population(text, "世界11枚", 183454), text)
        self.assertEqual(_remove_card_population("11 Cards", "11枚セット", 183454), "11 Cards")
        self.assertEqual(_remove_card_population("11 Cards", "世界11枚", 183455), "11 Cards")
        self.assertEqual(_card_title_source("世界11枚", 183455), "世界11枚")
