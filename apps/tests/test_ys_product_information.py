import unittest
from apps.publish import publish_ebay as pe


class YsDescriptionTest(unittest.TestCase):
    def test_order(self):
        it = dict(information="元の説明", caption="素材 牛革", freeSpace1="型番 X", freeSpace2="サイズ 10cm")
        for field in list(it):
            self.assertEqual(pe.ys_product_information(it), it.pop(field))
        self.assertEqual(pe.ys_product_information(it), "")

    def test_store_content(self):
        self.assertEqual(pe.ys_product_information(dict(freeSpace1="<script>素材</script>店舗案内")), "")
        self.assertEqual(pe.ys_product_information(dict(freeSpace1="■状態<br>美品<br>■送料・発送・同梱について<br>配送")),
                         "■状態\n美品")
        self.assertEqual(pe.ys_product_information(dict(caption="送料込み", freeSpace2="<b>素材</b> 牛革")), "素材 牛革")
