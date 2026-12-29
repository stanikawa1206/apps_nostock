import unittest
from unittest.mock import patch
from apps.common.small_shoulder import check, dimensions
from apps.common.utils import compute_start_price_usd, compute_cost_range_jpy_from_usd_range
from apps.adapters.ebay_api import register_inventory_item


class SmallShoulder(unittest.TestCase):
    title = "コーチ ショルダーバッグ"
    desc = "横30cm 高さ25cm マチ12cm 素材：牛革 カラー：ブラック"

    def test_bag(self):
        attrs, error = check(self.title, self.desc)
        self.assertEqual(error, "")
        self.assertEqual(attrs["C:Exterior Color"], "Black")
        self.assertEqual(attrs["C:Exterior Material"], "Leather")
        self.assertEqual(dimensions("Ｗ約２２ｃｍ×Ｈ１７ｃｍ×Ｄ８ｃｍ"), (22,17,8))
        self.assertEqual(dimensions("（縦）： 22× （横）： 26× （マチ、幅）： 8（ｃｍ）"), (26,22,8))

    def test_reject(self):
        for extra in [" メンズ"," スーツケース"," 大容量"," ストラップのみ"," 新品"]:
            self.assertIsNone(check(self.title+extra, self.desc)[0])
        for old,new in [("30","31"),("30","25～35"),("25","26"),("12","13"),("マチ",""),("牛革",""),("ブラック","")]:
            self.assertIsNone(check(self.title,self.desc.replace(old,new))[0])

    @patch("apps.adapters.ebay_api.requests.put")
    def test_mens(self, put):
        put.return_value.status_code = 204
        attrs, _ = check("コーチ メンズ ショルダーバッグ", self.desc, men=True)
        register_inventory_item(dict(attrs, CustomLabel="test", category_id="52357",
                                     department="Men", **{"C:Brand": "Coach"}), "dummy")
        self.assertEqual(put.call_args.kwargs["json"]["product"]["aspects"],
                         {"Brand":["Coach"],"Material":["Leather"],"Style":["Shoulder Bag"],
                          "Color":["Black"],"Department":["Men"]})
        for word in ("レディース", "女性用", "ショルダーベルト", "未使用", "新品", "紐のみ", "大型"):
            self.assertIsNone(check(self.title+word, self.desc, men=True)[0])
        for desc in ("", self.desc.replace("30","31"), self.desc.replace("25","26"), self.desc.replace("12","13")):
            self.assertIsNone(check(self.title, desc, men=True)[0])
        self.assertEqual(compute_cost_range_jpy_from_usd_range("DDP_BAG",100,400),(4990,31960))

    def test_shipping(self):
        self.assertEqual(compute_cost_range_jpy_from_usd_range("DDP_BAG",300,600),(22970,49940))
        self.assertEqual(compute_start_price_usd(49940,"DDP_BAG"),"599.99")
        self.assertEqual(compute_start_price_usd(50640,"DDP"),"599.99")

    @patch("apps.adapters.ebay_api.requests.put")
    def test_aspects(self, put):
        put.return_value.status_code = 204
        attrs,_ = check(self.title,self.desc)
        row = dict(attrs, CustomLabel="dummy", category_id="169291",department="Women")
        row["C:Brand"]="Coach"
        register_inventory_item(row,"dummy")
        aspects = put.call_args.kwargs["json"]["product"]["aspects"]
        self.assertEqual(set(aspects), {"Department","Brand","Style","Exterior Color","Exterior Material"})
        del row["C:Exterior Color"]
        with self.assertRaises(ValueError):
            register_inventory_item(row,"dummy")
        put.assert_called_once()
