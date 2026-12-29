import unittest
from unittest.mock import patch
from apps.common.small_shoulder import check, dimensions, shipping_band, stored_shipping
from apps.common.utils import compute_start_price_usd, compute_cost_range_jpy_from_usd_range
from apps.adapters.ebay_api import register_inventory_item


class SmallShoulder(unittest.TestCase):
    title = "コーチ ショルダーバッグ"
    desc = "横30cm 高さ25cm マチ12cm 素材：牛革 カラー：ブラック"

    def test_compact_xyz(self):
        for text in ("W約20.5cmxH約13.5cmxD約3.5cm", "Ｗ２０．５ｃｍＸＨ１３．５ｃｍＸＤ３．５ｃｍ",
                     "W205mmxH135mmxD35mm","W20.5xH13.5xD3.5cm"):
            self.assertEqual(dimensions(text), (20.5, 13.5, 3.5))
        for text in ("W40cmxH20cmxD10cm", "W20cmxH20cmxD18cm", "W20cmxH20cm", "W20xH20xD10"):
            for men in (True,False):
                self.assertIsNotNone(check(self.title,text+" 素材：牛革 カラー：ブラック",men=men)[0])

    def test_labeled_triplet(self):
        label = "[サイズ (高さx幅x奥行)]: "
        self.assertEqual(dimensions(label+"13cm x 27cm x 4cm / 5.11'' x 10.62'' x 1.57''"), (27,13,4))
        self.assertEqual(dimensions("上部の幅:33cm "+label+"130mm × 270mm × 40mm"), (33,13,4))
        self.assertIsNone(dimensions("サイズ: 13cm x 27cm x 4cm"))
        self.assertIsNone(dimensions(label+"13cm x 27cm x 4cm～18cm"))
        self.assertIsNone(dimensions(label+"13cm x 27cm x 4"))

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
        for old,new in [("30","51"),("30","25～55"),("25","60"),("12","30"),("牛革",""),("ブラック","")]:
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
        for desc in ("", self.desc.replace("30","51"), self.desc.replace("25","60"), self.desc.replace("12","30")):
            self.assertIsNone(check(self.title, desc, men=True)[0])
        self.assertEqual(compute_cost_range_jpy_from_usd_range("DDP_BAG",100,400),(4990,31960))

    def test_shipping_bands(self):
        for text, expected in [
            (self.desc, ("小型", 4000)),
            ("W40cmxH30cmxD10cm", ("中型", 5000)),
            ("W40cmxH30cmxD10.1cm", ("大型", 7000)),
            ("W50cmxH25cmxD16cm", ("大型", 7000)),
            ("W50cmxH25cmxD16.1cm", ("大型対象外", None)),
            ("60×30×12cm", ("大型対象外", None)),
            ("W60×H30×D12", ("大型対象外", None)),
            ("400mm×300mm×150mm", ("大型", 7000)),
            ("40×30×15cm 60×30×15cm", ("大型対象外", None)),
            ("横51cm", ("大型対象外", None)),
            ("W25～55cm H15cm D10cm", ("大型対象外", None)),
            ("W25～35cm H15cm D10cm", ("中型", 5000)),
            ("W20cm H15cm D5cm 管理番号D268300965", ("小型",4000)),
            ("横26cm 高さ16cm", ("寸法不明",5000)),
            ("ショルダー長さ120cm", ("寸法不明",5000)),
        ]:
            with self.subTest(text=text):
                self.assertEqual(shipping_band(self.title,text),expected)

    def test_unknown_requires_attributes(self):
        for men in (True, False):
            self.assertIsNotNone(check(self.title,"カラー：黒 素材：レザー",men=men)[0])
            self.assertIsNone(check(self.title,"黒",men=men)[0])

    def test_reprice(self):
        from unittest.mock import MagicMock
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        for desc, fee in [(self.desc,4000),("",5000),("W40cm H30cm D15cm",7000)]:
            cur.fetchone.return_value = (self.title,desc)
            self.assertEqual(stored_shipping(conn,"ラクマ","abc"),fee)
            self.assertEqual(compute_start_price_usd(30000,"DDP_BAG",bag_shipping_jpy=fee),
                             compute_start_price_usd(30000+fee-4000,"DDP_BAG"))
        self.assertIsNone(compute_start_price_usd(49940,"DDP_BAG",300,600,bag_shipping_jpy=7000))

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
