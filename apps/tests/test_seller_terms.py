# -*- coding: utf-8 -*-
"""
仕入先の取引条件・免責事項を eBay の説明文に載せない（2026-12-04。SR_Responsibilty_disclaimers 12件・insurance 1件）。
  - 翻訳前: strip_seller_terms_and_contact（AI。外部連絡＋取引条件）
  - 説明文生成の指示: 仕入先の取引条件・免責は書かない
  - 翻訳後の安全網: strip_seller_terms_en（文単位）
"""
import inspect
import unittest

from apps.common import utils
from apps.common.utils import strip_seller_terms_en


class StripSellerTermsEnTest(unittest.TestCase):
    def test_rejected_examples_are_removed(self):
        # 拒否された説明文に実際にあった文
        for s in [
            "The seller is not responsible for delivery issues.",
            "Tracking and inquiries after shipping are the buyer's responsibility.",
            "Tracking or insurance is available for an additional fee.",
            "We also cannot take responsibility for any shipping issues or accidents.",
            "Returns are not accepted after delivery.",
            "As this is a used item, we cannot accept returns or refunds for any issues.",
            "Cancellations after purchase are not accepted.",
            "If you are sensitive to details, please refrain from bidding.",
            "Payment must be completed within 24 hours after the auction ends.",
            "Please contact me before leaving feedback if there are any issues.",
            "Free shipping available nationwide.",
            "Shipped via Yamato Transport (Cat Pos).",
        ]:
            self.assertEqual(strip_seller_terms_en(s), "", s)

    def test_product_facts_are_kept(self):
        for s in [
            "There are minor scratches on the crystal.",
            "Functionality confirmed. Battery replaced: October 2023.",
            "The packaging may have minor scratches or dents.",
            "The case shown is for shipping purposes and may have wear.",
            "The item will be shipped without a box or dust bag.",
            "Accessories such as boxes are generally not included due to shipping costs.",
            "While we check the item before listing, there may be overlooked defects.",
            "Authenticity cannot be confirmed because it was not purchased from an official store.",
            "**Product Name:** Return to Tiffany Necklace",
            "Water Resistance: 20 BAR waterproof rating.",
            "Not tested. Sold as junk for parts.",
        ]:
            self.assertEqual(strip_seller_terms_en(s), s, s)

    def test_mixed_line_and_headings(self):
        text = ("**Condition:**\n- Minor scratches. Returns are not accepted.\n\n"
                "**Shipping:**\n- Free shipping.\n- Shipped via Nekopos.\n\n**Included:** Wallet only.")
        out = strip_seller_terms_en(text)
        self.assertIn("**Condition:**", out)
        self.assertIn("- Minor scratches.", out)
        self.assertNotIn("Returns", out)
        self.assertNotIn("**Shipping:**", out)   # 中身を全部取り除いた見出し
        self.assertIn("**Included:** Wallet only.", out)

    def test_title_line_is_untouched(self):
        t = "**Title:** Citizen Watch Set Anonymous Shipping"
        self.assertEqual(strip_seller_terms_en(t), t)


class PipelineSourceTest(unittest.TestCase):
    def test_description_pipeline(self):
        src = inspect.getsource(utils.generate_ebay_description)
        self.assertIn("strip_seller_terms_and_contact(description_jp)", src)
        self.assertIn("strip_seller_terms_en(desc)", src)
        self.assertIn("Never include the original Japanese seller's own transaction terms", src)
        self.assertNotIn("strip_no_return_policy", src)        # 日本語に英語の文言をかけていた無効な処理は削除
        self.assertNotIn("strip_authenticity_doubt", src)
        self.assertFalse(hasattr(utils, "strip_no_return_policy"))

    def test_japanese_cleaner_covers_terms_and_keeps_facts(self):
        src = inspect.getsource(utils.strip_seller_terms_and_contact)
        for word in ("insurance", "returns", "cancellations", "神経質な方はご遠慮ください", "ratings", "price negotiation"):
            self.assertIn(word, src)
        for word in ("condition", "defects", "accessories", "authenticity facts or uncertainty"):
            self.assertIn(word, src)


if __name__ == "__main__":
    unittest.main()
