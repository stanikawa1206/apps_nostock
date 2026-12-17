"""
説明文の eBay 外への誘導の除去（apps/common/external_contact.py・publish_ebay の 4.95 / 6.7。2026-12-17）。
"""
import inspect
import unittest

from apps.common import external_contact as ec


class JapaneseRemoveTest(unittest.TestCase):
    def assertRemoved(self, sentence):
        self.assertTrue(ec.is_external_sentence(sentence), sentence)

    def test_removed_sentences(self):
        for s in [
            "インスタもやってます！",
            "Instagramでも新作を紹介しています。",
            "Instagram：@abc_shop",
            "@abc_shop",
            "こちらはインスタライブでご紹介した商品です。",
            "インスタLIVEで紹介しました",
            "ライブ配信で人気だった商品です。",
            "詳細はお電話でお問い合わせください。",
            "公式LINEでもご注文承ります。",
            "LINE ID: shop123 までご連絡ください",
            "ラインでのお問い合わせも可能です。",
            "instagram.com/abc_shop",
            "当店ホームページでも販売しております。",
            "実店舗でも販売中のため売り切れの場合があります。",
            "ご来店お待ちしております。",
            "直接取引も可能です。",
            "TikTokのアカウントもフォローしてください。",
            "SNSでも発信しています。",
            "お問い合わせは shop@example.com まで。",
        ]:
            self.assertRemoved(s)

    def test_false_positives_kept(self):
        for s in [
            "Instagram転送機能付き。",
            "LINE・Instagram・Twitterの通知に対応しています。",
            "インスタ映えするデザインです。",
            "SNS映えするカラー。",
            "@cosmeベストコスメ受賞。",
            "＠cosmeで話題のアイテム。",
            "ラインストーン付きのブローチ。",
            "ネックラインがきれいに見えます。",
            "ボディラインに沿うシルエット。",
            "サイドにライン入りのデザイン。",
            "instax mini 用のケースです。",
            "SNSで話題のバッグです。",
            "ご質問はお気軽にどうぞ。",
            "コメントでお問い合わせください。",
            "ライブ会場で購入したTシャツです。",
            "Instagramの通知を転送できます。",
            "電話機の子機です。",
            "メール便対応の薄型ケース。",
        ]:
            self.assertFalse(ec.is_external_sentence(s), s)

    def test_lines_and_other_sentences_preserved(self):
        src = "ブランド：A\n色：黒\nインスタもやってます！フォローしてね\nサイズ：M\n\n状態：目立った傷なし"
        r = ec.review_text(src)
        self.assertEqual(r.hold_reason, "")
        self.assertEqual(r.text, "ブランド：A\n色：黒\nサイズ：M\n\n状態：目立った傷なし")
        self.assertEqual(r.removed, ["インスタもやってます！", "フォローしてね"])   # 直後の呼びかけも一緒に除く

    def test_same_line_keeps_product_sentence(self):
        r = ec.review_text("サイズ：M。インスタもフォローしてね。\n素材：綿")
        self.assertEqual(r.text, "サイズ：M。\n素材：綿")

    def test_fullwidth_space_separated(self):
        r = ec.review_text("新品未使用　インスタライブでご紹介した商品です　箱付き")
        self.assertEqual(r.hold_reason, "")
        self.assertEqual(r.text, "新品未使用　箱付き")

    def test_blank_lines_not_doubled(self):
        r = ec.review_text("A\n\nインスタもフォローしてね！\n\nB")
        self.assertEqual(r.text, "A\n\nB")

    def test_last_line_removed(self):
        r = ec.review_text("A\nB\nInstagram：@abc_shop")
        self.assertEqual(r.text, "A\nB")

    def test_hold_when_condition_in_removed_sentence(self):
        r = ec.review_text("ブランド：A\n傷の状態はインスタライブでご確認ください。")
        self.assertTrue(r.hold_reason.startswith("外部誘導の文に商品の状態等の記載"))
        self.assertEqual(r.text, "ブランド：A\n傷の状態はインスタライブでご確認ください。")   # 元のまま

    def test_hold_when_empty(self):
        r = ec.review_text("インスタもフォローお願いします！")
        self.assertTrue(r.hold_reason.startswith("外部誘導の文を除くと説明文が空"))

    def test_unchanged_text_identity(self):
        src = "ラインストーンのネックレス。\n\n長さ：40cm\nInstagram転送機能"
        r = ec.review_text(src)
        self.assertEqual((r.text, r.removed, r.hold_reason), (src, [], ""))
        self.assertEqual(ec.review_text("").text, "")


class EnglishRemoveTest(unittest.TestCase):
    NOTICE = "<hr><br><b>⚠️ International Buyers:</b><br>Please refer to the import fees information.<br>"

    def test_removed(self):
        for s in [
            "Follow us on Instagram @abc_shop.",
            "This item was featured in our Instagram live.",
            "It was introduced during a live stream.",
            "Please DM us on Instagram.",
            "Contact us by phone for details.",
            "Visit our website for more items.",
            "It is also sold in our physical store.",
            "Check out our TikTok account.",
        ]:
            self.assertTrue(ec.is_external_sentence(s, english=True), s)

    def test_kept(self):
        for s in [
            "Please contact us via eBay messages for details.",
            "Supports Instagram notification forwarding.",
            "Instagram-worthy design.",
            "Rhinestone neckline.",
            "Ranked in @cosme Best Cosmetics.",
            "Ships from Japan with tracking.",
            "Compatible with LINE and Instagram notifications.",
            "Instax mini film case.",
        ]:
            self.assertFalse(ec.is_external_sentence(s, english=True), s)

    def test_html_br_preserved(self):
        src = "**Brand:** A<br>Great bag. Follow us on Instagram @abc_shop.<br>- **Size:** 20cm<br><br>" + self.NOTICE
        r = ec.review_text(src, english=True)
        self.assertEqual(r.hold_reason, "")
        self.assertEqual(r.text, "**Brand:** A<br>Great bag.<br>- **Size:** 20cm<br><br>" + self.NOTICE)

    def test_html_line_removed(self):
        src = "Bag.<br>Follow us on Instagram!<br>Size: 20cm<br><br>" + self.NOTICE
        r = ec.review_text(src, english=True)
        self.assertEqual(r.text, "Bag.<br>Size: 20cm<br><br>" + self.NOTICE)

    def test_hold_condition(self):
        r = ec.review_text("Bag.<br>The scratches were shown in our Instagram live.<br>" + self.NOTICE, english=True)
        self.assertTrue(r.hold_reason)

    def test_hold_empty_body(self):
        r = ec.review_text("Follow us on Instagram!<br><br>" + self.NOTICE, english=True)
        self.assertTrue(r.hold_reason.startswith("外部誘導の文を除くと説明文が空"))

    def test_notice_untouched(self):
        src = "Bag.<br><br>" + self.NOTICE
        self.assertEqual(ec.review_text(src, english=True).text, src)


class PublishIntegrationSourceTest(unittest.TestCase):
    def test_order_in_heavy_check(self):
        from apps.publish import publish_ebay as pe
        src = inspect.getsource(pe.heavy_check_detail)
        i_jp = src.index("ext_jp = external_contact.review_text(desc_jp)")
        i_gen = src.index("generate_ebay_description(")
        i_en = src.index("ext_en = external_contact.review_text(desc_en, english=True)")
        i_fallback = src.index("if not desc_en:")
        self.assertLess(i_jp, src.index("title_en_raw = translate_to_english("))
        self.assertLess(i_jp, i_gen)
        self.assertLess(i_gen, i_en)
        self.assertLess(i_en, i_fallback)
        self.assertIn("desc_jp = desc_jp_for_en", src)
        hold = inspect.getsource(pe._external_contact_hold)
        self.assertNotIn("出品不可flg", hold.split('"""')[2])   # 保留は出品不可flg を立てない


if __name__ == "__main__":
    unittest.main()
