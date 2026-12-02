# -*- coding: utf-8 -*-
"""
偽物ポリシー対策（2026-11-08 apps/publish/counterfeit_check.py）のテスト。
DB・eBay・OpenAI には接続しない。
実行: python -m unittest apps.tests.test_counterfeit_check -v
"""

import inspect
import unittest
from unittest import mock

from apps.publish import counterfeit_check as cc
from apps.publish import publish_ebay as pe


class FauxMaterialTest(unittest.TestCase):
    def check(self, before, after, jp=""):
        self.assertEqual(cc.fix_faux_material_en(before, jp), after)

    def test_material_fake_to_faux(self):
        self.check("Dior Fake Pearl CD Logo Necklace", "Dior Faux Pearl CD Logo Necklace")
        self.check("Dior GP×Fake Pearl/Flower/Earrings", "Dior GP×Faux Pearl/Flower/Earrings")
        self.check("LV Dynasty Bracelet M1497L Metal/Fake Pearl Gold", "LV Dynasty Bracelet M1497L Metal/Faux Pearl Gold")
        self.check("adorned with luxurious fake pearls", "adorned with luxurious faux pearls")
        self.check("Album Fake Leather Brown", "Album Faux Leather Brown")
        self.check("FAKE PEARL Necklace", "FAUX PEARL Necklace")
        self.check("Coat fake-fur collar", "Coat faux fur collar")
        self.check("Ring Fake Diamond Silver", "Ring Simulated Diamond Silver")

    def test_truncated_title_uses_japanese_material(self):
        self.check("Vivienne Westwood Necklace Jewelry Metal Fake", "Vivienne Westwood Necklace Jewelry Metal Faux Pearl",
                   jp="ネックレス ジュエリー メタル フェイクパール レディース")
        # 日本語に素材が無ければ変えない（後の判定で偽物疑いになる）
        self.check("Gucci Wallet Fake", "Gucci Wallet Fake", jp="グッチ 財布")

    def test_unrelated_words_unchanged(self):
        for t in ["Mistake Proof Wallet", "Fakey Bag", "Gucci 636167 FAKE NOT GG Supreme",
                  "Hermes Amulet Necklace Gold Like New", "Pearls Like New", "Staedtler Triangle Scale Copy Down",
                  "Art Deco Style Necklace"]:
            self.check(t, t, jp="x")

    def test_imitation_to_faux_20261202(self):
        # 11/29 BUZZ のシャネル（Imitation Pearl）が偽物ポリシーで削除された。素材の Imitation は Faux / Simulated にする
        self.check("Chanel Earring Coco Mark Imitation Pearl A25 V 2025 Single",
                   "Chanel Earring Coco Mark Faux Pearl A25 V 2025 Single")
        self.check("Dior Tribales Earrings Pearl Gold White Faux Pearl Imitation 4882",
                   "Dior Tribales Earrings Pearl Gold White Faux Pearl 4882")
        self.check("Pandora Bracelet SV925/K14 Imitation Stone", "Pandora Bracelet SV925/K14 Simulated Stone")
        self.check("GIVENCHY Earrings Fake Mabe Pearl Double Drop", "GIVENCHY Earrings Faux Mabe Pearl Double Drop")

    def test_gem_style_to_simulated_20261202(self):
        # 6/02 ディオール「ダイヤモンド風」→ Diamond Style が削除された
        self.check("New Dior Silver Necklace Diamond Style", "New Dior Silver Necklace Simulated Diamond")
        self.check("Dior Necklace Emerald Style Color Stone", "Dior Necklace Simulated Emerald Color Stone")
        self.check("LOEWE Pearl-like Earrings Vintage", "LOEWE Faux Pearl Earrings Vintage")
        self.check("Christian Dior CD Logo & Pearl Style Crystal Earrings", "Christian Dior CD Logo & Faux Pearl Crystal Earrings")

    def test_imposter_professor_oak_20261202(self):
        # ポケモンカード「にせオーキドはかせ」の英語名は Imposter Professor Oak（"Fake Professor Oak" で偽物疑いになっていた）
        self.check("Fake Professor Oak 《25th》 (Promo) {004/025}", "Imposter Professor Oak 《25th》 (Promo) {004/025}",
                   jp="【状態ランクA】にせオーキドはかせ 《25th》 (プロモ) {004/025}")
        self.check("Fake Oakido's Counterattack ◆ Expansion Pack 4 Team Rocket",
                   "Imposter Oak's Revenge ◆ Expansion Pack 4 Team Rocket", jp="にせオーキドの逆襲 ◆ 第4弾拡張パック ロケット団")
        self.assertIsNone(cc.counterfeit_reason("にせオーキドはかせ 《25th》", "", "Fake Professor Oak 《25th》"))
        # 日本語にカード名が無ければ直さない（偽物の疑いのまま）
        self.check("Fake Professor Oak", "Fake Professor Oak", jp="オーキドはかせ")

    def test_document_copy_20261202(self):
        # 9/16 エルメス「インボイスコピー可」→ Invoice Copy が削除された。コピーが付く事実は Photocopied で残す
        self.check("HERMÈS Chaine d'Ancre Earrings Invoice Copy Available",
                   "HERMÈS Chaine d'Ancre Earrings Photocopied Invoice Available")
        self.check("HERMÈS Twilly Silk Pink Used + Receipt Copy", "HERMÈS Twilly Silk Pink Used + Photocopied Receipt")
        self.check("Includes copy of the warranty card", "Includes photocopied warranty card")


class CounterfeitReasonTest(unittest.TestCase):
    def test_fake_not(self):
        self.assertIn("FAKE/NOT", cc.counterfeit_reason("良品 グッチ 636167 FAKE NOT GGスプリーム 二つ折り", "", ""))
        self.assertIn("FAKE/NOT", cc.counterfeit_reason("グッチ 財布", "FAKE/NOTの黄色のレタリング", "Gucci FAKE/NOT Wallet"))

    def test_japanese_title(self):
        self.assertIsNotNone(cc.counterfeit_reason("ルイヴィトン 2つ折り財布メンズN級品", "", ""))
        self.assertIsNotNone(cc.counterfeit_reason("ハイブランド風 バッグ", "", ""))
        self.assertIsNone(cc.counterfeit_reason("和風 レトロ風 巾着", "", ""))  # 「〇〇風」一般は対象外

    def test_admission_in_description(self):
        self.assertIsNotNone(cc.counterfeit_reason("財布", "本物かどうかわかりません。", ""))
        self.assertIsNotNone(cc.counterfeit_reason("財布", "鑑定はしておりません。真贋不明です。", ""))
        self.assertIsNotNone(cc.counterfeit_reason("財布", "鑑定していないので本物か分かりません", ""))
        self.assertIsNotNone(cc.counterfeit_reason("財布", "偽物の可能性もあります。", ""))
        self.assertIsNotNone(cc.counterfeit_reason("財布", "正規品ではありません。", ""))

    def test_not_appraised_alone_is_ok(self):
        # 「鑑定はしておりません」だけでは NG にしない（2026-11-08 miumiu カードケース）
        d = ("miumiuのカードケースです。 購入先は、プレミアムアウトレットのmiumiuの店舗です。 ⚠️鑑定はしておりません "
             "※販売証明書なし、箱なし、簡易包装です。")
        self.assertIsNone(cc.counterfeit_reason("miumiu カードケース", d, "miumiu card case"))
        self.assertIsNone(cc.counterfeit_reason("財布", "鑑定は受けていません。", ""))
        self.assertIsNotNone(cc.counterfeit_reason("財布", "真贋は保証できません。", ""))

    def test_conditional_boilerplate_is_ok(self):
        for d in [
            "※万が一偽物の場合は全額返金致します。",
            "万一コピー品であった場合、返品返金対応をさせていただきます。",
            "万が一、正規品ではないなど不具合があった場合は、返品・返金に対応",
            "製造元または第三者鑑定機関により正規品ではないと\n判断された場合や",
            "コピー品や真贋不明品は一切取り扱いません。",
            "全て真贋済みのお品物を出品させて頂いております。鑑定済みの確実な正規品（本物）です。",
            "1970年代のモデルにインスパイアされたピアス",
        ]:
            self.assertIsNone(cc.counterfeit_reason("ディオール ピアス", d, "Dior Earrings"), d)

    def test_english_title_after_faux(self):
        self.assertIsNone(cc.counterfeit_reason("ディオール フェイクパール", "", "Dior Fake Pearl Earrings"))
        self.assertIsNone(cc.counterfeit_reason("メタル フェイクパール", "", "Vivienne Westwood Necklace Metal Fake"))
        self.assertIn("Fake", cc.counterfeit_reason("グッチ 財布", "", "Fake Gucci Wallet"))
        self.assertIn("Replica", cc.counterfeit_reason("ロレックス", "", "Rolex Replica Watch"))
        # 素材ではない Imitation は偽物の疑い（素材の Imitation Pearl は Faux にしてから判定するので対象外）
        self.assertIsNone(cc.counterfeit_reason("ディオール イミテーションパール", "", "Dior Imitation Pearl Necklace"))
        self.assertIn("Imitation", cc.counterfeit_reason("バッグ", "", "Imitation Designer Bag"))

    def test_major_brand_style_in_japanese_title_20261202(self):
        self.assertIn("シャネル風", cc.counterfeit_reason("シャネル風 ツイード バッグ", "", ""))
        self.assertIn("ロレックスタイプ", cc.counterfeit_reason("ロレックスタイプ 腕時計", "", ""))
        self.assertIsNone(cc.counterfeit_reason("シャネル タイプライター柄 スカーフ", "", ""))
        self.assertIsNone(cc.counterfeit_reason("CHANEL シャネル ストール", "", ""))


class PublishIntegrationTest(unittest.TestCase):
    def test_finalize_title_converts_faux(self):
        with mock.patch.object(pe, "TITLE_RULES", []):
            self.assertEqual(pe.finalize_title_en("Chanel Fake Pearl Earrings ★"), "Chanel Faux Pearl Earrings")
            self.assertEqual(pe.finalize_title_en("Necklace Jewelry Metal Fake", "メタル フェイクパール"),
                             "Necklace Jewelry Metal Faux Pearl")

    def test_heavy_check_has_counterfeit_step(self):
        src = inspect.getsource(pe.heavy_check_detail)
        self.assertIn('cf_reason = counterfeit_reason(jp_title, desc_jp, rec.get("title_en") or "")', src)
        self.assertIn('"NG(偽物疑い)", cf_reason', src)   # 2026-12-02 から _precheck_ng（出品不可flg=1・出品前除外の記録）
        self.assertIn("desc_en = fix_faux_material_en(clean_for_ebay(desc_en_raw))", src)
        # 偽物判定は英語タイトル確定の後、説明文生成の前
        self.assertLess(src.index("cf_reason = counterfeit_reason"), src.index("generate_ebay_description("))
        self.assertLess(src.index('rec["title_en"] = clean_for_ebay(ensure_title_labels(title_en'), src.index("cf_reason = counterfeit_reason"))


if __name__ == "__main__":
    unittest.main()
