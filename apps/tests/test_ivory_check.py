# -*- coding: utf-8 -*-
"""
象牙（Ivory）対策（apps/publish/ivory_check.py・material_check.py の象牙、2026-12-03）のテスト。
例文は 2026-11-01〜12-03 に PI_APW_Ivory_ItemSpecifics_Block_102014 で拒否された21件と、出品中・候補の商品から取った。
DB・OpenAI には接続しない。
実行: python -m unittest apps.tests.test_ivory_check -v
"""
import inspect
import unittest
from unittest import mock

from apps.publish import ivory_check as ic
from apps.publish import material_check as mc

# 拒否された21件の英語タイトル（日本語はすべて色の「アイボリー」）
REJECTED_TITLES = [
    "Mikimoto Earrings Like New - K18YG Ivory Pearl Diameter Approximately 8.4mm",
    "HERMES Serre Swing Earrings Round Motif Buffalo Horn Metal Brown Multi Ivory",
    "HERMES Necklace Pop H Ivory Silver",
    "CELINE Key Case Key Accessory Pink Ivory Gold Triomphe Pom Pom Charm Heart",
    "Hermes Pop H Necklace Yellow Gold Ivory",
    "LOEWE Felt Calf Leather Sheep Anagram Cube Bag Charm Ivory",
    "HERMES Necklace Pop Ash Pendant GP Lacquer Ivory×Gold H Motif 147001F Box Used",
    "Christian Dior Necklace CD Logo Rhinestone GP Plating Gold Ivory Used",
    "HERMES Corozo Earrings GP Gold Plated Ivory Accessories Jewelry Used",
    "Loewe C829232X05 Fish Charm Classic Calf Orange Ivory Charm Leather Gold",
    "HERMES Petit Ash Charm Silk Black/Orange/Ivory Used Unisex",
    "Christian Dior 30 Montaigne CD Logo Resin Pearl Necklace Gold Ivory",
    "MIKIMOTO Flower Brooch Corsage Pearl 11 Pieces SV Ivory Silver",
    "CHANEL SV925 Choker Necklace Ball Ivory Lariat Vintage Engraved",
    "Christian Dior Necklace CD Logo GP Gold × Ivory Dior 665",
    "Christian Dior Tribal Pearl Earrings Ivory",
    "CITIZEN Attesa Ivory Eco-Drive H110-T011331 Wristwatch New Battery Installed",
    "HERMES As du Coeur Pendant Gold Brown Ivory Accessory Heart",
    "SEIKO Extra Flat 13029 Hand-Wound Small Second Ivory Dial Antique Wristwatch",
]


def jp_result(title, desc=""):
    return mc.check_material(title, desc, None, [], client_factory=mock.MagicMock(side_effect=AssertionError("AI")))


class JapaneseIvoryTest(unittest.TestCase):
    def test_real_and_style_ivory_are_ng(self):
        for title, desc in [
            ("象牙 根付 布袋", ""),
            ("帯留め", "素材：象牙"),
            ("Christian Dior象牙モチーフペンダント アイボリー×シルバー", ""),   # 2026-11 にポリシーNG
            ("ブローチ 象牙調", ""),
            ("ペンダント 象牙風", ""),
            ("模造象牙 ネックレス", ""),
            ("フェイク象牙 バングル", ""),
            ("置物", "マンモスの牙を使用"),
            ("印鑑", "本アイボリー 12mm"),
            ("彫刻", "象の牙から彫られた作品"),
            ("帯留", "アイボリー製です"),
        ]:
            r = jp_result(title, desc)
            self.assertEqual(r.result, "NG", (title, desc, r.reason))
            self.assertIn("象牙", r.materials)

    def test_color_and_plant_are_ok(self):
        for title, desc in [
            ("HERMES ポップアッシュ ネックレス アイボリー", "カラー：アイボリー"),
            ("SEIKO 腕時計 象牙色 文字盤", ""),
            ("BURBERRY 腕時計 象牙カラー", ""),
            ("エルメス コロゾ イヤリング", "素材:メタル×コロゾ(象牙ヤシ)"),
            ("スカーフ", "象牙の塔をモチーフにした柄"),
            ("ブルガリ カードケース", "カラー:アイボリー\n製造番号あり"),   # 改行の後の「製」は素材ではない
        ]:
            r = jp_result(title, desc)
            self.assertEqual(r.result, "OK", (title, desc, r.reason))

    def test_cached_ok_is_rejudged_for_ivory(self):
        title = "Christian Dior象牙モチーフペンダント"
        h = mc.text_hash(mc.build_text(title, ""))
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (h, "OK", 1, "象牙: 型押し・柄・色名のみ", None)
        r = mc.check_material_with_cache(conn, "メルカリ", "m17858166039", title, "")
        self.assertEqual(r.result, "NG")

    def test_manual_ok_for_ivory_is_kept(self):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = ("x" * 64, "OK", 9, "手動確認", None)
        r = mc.check_material_with_cache(conn, "メルカリ", "m1", "象牙調 ブローチ", "")
        self.assertEqual(r.result, "OK")


class EnglishMaterialTest(unittest.TestCase):
    def test_rejected_21_are_color_only(self):
        for t in REJECTED_TITLES:
            self.assertIsNone(ic.english_material_reason(t, "Color: Ivory\nMaterial: Gold Plated"), t)

    def test_ivory_material_phrases(self):
        for t in [
            "Antique Carved Ivory Netsuke", "Mammoth Ivory Pendant", "Walrus Ivory Okimono", "Genuine Ivory Bangle",
            "Faux Ivory Bangle", "Imitation Ivory Brooch", "Christian Dior Ivory Motif Pendant Ivory × Silver",
            "Ivory Netsuke Rabbit", "Ivory Carving Figurine", "Walrus Tusk Carving", "Sperm Whale Tooth Scrimshaw",
            "Elephant Hair Bracelet", "Rhino Horn Cup", "Hawksbill Comb",
        ]:
            self.assertIsNotNone(ic.english_material_reason(t), t)
        self.assertIsNotNone(ic.english_material_reason("Brooch", "This brooch is made of ivory.<br>Size: 3cm"))
        self.assertIsNotNone(ic.english_material_reason("Brooch", "Material: Ivory\nSize: 3cm"))
        self.assertIsNotNone(ic.english_material_reason("Brooch", "This is not real ivory but resin."))  # 模造象牙
        # 色と明らかでない「made of ivory」は止める（象牙と革でできた商品の可能性。12/03 ユーザー指示）
        for desc in ["It is made of ivory and beige leather and PVC.", "Made of ivory, silver and leather.",
                     "This is made of ivory leather.", "Material: Ivory, Leather", "Colors: genuine ivory and gold",
                     "Material: Natural Ivory", "- **Material:** Ivory<br>- **Size:** 3cm", "Material: Leather × Ivory"]:
            self.assertIsNotNone(ic.english_material_reason("Wallet", desc), desc)

    def test_no_false_hits(self):
        for title, desc in [
            ("HERMES Walrus MagSafe iPhone Case", ""),          # 商品名のセイウチ
            ("Netsuke Style Boxwood Strap Charm", ""),         # 根付だけ
            ("Pokemon Card Great Tusk ex SAR", ""),            # ポケモンの Great Tusk
            ("GUCCI GG Marmont Wallet", ""),
            ("HERMES Calvi Card Case", "- **Color:** Natural Ivory<br>- **Hardware Color:** Silver"),  # ナタ
            ("LV Kusama Zippy", "white dots have aged to a rich antique ivory color."),
            ("Joshua Ellis Stole", "The colors include solid ivory and concrete gray."),
            ("GUCCI Wallet", "The wallet is made of ivory-colored leather."),
            ("GUCCI Wallet", "It is made of ivory color leather and PVC."),
            ("HERMES Carre", "The scarf is made of ivory white silk twill."),
            ("GUCCI Wallet", "Material: Leather\nColor: Ivory"),
            ("GUCCI Wallet", "- **Material:** Leather<br>- **Color:** Ivory"),
            ("GUCCI Wallet", "Material: Leather, Color: Ivory"),
            ("Coat", "Material: Wool, vegetable ivory buttons"),
            ("SEIKO Spirit", "covered with a pale green (ivory-like) luminescent paint"),
            ("LOEWE Bracelet", "tortoiseshell-like resin, not real tortoiseshell."),
            ("HERMES Corozo Earrings", "Material: Metal and Corozo (Ivory Palm)"),
            ("Buffalo Horn Earrings Ivory", ""),
        ]:
            self.assertIsNone(ic.english_material_reason(title, desc), (title, desc))


class ColorReplaceTest(unittest.TestCase):
    def test_rejected_21_lose_ivory(self):
        for t in REJECTED_TITLES:
            out = ic.replace_ivory_color(t)
            self.assertNotRegex(out.lower(), "ivory", t)
            self.assertIn("Cream", out)
            self.assertEqual(len(out), len(t))   # Ivory → Cream は同じ長さ（80文字を超えない）

    def test_forms(self):
        cases = {
            "HERMES Necklace Pop H Ivory Silver": "HERMES Necklace Pop H Cream Silver",
            "IVORY WHITE Wallet": "CREAM Wallet",
            "An ivory-colored strap": "A cream strap",
            "Pearl Earrings Ivory系": "Pearl Earrings Cream",
            "Gold × Ivory": "Gold × Cream",
            "Ivory/Ivory Gold": "Cream Gold",
            "Material: Metal and Corozo (Ivory Palm)": "Material: Metal and Corozo (Tagua Nut)",
            "Color: Ivory\nSize: 3cm": "Color: Cream\nSize: 3cm",
            "Ivory Dial": "Cream Dial",
            "Hermes Ivoire Scarf": "Hermes Ivoire Scarf",
        }
        for src, want in cases.items():
            self.assertEqual(ic.replace_ivory_color(src), want, src)


class MarmontTest(unittest.TestCase):
    def test_marmont(self):
        jp = "新品同様 グッチ GUCCI 財布 長財布 GGマンモート ラウンドファスナー"
        self.assertEqual(ic.fix_marmont("GUCCI Wallet Long Wallet GG Mammoth Round Zipper", jp),
                         "GUCCI Wallet Long Wallet GG Marmont Round Zipper")
        self.assertEqual(ic.fix_marmont("gucci gg mammoth wallet", "GUCCI GGマーモント 財布"), "gucci gg marmont wallet")
        # 日本語にマンモスがある・マーモントが無い時は変えない
        self.assertEqual(ic.fix_marmont("Mammoth Tusk Pendant", "マンモス ペンダント"), "Mammoth Tusk Pendant")
        self.assertEqual(ic.fix_marmont("Mammoth Pendant", "ペンダント"), "Mammoth Pendant")


class PublishIntegrationTest(unittest.TestCase):
    def test_order_in_heavy_check_detail(self):
        from apps.publish import publish_ebay as pe
        src = inspect.getsource(pe.heavy_check_detail)
        i_mat = src.index("check_material_with_cache(")
        i_ivory_ng = src.index('"象牙", debug_unavailable_dump')
        i_en = src.index("ivory_check.english_material_reason(")
        i_title = src.index("ivory_check.replace_ivory_color(rec.get(\"title_en\")")
        i_desc = src.index("desc_en = ivory_check.replace_ivory_color(desc_en)")
        i_save = src.index('rec["description_en"] = desc_en')
        # 日本語の素材判定 → 英語の規制素材 → 言い換え の順（言い換えで象牙が出品可能にならない）
        self.assertTrue(i_mat < i_ivory_ng < i_en < i_title < i_desc < i_save)
        self.assertIn("ivory_check.fix_marmont(", inspect.getsource(pe.finalize_title_en))


if __name__ == "__main__":
    unittest.main()
