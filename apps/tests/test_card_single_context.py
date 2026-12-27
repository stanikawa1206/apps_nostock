import unittest

from apps.tests import test_tanikawa_cards as base
from apps.publish import source_checks as sc, publish_ebay as pe


class SingleContext(unittest.TestCase):
    check_card = base.Cards.check_card

    def test_release(self):
        for title, desc in [
            ("PSA10 ピカチュウV SR スタートデッキ100", "スタートデッキ100 型番415/414 カード本体"),
            ("PSA10 ピカチュウex 131/M-P プロモ FUTURISTIC BOX", "FUTURISTIC BOXに封入されていたカードです。"),
            ("サンダースEX P [XY-P 195] バトル強化セット PSA10", "サンダースEX P [XY-P 195](バトル強化セット)"),
            ("ブラッキーVMAX PSA10 245/184 ハイクラスパック", "完美品を保証物ではありません"),
            ("PSA10 ブラック・マジシャン・ガール", "※ 値引き・バラ売り不可\nカード名:ガール 収録:LPST-JP002"),
            ("PSA10 青眼", "LPST-JP003 写真と同じ番号のPSA10鑑定品。複数枚欲しい方は相談してください。PSA10の20連番くらいはご用意可能です。"),
        ]:
            with self.subTest(title=title):
                self.assertIsNotNone(self.check_card(sc.Y,title,desc,"PSA10",group="トレカ"))
                for more in (" 2枚", " 2点", " 連番", " 未開封", " セット売り", " PSA9", " 135/156"):
                    self.assertIsNone(self.check_card(sc.Y,title,desc+more,"PSA10",group="トレカ"))
                self.assertIsNone(self.check_card(sc.Y,title,desc,"PSA10","2枚"))
        t = "メガゲンガーex SAR ハイクラスパック 1枚"
        d = "ハイクラスパック収録のメガゲンガーex 1枚 240/193"
        self.assertEqual(self.check_card(sc.R,t,d)[0],"4000")
        self.assertIsNone(self.check_card(sc.R,t,d+" 2枚"))
        self.assertEqual(self.check_card(sc.Y,t+" 240/193",d,"なし")[0],"4000")

    def test_more_sources(self):
        for title, desc, grade in [
            ("ピカチュウEX 横浜記念デッキ 001/030", "横浜記念デッキ収録のプロモです", "なし"),
            ("PSA10 ルギアV プロモ 322/S-P ミステリーボックス", "PSA10 322/S-P", "PSA10"),
            ("PSA10 水の都のピジョン 010/018 劇場限定VSパック", "010/018", "PSA10"),
            ("ブラック・マジシャン・ガール QCDB-JP008", "まとめ売り大歓迎！まとめ売り可能です。", "なし"),
            ("PSA9 ミュウ 055/165", "写真を複数枚掲載しました", "PSA9"),
        ]:
            with self.subTest(title=title):
                self.assertIsNotNone(self.check_card(sc.Y,title,desc,grade))
                for extra in (" 未開封", " 3枚セット", " 2点", " 2枚", " 連番", " まとめ売り", " 123/178", " シュリンク", " デッキ付き"):
                    self.assertIsNone(self.check_card(sc.Y,title,desc+extra,grade))
                self.assertIsNone(self.check_card(sc.Y,title,desc,grade,"2枚"))
                self.assertIsNone(self.check_card(sc.Y,title,desc,"PSA8"))
                self.assertIsNone(self.check_card(sc.Y,title,desc+" PSA7",grade))
        for t in ("PSA10 ルギアV 322/S-P ボックス付き", "PSA10 ルギアV 322/S-P + BOX",
                  "PSA10 ミュウ 001/030 ゲンガー セット", "ミュウ 001/030 デッキシールド"):
            self.assertIsNone(self.check_card(sc.Y,t,"プロモ","PSA10"))
        title = "ミュウex 135/103 拡張パック"
        self.assertIsNotNone(self.check_card(sc.R,title,"カード名 ミュウex 135/103"))
        for d in ("カード名 ミュウex", "カード名 ミュウex 135/103 2枚", "カード名 ミュウex 135/103 004/010"):
            self.assertIsNone(self.check_card(sc.R,title,d))

    def test_ars(self):
        title = "青眼の白龍 ARS10"
        c = self.check_card(sc.Y,title,"鑑定書も付属","ARS10")
        self.assertEqual(c,("2750",[{"name":"27501","values":["2750123"]},{"name":"27502","values":["275020"]}]))
        for extra in ("＋", " プラス", " 相当", " 鑑定書のみ", " 2枚セット", " PSA10", " ARS9", " 未鑑定"):
            self.assertIsNone(self.check_card(sc.Y,title+extra,"","ARS10"))
        for raw in ("その他", "ARS10+", "ARS8以下", "ARS9", "なし", None):
            self.assertIsNone(self.check_card(sc.Y,title,"ARS10",raw))
        self.assertIsNone(self.check_card(sc.R,title,"ARS10"))
        attrs = [{"text":"グレード","values":[{"text":"ARS10"}]}]
        self.assertEqual(pe.ars_listing_title("Dragon ARS 10",attrs),"ARS10 Dragon")
