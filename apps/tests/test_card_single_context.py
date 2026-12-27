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
