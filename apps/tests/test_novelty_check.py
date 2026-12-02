# -*- coding: utf-8 -*-
"""
ノベルティ・非売品の判定（apps/publish/novelty_check.py、2026-12-02）のテスト。
題材は 12/02 時点で出品中・出品候補だった実例（商品名・説明文の一部）。DB には接続しない。
実行: python -m unittest apps.tests.test_novelty_check -v
"""
import unittest

from apps.publish.novelty_check import novelty_reason


class NoveltyTitleTest(unittest.TestCase):
    def ng(self, title, desc="", group="財布"):
        r = novelty_reason(title, desc, group)
        self.assertIsNotNone(r, title)
        return r

    def ok(self, title, desc="", group="財布"):
        self.assertIsNone(novelty_reason(title, desc, group), title + " / " + desc[:40])

    def test_luxury_novelty_titles(self):
        # 12/02 に出品中だった18件の一部
        self.ng("CHANEL 顧客限定 スカーフ", group="スカーフ")
        self.ng("CHANEL シャネル　ノベルティポーチ")
        self.ng("ルイヴィトン 顧客限定 ノベルティー 非売品 キーホルダー", group="スカーフ")
        self.ng("非売品■LOUIS VUTTON■ルイヴィトン  バースデーギフト　バゲージタグ", group="スカーフメンズ")
        self.ng("オメガ アポロ11号 月面着陸50周年記念 USBメモリ スピードマスター 未使用 腕時計 OMEGA 非売品", group="腕時計")
        self.ng("【ほぼ新品】MIU MIU エナメルメタルピアス　ホワイト　ノベルティー巾着", group="アクセサリー")
        self.ng("【ノベルティ】IWC カシミアブランケットストール", group=None)
        self.ng("ルイヴィトン リザード レザー ポルトフォイユ ブラザ VIP顧客限定品")
        self.ng("ほぼ新品 ルイ・ヴィトン マカサー カードウォレット not for sale")
        self.ng("ＣＨＡＮＥＬ　ノベルティ　ポーチ")  # 全角

    def test_other_non_sale_titles(self):
        self.ng("PILOT パイロット 株主優待 限定 非売品 万年筆 エリート ブルー 14K", group="ペン")
        self.ng("【未使用品】パイロット　90周年記念　グランセ 社員配布品（非売品）ボールペン", group="ペン")
        self.ng("tombo pfit BR-VS 新品の替芯付き　SCHERING社の販促品", group="ペン")
        self.ng("未使用☆ HUBLOT ウブロ 錫製 オブジェ 顧客向け配布品 カゴ", group="腕時計")

    def test_regular_limited_items_are_ok(self):
        self.ok("【美品】パーカー ジョッターコアライン 70周年記念品 限定品", group="ペン")
        self.ok("SEIKO セイコー 7N22‐8A20 ゴールド 日本大学卒業記念品 動作品", group="腕時計")
        self.ok("エルメス カレ90 2019年 限定 スカーフ", group="スカーフ")
        self.ok("G-SHOCK 30周年記念モデル 限定", group="腕時計")
        self.ok("ルイヴィトン ポルトフォイユ サラ", "【その他】顧客限定特招会で購入しました。")


class NoveltyCardTest(unittest.TestCase):
    G = "遊戯王カード"

    def test_promo_cards_are_ok(self):
        for t in ("非売品 遊戯王 ツクシー パラレル 未開封",
                  "遊戯王 ラーの翼神竜 G4-03 シークレットレア 非売品",
                  "《非売品》ブラックマジシャン　遊戯王 ゲームボーイ特典",
                  "未開封 Naruto kayou うちはサスケ NOT FOR SALE プロモ",
                  "遊戯王 20thシークレットレア SPECIAL PACK 未開封 非売品"):
            self.assertIsNone(novelty_reason(t, "非売品プロモカードです。ノベルティ", self.G), t)
        self.assertIsNone(novelty_reason("ポケモンカード ヒトカゲ プロモ 052/ADV-P 非売品", "", "トレカ"))

    def test_card_goods(self):
        self.assertIsNotNone(novelty_reason("遊戯王 青眼の白龍 プレイマット 非売品", "", self.G))
        self.assertIsNotNone(novelty_reason("遊戯王 REVOLUTION BOOSTER 販促用B2ポスター", "", self.G))
        self.assertIsNotNone(novelty_reason("☆非売品☆遊戯王　ラッシュデュエル　プレイマット ノベリティ", "", self.G))


class NoveltyDescriptionTest(unittest.TestCase):
    def ng(self, desc, title="ブランド 財布", group="財布"):
        r = novelty_reason(title, desc, group)
        self.assertIsNotNone(r, desc)
        self.assertTrue(r.startswith("説明文"))

    def ok(self, desc, title="ブランド 財布", group="財布"):
        self.assertIsNone(novelty_reason(title, desc, group), desc)

    def test_item_or_accessory_is_novelty(self):
        self.ng("国内ブティックで4〜5万円以上購入の方へのノベルティでしたので非売品です。")
        self.ng("JR九州が運行する豪華寝台列車「ななつ星 in 九州」の乗車記念ノベルティ(非売品)として用意された")
        self.ng("試しに室内でブレスレットに着けてみただけの極美品です。\n\nノベルティのバッグもお付けします。")
        self.ng("付属品 モンブラン純正ケース・外箱 専用インクボトル ノベルティの切手 ノベルティのはがき")
        self.ng("#勉強道具 #受験勉強 #限定デザイン #非売品 #レアグッズ")
        self.ng("PENTAX Q10デビューキャンペーンの非売品クォーツ式腕時計です。", group="腕時計")
        self.ng("パイロットウォッチ  正規品 純正品 非売品 希少品 激レア  IWC タグ", group="腕時計")

    def test_shop_wide_and_others_are_ok(self):
        # 出品者のショップ全体の説明
        self.ok("モンブラン正規店よりいただいたノベルティ品、やモンブラン正規代理店より譲り 受けたモンブラン展示品や"
                "非売品アイテムも含みます、モンブラン正規店や正規代理店 からの寄贈アイテムは非売品が故に貴重な レアな"
                "アイテムなども含んでいます。")
        self.ok("コート、ジャケット、帽子、ファッション小物、非売品など、幅広く取り扱っております。")
        self.ok("ロエベ直営店購入のロエベバッグ、小物、ノベルティ多数ございます  順次出品予定なのでご興味あれば")
        self.ok("その他、高級時計ブランドノベルティ、時計ベルト、海外雑貨等出品・お取引実績あり")
        # 顧客限定のセール
        self.ok("《 出品商品の主な購入先 》 ・百貨店 三越/高島屋 及び 外商付顧客限定特招会 ・銀座を中心とした直営店")
        # 展示の経歴
        self.ok("2026年にも時計店にてオリス展が開催され、その際にも非売品として展示される等とても希少な時計です。",
                group="腕時計")
        # ショップ袋
        self.ok("長財布として、お使いください。  紙袋は非売品です。")
        # 否定
        self.ok("こちらはノベルティではありません。正規店で購入しました。")
        # 検索用の語の羅列
        self.ok("ビンテージ 骨董 昔 文具 ノベルティ グッズ", group="ペン")
        self.ok("ヴィンテージ vintage USA archive ノベルティ メンズ レディース ユニセックス")
        # 出品者のおまけ（粗品）
        self.ok("⭐️進呈 保管用品を粗品としてお付け致します")
        # 出品者の他の商品の列挙（改行をまたぐ。12/02 バーバリーのペンケース）
        self.ok("●未使用（保管品）\n\n他リバティ\n　iPhone\nスターバックス　トートバッグ\n非売品ボールペン\n"
                "ムージョンジョン\nポロラルフローレン\nなど出品\n\nしています。")
        # 撮影用の小物（12/02 シャネル財布）
        self.ok("この商品のバッグチャームは写真用です。非売品です。ご購入前にお知らせいただければ、サービスとしてお送りします")

    def test_prop_with_brand_novelty_is_ng(self):
        # 撮影用でも、ブランドのノベルティと書かれていれば対象（12/02 Dior ブレスレット）
        self.ng("・撮影時に使用したＣｈｒｉｓｔｉａｎ Ｄｉｏｒノベルティ新品・未開封ノートをプレゼント")


if __name__ == "__main__":
    unittest.main()
