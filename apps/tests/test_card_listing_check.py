# -*- coding: utf-8 -*-
"""
トレカの出品前判定（単品以外・鑑定品）のテスト（2026-11-24）。DB・ネットワークには接続しない。
例は 11/24 に実際の商品詳細で確認したタイトル・属性の形。

実行: python -m unittest apps.tests.test_card_listing_check -v
"""
import unittest

from apps.publish import card_listing_check as cc
from apps.publish.publish_ebay import CARD_GRADE_VALUE_IDS, CARD_GRADER_VALUE_IDS, parse_card_grade_text


def attrs(**kv):
    return [{"text": k, "values": [{"text": v}]} for k, v in kv.items()]


def ng(vendor, title, a=None):
    return cc.card_listing_ng(vendor, title, a, parse_card_grade_text, CARD_GRADER_VALUE_IDS, CARD_GRADE_VALUE_IDS)


class NotSingleTest(unittest.TestCase):

    def test_kind_attr_single_passes_even_with_box_in_title(self):
        # 「BOX購入キャンペーン PROMO」は種別=シングルカード 1枚の単品プロモ
        self.assertIsNone(ng("メルカリ", "ピッピ：強化拡張パック「ドリームリーグ」BOX購入キャンペーン PROMO",
                             attrs(種別="シングルカード 1枚")))

    def test_kind_attr_not_single_is_ng(self):
        head, why = ng("メルカリ", "ポケモンカード 未開封", attrs(種別="BOX・デッキ・パック"))
        self.assertEqual(head, cc.NG_HEAD_NOT_SINGLE)
        self.assertIn("種別=", why)

    def test_title_without_kind_attr(self):
        for t in ["【まとめ売り】ラティオス AR SV7a 楽園ドラゴーナ 070/064 20枚",
                  "大会向け　センチュリオン　構築済みデッキ　遊戯王　まとめ売り",
                  "ポケモンカード 151 BOX シュリンク付き",
                  "Eevee and Umbreon 2枚セット プレミアムファイル"]:
            self.assertEqual(ng("メルカリ", t)[0], cc.NG_HEAD_NOT_SINGLE, t)

    def test_title_single_cards_without_kind_attr(self):
        for t in ["ピカチュウex SR スカーレット&バイオレット 拡張パック 超電ブレイカー",
                  "ヨコハマのピカチュウ：スペシャルBOX ポケモンセンターヨコハマ PROMO",
                  "リザードンVMAX SSR S4a シャイニースター 308/190",
                  "Mew PROMO 085/PCG-P マクドナルド"]:
            self.assertIsNone(ng("メルカリ", t), t)


class AttrSingleTitleTest(unittest.TestCase):
    """2026-12-02 種別=シングルカード 1枚 でも明らかに単品ではないタイトルは NG。例は eBay に拒否された・出品できた実際のタイトル。"""
    SINGLE = attrs(種別="シングルカード 1枚")

    def test_clearly_multi_is_ng(self):
        for t in ["PSA10 ブラック・マジシャン・ガール 711E-JP002 遊戯王　7枚",
                  "【PSA10】青眼の白龍 浮世絵 25th ブルーアイズホワイトドラゴン 2枚",
                  "日版 遊戯王OCG青眼の白龍ブルーアイズホワイトドラゴンSE(カラー)おまけ2枚",
                  "遊戯王 ULTIMATE KAIBA 新品未開封　ダンボール　海馬セット",
                  "遊戯王　ブラックマジシャンガール　wcs2026 デュエルセット　未開封",
                  "遊戯王　械刀婪魔皇断/ゴルディオンシュナイダー　シークレット　２枚",
                  "遊戯王 オシリスの天空龍 25th vジャンプ 応募者サービス 未開封 1パック",
                  "未開封 シュリンク付き プレミアムパック 25th 決闘者伝説 遊戯王 デュエルモンスターズ",
                  "J077[PK]Y8961(カード) 遊戯王　LIMITED　EDITION　5　未開封　パック 新品、未使用 11/19出品",
                  "遊戯王 gtP.9 ゲートボール 汎用 EX 全ゴールドレア まとめ セット 全26種",
                  "ポケモンカード　ニンジャスピナー　m4 AR コンプリート12類セット",
                  "遊戯王OCG デュエルモンスターズ ストラクチャーデッキ パワー・オブ・フェローズ"]:
            r = ng("メルカリ", t, self.SINGLE)
            self.assertIsNotNone(r, t)
            self.assertEqual(r[0], cc.NG_HEAD_NOT_SINGLE, t)
            self.assertIn("種別=シングルカード 1枚", r[1])

    def test_unopened_single_promo_passes(self):
        # 未開封だけでは止めない（eBay に拒否された未開封の単品プロモ。英語タイトルの Unopened はタイトル置換で消す）
        for t in ["ブラック・マジシャン PSEC-JP002 未開封",
                  "遊戯王 ブラック・マジシャン・ガール WCS2026 未開封 5つ目",
                  "超希少 YCS2026 プロモ 神の宣告 未開封 遊戯王",
                  "未開封　希少　セレビィ PROMO P - eプロモ042/P スタンプラリー",
                  "ブラックマジシャンガール dvd未開封",
                  "【未開封】処刑人マキュラ",
                  "[SV-P]未開封ビクティニ【No mark】271/SV-P ITE7TOOBQ9IQ"]:
            self.assertIsNone(ng("メルカリ", t, self.SINGLE), t)

    def test_single_card_product_names_pass(self):
        # 出品できた単品のタイトル（発行枚数・収録商品名・引退品・まとめ買い割引）
        for t in ["【世界244枚】ミニリュウ ● 第1弾基本拡張パック 031/128",
                  "【アンリミ】ポケカ ホウオウ LEGEND レジェンド 5000枚限定 懸賞品",
                  "ポケモンカード ピカチュウV 25th ゴールデンボックス 001/015",
                  "リザードン スターターパック 012/029",
                  "ロッシのホエルコ 劇場限定VSパック 005/018",
                  "レックウザex 構築済みスターター レックウザデッキ 008/015 11s",
                  "ウッウ：見返り美人・月に雁セット PROMO S-Pプロモカード 226/S-P",
                  "ポケカ ゼクロム SR BW1 ホワイトコレクション 055/053 引退品",
                  "まとめ買い割引有り★ アンズ SR SM9a ナイトユニゾン 062/055",
                  "セネトの啓示者－ネフェルタリ アジア版 PSE DBGV-JP001 デッキビルドパック - グロリアス・ヴィクターズ - 遊戯王OCG",
                  "【YAS3】 英語 青眼の白龍 ブルーアイズホワイトドラゴン / 遊戯王 オリジナル アートワーク デュエルセット 海馬瀬人",
                  "【状態ランクA】ピカチュウ 《25th》 (ミラー) {003/015} [S8a-G/25th ANNIVERSARY GOLDEN BOX] [SS] 1枚"]:
            self.assertIsNone(ng("メルカリshops", t, self.SINGLE), t)

    def test_fullwidth_digits_without_kind_attr(self):
        # 全角数字も半角と同じに判定する（属性なしの判定も NFKC で判定する）
        self.assertEqual(ng("メルカリshops", "B・L・A・C・Kパルフェ　ブラックパルフェ　遊戯王 ３枚 Vジャンプ")[0], cc.NG_HEAD_NOT_SINGLE)
        self.assertEqual(ng("メルカリshops", "遊戯王 ＢＯＸ")[0], cc.NG_HEAD_NOT_SINGLE)

    def test_title_itself_not_changed(self):
        t = "遊戯王　ブラック・マジシャン　３枚"
        ng("メルカリ", t, self.SINGLE)
        self.assertEqual(t, "遊戯王　ブラック・マジシャン　３枚")


class GradeTest(unittest.TestCase):

    def test_mercari_parsable_grade_passes(self):
        self.assertIsNone(ng("メルカリ", "リザードンVMAX SSR S4a psa10 シャイニースター",
                             attrs(種別="シングルカード 1枚", グレード="PSA10")))

    def test_mercari_grade_in_title_without_attr_is_ng(self):
        self.assertEqual(ng("メルカリ", "迷宮城の白銀姫 プリシク 遊戯王 PSA10",
                            attrs(種別="シングルカード 1枚"))[0], cc.NG_HEAD_GRADE)

    def test_mercari_unknown_grader_is_ng(self):
        # ARS は eBay の鑑定機関の値に無い
        self.assertEqual(ng("メルカリ", "ピカチュウ ARS10", attrs(種別="シングルカード 1枚", グレード="ARS10"))[0],
                         cc.NG_HEAD_GRADE)

    def test_shops_graded_is_ng_even_with_attr(self):
        a = attrs(種別="シングルカード 1枚", グレード="PSA8以下")
        self.assertEqual(ng("メルカリshops", "【PSA7】 ポケモンカード 1996 カメックス 旧裏", a)[0], cc.NG_HEAD_GRADE)
        self.assertEqual(ng("メルカリshops", "【鑑定品PCG10】いちげきウーラオスVMAX【HR】",
                            attrs(種別="シングルカード 1枚"))[0], cc.NG_HEAD_GRADE)

    def test_shops_ungraded_single_passes(self):
        self.assertIsNone(ng("メルカリshops", "いちげきウーラオスVMAX HR 085/070", attrs(種別="シングルカード 1枚")))

    def test_anshin_kantei_is_not_grade(self):
        self.assertIsNone(ng("メルカリ", "リザードン あんしん鑑定", attrs(種別="シングルカード 1枚")))


class ShopsAttributesTest(unittest.TestCase):

    def test_convert(self):
        detail = {"variants": [{"attributes": [
            {"id": "a", "title": "種別", "values": {"x": {"text": "シングルカード 1枚", "legacyId": "0"}}},
            {"id": "b", "title": "グレード", "values": {"y": {"text": "PSA8以下"}}},
        ]}]}
        self.assertEqual(cc.shops_attributes_to_item_attributes(detail), [
            {"text": "種別", "values": [{"text": "シングルカード 1枚"}]},
            {"text": "グレード", "values": [{"text": "PSA8以下"}]},
        ])
        self.assertEqual(cc.shops_attributes_to_item_attributes({}), [])


if __name__ == "__main__":
    unittest.main()
