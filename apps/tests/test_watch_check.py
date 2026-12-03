# -*- coding: utf-8 -*-
"""
Clock in Watches 対策（apps/common/watch_check.py・publish_ebay の組み込み、2026-12-03）のテスト。
例は 2026-11-07〜12-01 に LP_KWS_ClockinWatches で拒否された26件と、出品中の腕時計（8,260件）から取った。
DB・OpenAI・eBay には接続しない。
実行: python -m unittest apps.tests.test_watch_check -v
"""
import inspect
import unittest
from unittest import mock

from apps.common import watch_check as w

# (日本語の商品名, 説明文の一部, 仕入先の eBay カテゴリー, 拒否された英語タイトル)
WRISTWATCHES_15 = [
    ("稼動 CITIZEN ATTESA エコドライブ 電波時計 デイト メンズ", "チタン製腕時計です。", "31387",
     "CITIZEN ATTESA Eco-Drive Radio-Controlled Clock Date Men's"),
    ("【稼働品】シチズン レグノ RS25-0347H ソーラー電波時計 メンズ", "", "31387",
     "Citizen Reguno RS25-0347H Solar Radio Wave Clock Men's"),
    ("SEIKO DOLCE 薄型電波時計 5B21 シェル文字盤 純正ブレス 稼働品", "", "31387",
     "SEIKO DOLCE Thin Radio-Controlled Clock 5B21 Shell Dial Working Condition"),
    ("【新品電池/83年製】SEIKO ダイバーズウォッチ 2625-0010 時計", "", "31387", "SEIKO Diver's Watch 2625-0010 Clock"),
    ("【送料無料】CASIO LINEAGE MULTI BAND 6 電波時計", "", "31387", "CASIO LINEAGE MULTI BAND 6 Radio Wave Clock"),
    ("【稼働品】 SEIKOセイコー 電波時計 5B21-0AB0 SEIKO 腕時計", "", "31387",
     "SEIKO Electric Wave Clock 5B21-0AB0 Wristwatch"),
    ("シチズン クロスシー 電波時計 H060-005VS01/ES9497-96A TI ソーラークォーツ", "", "31387",
     "Citizen Xc Radio-Controlled Clock H060-005VS01/ES9497-96A TI Solar Quartz"),
    ("☆人気モデル　シチズン　ダブルダイレクトフライト　電波ソーラー　世界時計", "", "31387",
     "Citizen Double Direct Flight Radio Solar World Clock"),
    ("☆二次電池交換済　セイコー　ブライツ　電波ソーラー　軽量チタン　世界時計", "", "31387",
     "Seiko Brightz Radio Solar Lightweight Titanium World Clock"),
    ("リミテッドエディション　セイコー　ブライツ　電波ソーラー　軽量チタン　世界時計", "", "31387",
     "Limited Edition Seiko Brightz Radio Solar Lightweight Titanium World Clock"),
    ("人気のビッグカレンダー　セイコー　ブライツ　電波ソーラー　軽量チタン　電波時計", "", "31387",
     "Big Calendar Seiko Brights Radio Wave Solar Lightweight Titanium Clock"),
    ("新品ベルト　電池交換済　セイコー　ブライツ　電波ソーラー　世界時計　8B54", "", "31387",
     "New Belt Seiko Brightz Radio Solar World Clock 8B54"),
    ("人気モデル　セイコー　ブライツ　電波ソーラー　軽量チタン　世界時計　8B53", "", "31387",
     "Popular Model Seiko Brightz Radio Solar Lightweight Titanium World Clock 8B53"),
    ("ベルト新品　セイコー　電波ソーラー　ドルチェ　クロノグラフ　世界時計　8B92", "", "31387",
     "Belt New Seiko Radio Solar Dolce Chronograph World Clock 8B92"),
    ("人気モデル　軽量チタン　セイコー　ブライツ　電波ソーラー　8B92　世界時計", "", "31387",
     "Popular Model Lightweight Titanium Seiko Brightz Radio Solar 8B92 World Clock"),
]
POCKET_8 = [
    ("460 【電池交換済 クリーニング済】稼働品 SEIKO セイコー メンズ 懐中時計 鉄道", "31387",
     "SEIKO Men's Pocket Watch Railway Clock 7C11-0010 Quartz Working Used"),
    ("SEIKO PRECISION 鉄道時計 懐中時計 手巻き 15石 白文字盤 アラビア数字", "31387",
     "SEIKO PRECISION Railway Clock Pocket Watch Manual Wind 15 Jewels White Dial"),
    ("【絶版 ヴィンテージ】19セイコー 国鉄時計③", "31387", "19 Seiko Railway Clock ③"),
    ("【電池交換済】稼働 SEIKO セイコー 鉄道時計 懐中時計 7C11-0010 ヴィンテ", "3937",
     "SEIKO Railway Clock Pocket Watch 7C11-0010 Vintage Silver"),
    ("稼働 SEIKO セイコー プレシジョン 15石 手巻き 鉄道時計 懐中時計", "3937",
     "Working SEIKO Precision 15 Jewels Manual Pocket Watch Railroad Clock"),
    ("【87年製/新品電池/稼働】セイコー 7550-0010 鉄道時計 国鉄 Qz", "3937",
     "Seiko 7550-0010 Railway Clock National Rail Qz 1987 New Battery Working"),
    ("762 【電池交換済 クリーニング済】稼働品 SEIKO 懐中時計 鉄道時計 セイコー 7", "31387",
     "SEIKO Pocket Watch Railway Clock 7550-0010 White 1980s Quartz Working"),
    ("稼働 SEIKO セイコー プレシジョン 15石 手巻き 鉄道時計 懐中時計", "3937",
     "Working SEIKO Precision 15 Jewels Manual Pocket Watch Railroad Clock"),
]


def finalize(title_en, title_jp, cat):
    from apps.publish import publish_ebay as pe
    with mock.patch.object(pe, "TITLE_RULES", w.title_rule_rows()):
        return pe.finalize_title_en(title_en, title_jp, cat)


class PastRejectedTest(unittest.TestCase):
    """過去26件: 置時計2・ペンダント1は出品しない、懐中時計8は 3937、腕時計15はタイトルから Clock が消える。"""

    def test_clocks_are_ng(self):
        for t in ["SEIKO セイコー 置き時計 TC208L ダイバーウォッチ型 ペプシカラー",
                  "【美品 保管品】 グッチ テーブルクロック Gクロック ブラック インテリア シェリーライン"]:
            self.assertEqual(w.precheck(t, "")[0], w.CODE_CLOCK, t)
        # 英語でも（日本語に書かれていない場合）
        self.assertIsNotNone(w.clock_reason_en("SEIKO Desk Clock TC208L Diver Watch Type Pepsi Color"))
        self.assertIsNotNone(w.clock_reason_en("Gucci Table Clock G Clock Black Interior Sherry Line"))
        self.assertIsNotNone(w.clock_reason_en("Brand", "Type: Table Clock<br>Model: G Clock"))

    def test_clocks_are_not_made_listable_by_replacement(self):
        # 置時計の英語タイトルは言い換えで変えない（Desk Clock → Desk Watch 等にしない）
        for en, jp in [("SEIKO Desk Clock TC208L Diver Watch Type Pepsi Color", "SEIKO 置き時計 TC208L"),
                       ("Gucci Table Clock G Clock Black Interior", "グッチ テーブルクロック Gクロック"),
                       ("SEIKO Radio Clock Wall Clock", "セイコー 電波掛時計")]:
            out = finalize(en, jp, "31387")
            self.assertIsNotNone(w.clock_reason_en(out), out)

    def test_pendant_head_is_ng(self):
        r = w.precheck("ORIENT MONBIJOU/オリエント モンビジュ　Swiss　movement　手巻",
                       "手巻きで稼働しており大きな誤差はありません。ペンダントヘッド部分のみになります。")
        self.assertEqual(r[0], w.CODE_PENDANT)

    def test_pocket_watches_go_to_3937(self):
        for jp, cat, en in POCKET_8:
            self.assertIsNone(w.precheck(jp, ""), jp)
            route = w.pocket_route(jp)
            self.assertEqual(route[:2], ("3937", "Pocket Watch"), jp)
            out = finalize(en, jp, route[0])
            self.assertNotRegex(out.lower(), r"\bclock\b", out)
            self.assertIn("Railroad Pocket Watch", out)
            self.assertEqual(out.lower().count("pocket watch"), 1, out)
        self.assertEqual(w.pocket_route("460 SEIKO セイコー メンズ 懐中時計 鉄道")[2], "Men")
        self.assertEqual(w.pocket_route("SEIKO 懐中時計 鉄道時計")[2], "Unisex Adults")

    def test_wristwatch_titles_lose_clock(self):
        for jp, desc, cat, en in WRISTWATCHES_15:
            self.assertIsNone(w.precheck(jp, desc), jp)
            self.assertIsNone(w.pocket_route(jp), jp)
            out = finalize(en, jp, cat)
            self.assertNotRegex(out.lower(), r"\bclock", out)
            self.assertLessEqual(len(out), 80)
        self.assertEqual(finalize("CITIZEN ATTESA Eco-Drive Radio-Controlled Clock Date Men's", "電波時計", "31387"),
                         "CITIZEN ATTESA Eco-Drive Radio-Controlled Watch Date Men's")
        self.assertEqual(finalize("Seiko Brightz Radio Solar World Clock 8B54", "世界時計", "31387"),
                         "Seiko Brightz Radio Solar World Time 8B54")
        self.assertEqual(finalize("SEIKO Diver's Watch 2625-0010 Clock", "SEIKO ダイバーズウォッチ 2625-0010 時計", "31387"),
                         "SEIKO Diver's Watch 2625-0010")


class TitleRulesTest(unittest.TestCase):
    def test_radio_clock_unified(self):
        cases = {
            "CASIO BABY-G BGA-2500-7AJF Solar Radio Clock 10 ATM": "CASIO BABY-G BGA-2500-7AJF Solar Radio-Controlled Watch 10 ATM",
            "CASIO Wave Ceptor WV-59RD-1AJF Radio Clock": "CASIO Wave Ceptor WV-59RD-1AJF Radio-Controlled Watch",
            "Citizen Reguno Solar Radio Wave Clock": "Citizen Reguno Solar Radio-Controlled Watch",
            "SEIKO Electric Wave Clock 5B21": "SEIKO Radio-Controlled Watch 5B21",
        }
        for src, want in cases.items():
            self.assertEqual(finalize(src, "電波時計", "31387"), want, src)

    def test_bare_clock_needs_watch_in_japanese(self):
        # 日本語にクロックとある（Gクロック等）・時計の語が無い時は単独の Clock を変えない
        self.assertEqual(finalize("GUCCI G Clock Wristwatch", "グッチ Gクロック 腕時計", "31387"), "GUCCI G Clock Wristwatch")
        self.assertEqual(finalize("Seiko Tank Quartz 6 o'clock date", "セイコー タンク 6時デイト", "31387"),
                         "Seiko Tank Quartz 6 o'clock date")
        self.assertEqual(finalize("SEIKO Clock Radio Solar Quartz 7B42-0AL0", "SEIKO セイコー 時計 電波ソーラー 7B42", "31387"),
                         "SEIKO Watch Radio Solar Quartz 7B42-0AL0")

    def test_other_categories_unchanged(self):
        for cat in ("45258", "155101", "31388", None):
            self.assertEqual(finalize("Radio Clock World Clock Railway Clock Desk Clock", "時計", cat),
                             "Radio Clock World Clock Railway Clock Desk Clock")
            self.assertEqual(w.fix_watch_description("Radio-controlled clock. World clock.", cat),
                             "Radio-controlled clock. World clock.")


class DescriptionTest(unittest.TestCase):
    def test_description(self):
        src = ("**Title:** Citizen Xc Radio-Controlled Clock H060<br>- Radio-controlled clock<br>- World clock function"
               "<br>Receives signals from cesium atomic clocks.<br>Small seconds at the 6 o'clock position."
               "<br>**Clock Functions:**<br>This is the Citizen Solar Tech Radio Wave Clock.")
        out = w.fix_watch_description(src, "31387")
        self.assertIn("Radio-Controlled Watch H060", out)
        self.assertIn("- Radio-controlled watch<br>", out)
        self.assertIn("- World time function", out)
        self.assertIn("atomic clocks", out)            # 原子時計はそのまま
        self.assertIn("6 o'clock", out)
        self.assertIn("**Clock Functions:**", out)      # 単独の clock は変えない
        self.assertIn("Solar Tech Radio-Controlled Watch.", out)
        out = w.fix_watch_description("It was used as a railroad clock.<br>- **Model:** Railway Clock 7C11-0010", "3937")
        self.assertEqual(out, "It was used as a railroad pocket watch.<br>- **Model:** Railroad Pocket Watch 7C11-0010")


class PartsTest(unittest.TestCase):
    """部品・付属品（全仕入先）。出品中の腕時計で見つかった部品10件と誤判定の例。"""

    NG = [
        ("腕時計　ベルト 19mm CITIZEN", "腕時計ベルト ご理解いただける方のみご購入をお願いいたします。"),
        ("【シチズン銀色リューズ】クロノメーター31石Cマークリューズ 長期保管未使用品", ""),
        ("【Christian Dior】時計用ケース・箱 保証カード 冊子類", "付属品・・・ケース・箱 保証カード・冊子類"),
        ("新品 GW-B5600BC モジュール(3461)・取説・タグのみ", "モジュール(3461)、取説・タグのみの出品です。"),
        ("HERMES シンプルトゥール アップルウォッチ用 ジャンピング ローズテキサス", "◆付属品：本体のみ"),
        ("【純正】美品　HERMES エルメス クリッパーのコマ 純正14mm幅 3個連結", ""),
        ("ブルガリ レッタンゴロ 腕時計用 ベルト SS ステンレススチール シルバー色 レディース ウォッチ【中古】", ""),
        ("カシオ　CASIO MSG-W200CG用メタルバンド", ""),
        ("エルメス HERMES ベルト 2本 レザー □A刻印 茶 ブラウン", "エルメス HERMES 時計ベルト バンド 2本"),
        ("OMEGA オメガ ベルト 尾錠 替えベルト 純正 腕時計 時計ベルト 時計パーツ 部品 パーツ 15mm", ""),
        ("ブルガリ　Cal.712-MBBT クォーツムーブメント　回路稼動品　部品取り用", ""),
        ("新品 正規品★SEIKO セイコー PROSPEX プロスペックス SPEEDTIMER スピードタイマー SBDL085純正 バックル H1LS12SA02E", ""),
        ("SKX031 7S26-0040 4.3 サファイアクリスタル ダブルドーム B", "風防のみです。"),
        ("プライスタグのみ　SEIKO SBSA321 ピンクパンサー", ""),
        # 型番があっても部品（2026-12-03 の検証で見つかった物）
        ("【中古品】 腕時計 部品 セイコー プロスペックス 8B82-0AB0 エンドピース ベルト バンド ストラップ　接続用", ""),
        ("・中古品 腕時計 部品 セイコー アストロン 7X52-0AF0 【ブラック】 SBXA015 バックル 中留め クラス", ""),
        ("ベルト調整用部品 予備コマ セイコー アストロン 3X62-0AG0 用", ""),
        ("未使用 SEIKO セイコー PROSPEX プロスペックス SBDC109 純正ベルト ラグ幅20㎜", ""),
        ("送料無料 新品★SEIKO セイコー 5スポーツ 純正 ステンレス メタルバンド M14E113J0 (SBSA303", ""),
        ("新品 Seiko 純正ステンレススチールブレス Presage Alpinist", ""),
        ("セイコーファーストダイバー風防　未使用6217-8000　8001用　 型番315T01AN 　リング無し　当時物", ""),
        ("オメガ　ジュネーブダイナミック専用レザーベルト　メンズサイズ　ネイビー", ""),
        ("CHANEL ギャラ J12 H0683 シャネル 時計 国際 保証書 ギャランティ カード 017 送料込み", ""),
    ]
    OK = [   # 本体がある（付属品・整備の説明・モデル名・説明文の本体の記載）
        ("SEIKO QZ 0923-8000 84年製 シャンパン ミリタリー 新品風防", "新品電池稼働品"),
        ("CASIO MDV-107D-7AV シルバーダイアル・メタルバンド", ""),
        ("G-SHOCK ジーショック DW-6900X-9T X-treme エクストリーム 耐低温仕様 ゴールドメタリック クロスバンド 1996", ""),
        ("希少　FOSSIL　BIGTIC　ビッグチック　レザーベルト　ブラウン　スクエア", "【付属品】 腕時計本体のみ"),
        ("CASIO ターコイズブルー 腕時計 箱 #1328", "●付属品 時計・箱・余りコマ ●動作状態 問題なく稼働しています"),
        ("【CASIO】プロトレック/Climber Line/PRW-51Y-1JF/箱", ""),
        ("G-SHOCK DW-6900RGM-5JR 折り紙 専用BOX入", ""),
        ("ウォルサム レディース ベルト社外品 ゴールド", "出品にあたり電池交換し、問題なく動いています。"),
        ("【美品】セルラー 46mm シリーズ11 カバー＋バンド2本＋充電器 2987", "【付属品】 ・本体 ・保護カバー（新品）"),
        ("新品／DSMG限定SP BOX仕様★Casio G-Shock BAMFORD LONDON", ""),
        ("G-SHOCK　DWE-5600MTM-8JF　マルチマテリアルバンド　新品　未使用", ""),
        ("セイコー　スーパー　防水ケース　１１３６", "OH歴は不明ですが日差３０秒以内に収まっています。"),
        ("00s【FOSSIL】ビッグティック/BG-2194/レザーバンド/Y2K", ""),
        ("SEIKO セイコー スピリット 4N21-5190 角型 稼働 W430", "・本体とレザーベルトのみの出品です。"),
        ("腕時計 SEIKO ５（シルバー）", "・本体、ケースのみです"),
        ("SEIKO 7A28 部品取り ジャンク", ""),           # 本体がある故障品はこの判定では除外しない（ジャンクは別の判定）
        ("【希少】Swarovski スワロフスキー 腕時計 コズミックロック 黒", ""),   # 「クロック」を含むカタカナ語
        ("未使用品 箱付き CASIO カシオ メンズ 腕時計 Gショック デジタル時計 エヴァンゲリオンコラボ", ""),
        ("Swatch スウォッチ Silver Plate GM129 ケース 保証書", "動作確認： 電池を入れ稼働を確認しました"),
        ("SEIKO5●スポーツマン●日差約30秒●当時プラ風防●文字盤シャンパンゴールド", ""),
        ("CITIZEN DUKE 7933-799887 八角ケース オクタゴン", ""),
        ("セイコー ドルチェ 5E61-0A20 97年製 ヴィンテージ 純正尾錠 不動", "電池交換しましたが動きません。ジャンクです。"),
        ("新品未使用CASIO サウナ専用 サウナ時計 腕時計 ブラック", ""),
        ("カシオ サ時計 SAN-100H-7BJR ホワイト×オレンジ サウナ専用腕時計 CASIO 白", ""),
        ("sAyapOn様専用　MARC 腕時計 レディース", ""),
        ("SEIKOセイコースポーツマン17石SS鶴印J15005E", "【動作】稼働品\n＃懐中時計\n＃ボンボン時計\n＃壁掛け時計"),
        ("スントベクター時計☆消費カロリー", "アラームクロック：1 デイリーアラーム、デュアルタイム"),
        ("アンティーク　EDOX SWISS MADE 懐中時計 17石 INCA BLOC",
         "EDOX（エドックス）」のアンティーク・ペンダントウォッチ（懐中時計）です。"),
        ("Apple Watch Ultra 49mm Titanium アップルウォッチ　本体のみ", "箱のみになります"),
        ("新品未使用 完品 限定 イルクジ CASIO G-SHOCK GW-6902K タフソーラー 専用箱 取説 冊子", ""),
        ("【SEIKO・CASIO含む】メンズ・レディース 腕時計 5点まとめ売りセット（ジャンク・部品取り用）", ""),
        ("機動戦士ガンダム35周年記念 シャア専用 G-SHOCK", ""),
        ("美品 GUCCI Gタイムレス クロノグラフ 126.2 余りコマ【状態要確認】", ""),
        ("ORIENT Neo70's クォーツ ブラック ケース メンズ 稼働 新電池", "ケースのみの販売です"),
        ("美品 SEIKO セイコー クロノグラフ 8T63 ブラック　ゴールド　コマ　箱", "動作確認済みです"),
        ("【限定・新品・未開封・国内正規・保証書】GA-2100SSH-4AJR DW-6900SSH-1JR DW-5600", ""),
        ("SEIKO DOLCE 5E31-6010 美品 青石竜頭 純正ブレス20cm", ""),
        ("SEIKO●スポーツマチック●SD文字盤●プラ風防●不動品", ""),
        ("CASIO カシオ Gショック GM-2100CL 箱 保証書", ""),
        ("極美品 シチズン セブンスターV2 緑グラデ カットガラス 純正ブレス 24石", ""),
        ("毎日値下げ 風防無傷 カシオ MTP-1302D-2A2JF ターコイズブルー", ""),
        ("⭕️今月購入⭕️CASIO 腕時計 ホワイト文字盤和紙の様な感じです、コマ詰めのみ", ""),
        ("セイコー LORD MATIC スクエアケース ライトブラウンダイアル", ""),
    ]

    def test_ng(self):
        for t, d in self.NG:
            r = w.precheck(t, d)
            self.assertIsNotNone(r, t)
            self.assertEqual(r[0], w.CODE_PARTS, (t, r))

    def test_ok(self):
        for t, d in self.OK:
            self.assertIsNone(w.precheck(t, d), t)


class PendantRingTest(unittest.TestCase):
    def test_ng(self):
        for t in ["SEIKO セイコー 2C20-0190 ペンダントウォッチ ネックレスウォッチ クオーツ",
                  "【稼働】SEIKO セイコー 機械式 手巻き リングウォッチ 指輪時計 ブルー",
                  "【新品未使用】CASIO カシオ CRW-002D-1AJR 指輪時計",
                  "SEIKO セイコー 懐中時計 ゴールド ペンダントウォッチ #1617"]:   # 両方の記載はペンダントとして出品しない
            self.assertEqual(w.precheck(t, "")[0], w.CODE_PENDANT, t)

    def test_spring_is_not_ring(self):
        self.assertIsNone(w.pendant_reason("スプリングウォッチ"))


class PublishIntegrationTest(unittest.TestCase):
    def test_order_in_heavy_check_detail(self):
        from apps.publish import publish_ebay as pe
        src = inspect.getsource(pe.heavy_check_detail)
        i_pre = src.index("watch_check.precheck(")
        i_pocket = src.index("watch_check.pocket_route(")
        i_tr = src.index("translate_to_english(")
        i_clk_existing = src.index("watch_check.clock_reason_en(existing_en)")
        i_fin_existing = src.index("finalize_title_en(adjust_title_materials(existing_en")
        i_clk_new = src.index("watch_check.clock_reason_en(title_en_post)")
        i_fin_new = src.index("finalize_title_en(adjust_title_materials(title_en_post")
        i_desc_clk = src.index("watch_check.clock_reason_en(rec.get(\"title_en\") or \"\", desc_en)")
        i_desc_fix = src.index("watch_check.fix_watch_description(desc_en")
        i_ivory = src.index("ivory_check.english_material_reason(")
        # 日本語の判定 → 懐中時計のカテゴリー → 翻訳 → 英語の Clock の判定 → 言い換え の順
        self.assertTrue(i_pre < i_pocket < i_clk_existing < i_fin_existing < i_tr)
        self.assertTrue(i_tr < i_clk_new < i_fin_new)
        self.assertTrue(i_desc_clk < i_desc_fix < i_ivory)
        self.assertIn("category_group=category_group", src)
        self.assertIn("watch_check.fix_watch_title(", inspect.getsource(pe.finalize_title_en))

    def test_prompt_rule_only_for_watches(self):
        from apps.common import utils
        src = inspect.getsource(utils.translate_to_english)
        self.assertIn("WATCH_PROMPT_RULE if category_group == WATCH_CATEGORY_GROUP", src)
        self.assertIn("{watch_rule}", src)
        self.assertIn("WATCH_PROMPT_RULE if category_group == WATCH_CATEGORY_GROUP",
                      inspect.getsource(utils.generate_ebay_description))


if __name__ == "__main__":
    unittest.main()
