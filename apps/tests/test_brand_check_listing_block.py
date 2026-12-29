# -*- coding: utf-8 -*-
"""
偽物ポリシー対策（2026-12-02）のテスト:
  - apps/publish/brand_check.py（腕時計の他社モデル名・ブランド不一致）
  - apps/common/listing_block.py（出品できない商品の控え・別の仕入先の同じ商品）
  - apps/common/policy_event.py（出品前除外の記録・listing_block への登録の振り分け）
  - publish_ebay / utils の組み込み（判定の位置・翻訳のブランド指示）
DB・eBay・OpenAI・画像の取得はしない（モック）。題材は trx.policy_event の Counterfeit items と出品中の実例。
実行: python -m unittest apps.tests.test_brand_check_listing_block -v
"""
import datetime
import inspect
import unittest
from unittest import mock

from apps.common import listing_block as lb
from apps.common import policy_event as pe_mod
from apps.common import utils
from apps.publish import brand_check as bc
from apps.publish import publish_ebay as pe

WATCH = "腕時計"


class OtherModelTest(unittest.TestCase):
    def ng(self, text, brand, label="商品名"):
        r = bc.other_model_reason(text, brand, WATCH, label)
        self.assertIsNotNone(r, text)
        return r

    def ok(self, text, brand, group=WATCH):
        self.assertIsNone(bc.other_model_reason(text, brand, group), text)

    def test_removed_by_ebay(self):
        # eBay が偽物ポリシーで削除した腕時計（8/18・9/01・11/12・11/14・11/15）
        self.assertIn("OMEGA", self.ng("【稼動】 SEIKO スピードマスター 腕時計 黒文字盤 クロノグラフ メンズ", "SEIKO"))
        self.assertIn("OMEGA", self.ng("SEIKO Speedmaster 1/100 Chronograph", "SEIKO"))
        self.assertIn("ROLEX", self.ng("TECHNOS テクノス　ゴールド×グリーン　クロノグラフ　デイトナ", "TECHNOS"))
        self.assertIn("ROLEX", self.ng("90s Vintage Seiko 5 Gold Datejust Working", "SEIKO"))

    def test_active_examples(self):
        self.ng("腕時計 ダイバーズウォッチ オリエント ORIENT 自動巻 サブマリーナ マコ XL MAKO", "ORIENT")
        self.ng("【新品電池】SEIKO レクタンギュラー サントス ヴィンテージ tank 美品", "SEIKO")
        self.ng("薄型ミルガウス！　セイコー　ドルチェ '91年10月製造", "SEIKO")
        self.ng("Disney MICKEY ディズニー ミッキー コラボ 腕時計 デイトナ", "Disney")
        self.ng("Citizen Eco-Drive Watch Tudor Homage Watch", "Citizen")
        self.ng("【美品】テクノス　クロノグラフ　似) ロレックス　デイトナ　アイスブルー", "TECHNOS")

    def test_owner_brand_is_ok(self):
        self.ok("OMEGA オメガ スピードマスター プロフェッショナル", "OMEGA")
        self.ok("ROLEX Datejust 16234", "ROLEX")
        self.ok("Cartier Santos Galbee", "Cartier")

    def test_generic_words_are_ok(self):
        # 一般的な機能名・形の言葉は他社のモデル名として扱わない
        for t in ["SEIKO 5 Automatic Day-Date 7S26", "SEIKO Tank Roman Ladies Watch", "EMPORIO ARMANI WORLD EXPLORER",
                  "Vivienne Westwood Watch Constellation Pattern", "CASIO Chronograph Oyster color", "Grace Monaco"]:
            self.ok(t, "SEIKO")

    def test_only_watches(self):
        self.ok("Montblanc Ballpoint Pen Grace Monaco Princess", "Montblanc", "ペン")
        self.ok("オメガ アポロ11号 スピードマスター USBメモリ", "Montblanc", "ペン")


class BrandMismatchTest(unittest.TestCase):
    ALIASES = {"COACH": {"Coach", "コーチ"}, "SWATCH": {"swatch"}, "S.T.DUPONT": {"S.T.Dupont"},
               "MONTEGRAPPA": {"Montegrappa"}, "PARKER": {"Parker"},
               "DOLCE & GABBANA": {"Dolce & Gabbana", "ドルチェ＆ガッバーナ"}}

    def r(self, text, brand, label="日本語の商品名"):
        return bc.brand_mismatch_reason(text, brand, self.ALIASES, label)

    def test_removed_by_ebay(self):
        # 8/17 ジバンシーのプリセットのシャネル、5/02 ロエベの財布を "CHANEL"、5/14 ディオールを "HERMES"
        self.assertIn("CHANEL", self.r("シャネル CHANEL フェイクパール イヤリング 29刻印 ゴールド", "Givenchy"))
        self.assertIsNone(self.r("【普段使いの美品！】ロエベ 2つ折り財布/アナグラム/スウェード/茶系", "Loewe"))
        self.assertIn("CHANEL", self.r("CHANEL Suede Bifold Wallet Brown/Camel", "Loewe", "英語タイトル"))
        self.assertIn("HERMES", self.r("HERMES Silk Scarf Gear Pattern", "Christian Dior", "英語タイトル"))

    def test_active_examples(self):
        self.assertIn("CARTIER", self.r("Cartier カルティエ トリニティリング 9号 K18 ゴールド Au750", "HERMÈS"))
        self.assertIn("CHANEL", self.r("【中古】美品 CHANEL シャネル ヴィンテージ ゴールド", "Coach"))
        self.assertIn("CITIZEN", self.r("CITIZEN COSMOSTAR DATE 自動巻き レディース", "SEIKO"))
        self.assertIn("SEIKO", self.r("SEIKO Dolce QZ アイボリー ラウンド メンズ", "Dolce & Gabbana"))

    def test_same_brand_and_collab_are_ok(self):
        self.assertIsNone(self.r("HERMES エルメス カレ90 スカーフ", "HERMÈS"))
        self.assertIsNone(self.r("Christian Dior ディオール ネックレス", "dior"))
        self.assertIsNone(self.r("CASIO カシオ G-SHOCK Baby-G", "G-SHOCK"))
        self.assertIsNone(self.r("グランドセイコー クレドール", "SEIKO"))
        self.assertIsNone(self.r("Supreme × Louis Vuitton ルイヴィトン コラボ", "Louis Vuitton"))
        self.assertIsNone(self.r("値下げ可 シチズン バーバリー ワールドタイムウォッチ", "Citizen"))
        # 英語表記しか分からないブランドは日本語では判断しない（英語タイトルで確認する）
        self.assertIsNone(self.r("オメガ スウォッチ ムーンスウォッチ", "swatch"))
        self.assertIsNone(self.r("Omega Swatch MoonSwatch Neptune", "swatch", "英語タイトル"))
        self.assertIsNone(self.r("Dupont ballpoint pen. Limited edition FENDI collaboration", "S.T.Dupont", "英語タイトル"))
        self.assertIn("MONTBLANC", self.r("Montblanc Fountain Pen Black", "Montegrappa", "英語タイトル"))

    def test_not_brand_words(self):
        self.assertEqual(bc.brands_in("SEIKO セイコー エクセリーヌ V110"), {"SEIKO"})
        self.assertEqual(bc.brands_in("カシオペア (SAR) {091/064}"), set())
        self.assertEqual(bc.brands_in("K18 オメガチェーン ネックレス"), set())
        self.assertEqual(bc.brands_in("ティファニーブルー ポーチ"), set())
        self.assertEqual(bc.brands_in("オリエンタル 柄"), set())
        self.assertEqual(bc.brands_in("ORIENTAL pattern DIORAMA"), set())
        self.assertEqual(bc.brands_in("HERMÈS エルメス"), {"HERMES"})

    def test_katakana_kept(self):
        r = bc.other_model_reason("SEIKO スピードマスター", "SEIKO", WATCH)
        self.assertIn("スピードマスター", r)


class ListingBlockCheckTest(unittest.TestCase):
    def setUp(self):
        lb._invalidate()
        when = datetime.datetime(2026, 11, 5)
        self.skus = {("ラクマ", "r1"): (1, "eBay削除(偽物ポリシー)", when),
                     ("メルカリ", "m9"): (2, "ポリシーNG(LP_KWS_LikeNew)", when)}
        title = "CHANEL シャネル ココマーク イヤリング アクセサリー 11A GP フェイクパール カラーストーン ゴールド レディース"
        desc = "家族が大手リユースショップまたは正規店で購入したもので、確実な正規品です。" * 3
        sm = lb.difflib.SequenceMatcher(None)
        sm.set_seq2(lb.norm_text(title))
        self.cf = [(1, "ラクマ", "r1", "eBay削除(偽物ポリシー)", lb.norm_text(title), lb.norm_text(desc),
                    "https://example/r1.jpg", None, sm)]
        self.title, self.desc = title, desc
        p = mock.patch.object(lb, "_load", return_value=(self.skus, self.cf))
        p.start()
        self.addCleanup(p.stop)

    def test_same_sku(self):
        head, reason, cf = lb.check(None, "メルカリ", "m9", "何か", "")
        self.assertEqual(head, "ポリシーNG")
        self.assertIn("LP_KWS_LikeNew", reason)
        self.assertFalse(cf)
        head, _, cf = lb.check(None, "ラクマ", "r1", "x", "")
        self.assertEqual(head, "NG(eBay削除)")
        self.assertTrue(cf)

    def test_same_item_other_vendor_by_description(self):
        # 画像が取れない時は説明文で決める
        with mock.patch.object(lb, "dhash", return_value=None):
            head, reason, cf = lb.check(None, "ＰａｙＰａｙフリマ", "z1", self.title, self.desc + "即購入OK", ["u"])
        self.assertEqual(head, "NG(偽物疑い)")
        self.assertIn("ラクマ r1", reason)

    def test_template_description_but_different_image_or_number(self):
        # 同じショップの定型の説明文でも、画像が違えば別の商品（12/02 ポケモンカードのプロモ）
        with mock.patch.object(lb, "dhash", side_effect=[0, (1 << 40) - 1]), mock.patch.object(lb, "_save_hash"):
            self.assertIsNone(lb.check(None, "ＰａｙＰａｙフリマ", "z1", self.title, self.desc, ["u"]))
        # 商品名の数字が違えば別の商品（画像も取らない）
        with mock.patch.object(lb, "dhash") as dh:
            self.assertIsNone(lb.check(None, "ＰａｙＰａｙフリマ", "z2", self.title.replace("11A", "12A"), self.desc, ["u"]))
        dh.assert_not_called()

    def test_same_item_by_image(self):
        with mock.patch.object(lb, "dhash", side_effect=[0b1011, 0b1010]), \
             mock.patch.object(lb, "_save_hash") as save:
            r = lb.check(None, "ＰａｙＰａｙフリマ", "z1", self.title, "", ["u"])
        self.assertEqual(r[0], "NG(偽物疑い)")
        self.assertIn("画像の差1", r[1])
        save.assert_called_once()

    def test_title_only_is_not_enough(self):
        # 商品名が同じでも、説明文も画像も違えば別の商品（型番が同じ別の出品者の商品）
        with mock.patch.object(lb, "dhash", side_effect=[0, (1 << 40) - 1]), mock.patch.object(lb, "_save_hash"):
            self.assertIsNone(lb.check(None, "メルカリ", "m2", self.title, "まったく別の説明文です。" * 5, ["u"]))
        with mock.patch.object(lb, "dhash", return_value=None):
            self.assertIsNone(lb.check(None, "メルカリ", "m3", self.title, "", ["u"]))

    def test_different_title(self):
        self.assertIsNone(lb.check(None, "メルカリ", "m4", "CHANEL シャネル ストール カシミヤ", self.desc))

    def test_errors_hold_the_item(self):
        # 照合できない時は出品しないが、出品不可にもしない（2026-12-02。以前は None で止めずに出品）
        with mock.patch.object(lb, "_load", side_effect=RuntimeError("db down")):
            head, reason, cf = lb.check(None, "メルカリ", "m5", self.title, self.desc)
        self.assertEqual(head, lb.CHECK_FAILED)
        self.assertIn("db down", reason)
        self.assertFalse(cf)


class ListingBlockReleaseTest(unittest.TestCase):
    """解除の仕組み（2026-12-02）。SQL の文面と呼び出しの順を確認する（DB には接続しない）。"""

    def test_load_ignores_released(self):
        self.assertIn("WHERE released_at IS NULL", inspect.getsource(lb._load))

    def test_add_reactivates_released(self):
        sql = lb.ADD_SQL
        self.assertIn("t.released_at IS NOT NULL OR", sql)
        self.assertIn("released_at = NULL", sql)
        self.assertIn("N'再登録'", sql)
        # プレースホルダーの数と add() が渡す値の数が合う
        cur = mock.MagicMock()
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        with mock.patch.object(lb, "_disabled", return_value=False), mock.patch.object(lb, "_host", return_value="h"):
            self.assertTrue(lb.add("メルカリ", "m1", "eBay削除(x)", is_counterfeit=True, conn=conn))
        sql_arg, params = cur.execute.call_args[0]
        self.assertEqual(sql_arg.count("?"), len(params))

    def test_release_resets_both_in_one_transaction(self):
        cur = mock.MagicMock()
        cur.rowcount = 1
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        r = lb.release(conn, [("メルカリ", "m1"), ("ラクマ", "r1")], "誤判定の解消", by="test")
        self.assertEqual(r["block"], 2)
        self.assertEqual(r["vendor_item"], 2)
        self.assertEqual(conn.commit.call_count, 1)
        sqls = [c[0][0] for c in cur.execute.call_args_list]
        self.assertIn("released_at = SYSDATETIME()", sqls[0])
        self.assertIn("[出品不可flg] = 0", sqls[1])
        for c in cur.execute.call_args_list:
            self.assertEqual(c[0][0].count("?"), len(c[0][1]))

    def test_release_keeps_other_ng_and_rolls_back(self):
        cur = mock.MagicMock()
        cur.rowcount = 0
        cur.fetchone.return_value = ("NG(危険素材)", 1)
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        r = lb.release(conn, [("メルカリ", "m1")], "x", by="test")
        self.assertEqual(r["skipped"], [("メルカリ", "m1", "NG(危険素材)", 1)])
        cur.execute.side_effect = RuntimeError("db")
        with self.assertRaises(RuntimeError):
            lb.release(conn, [("メルカリ", "m1")], "x", by="test")
        conn.rollback.assert_called_once()

    def test_release_block_only(self):
        cur = mock.MagicMock()
        cur.rowcount = 1
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        r = lb.release(conn, [("メルカリ", "m1")], "x", by="test", reset_vendor_item=False)
        self.assertEqual((r["block"], r["vendor_item"]), (1, 0))
        self.assertEqual(cur.execute.call_count, 1)

    def test_sync_sources(self):
        labels = [l for l, _ in lb.SYNC_SQLS]
        self.assertEqual(labels, ["policy_event", "listings", "vendor_item", "再登録(policy_event)", "再登録(listings)"])
        sqls = dict(lb.SYNC_SQLS)
        # 解除した行も登録済みとして扱う（NOT EXISTS は released_at を見ない）
        for k in ("policy_event", "listings", "vendor_item"):
            self.assertIn("NOT EXISTS (SELECT 1 FROM trx.listing_block b", sqls[k])
            self.assertNotIn("released_at", sqls[k])
        # trx.listings の eBay ポリシー削除関連の終了理由
        for w in ("eBay削除(%", "eBayポリシー削除%", "N'IP違反'", "偽物疑い(手動終了)%"):
            self.assertIn(w, sqls["listings"])
        # 違反ではないポリシーNG は取り込まない
        self.assertIn("v.[出品状況] = N'ポリシーNG' AND", sqls["vendor_item"])
        # 解除より後の新しい違反だけ再登録
        for k in ("再登録(policy_event)", "再登録(listings)"):
            self.assertIn("b.released_at IS NOT NULL AND x.", sqls[k])
            self.assertIn("> b.released_at", sqls[k])

    def test_policy_detail_rule(self):
        import re as _re
        # SQL の LIKE と同じ判定を Python で再現して、12/02 の実データの理由を分類する
        def is_policy(d):
            d = d or ""
            return (d.strip() == "" or "25019" in d or "cannot be listed or modified" in d.lower()
                    or "javascr" in d.lower())
        self.assertIn("cannot be listed or modified", lb.POLICY_DETAIL_SQL)
        self.assertTrue(is_policy(""))
        self.assertTrue(is_policy("Cannot revise listing. The item cannot be listed or modified. "))
        self.assertTrue(is_policy("A user error has occurred. Your listing cannot contain javascript"))
        for d in ("rating_count=33 < threshold=50", "A user error has occurred. The item specific Game is missing.",
                  "'Page' object has no attribute 'wait_for_response'", "allow_new_items != 1",
                  "Listing limit (publish): 25002 A user error has occurred.", "最新価格:8000 (Range:14680-56195)"):
            self.assertFalse(is_policy(d), d)
        self.assertTrue(_re.search(r"SUBSTRING\(b\.reason, 9, 300\)", lb.NON_POLICY_BLOCK_WHERE))
        self.assertEqual(len("ポリシーNG: "), 8)


class PolicyEventRoutingTest(unittest.TestCase):
    def route(self, category, jd, code, rule, msg, res):
        with mock.patch.object(lb, "add") as add:
            pe_mod._add_listing_block(category, jd, "BUZZ", "メルカリ", "m1", "123", code, rule, msg, res)
        return add

    def test_removed(self):
        add = self.route(pe_mod.CATEGORY_REMOVED, pe_mod.JUDGE_CONFIRMED, "eBay削除", "Counterfeit items", "x",
                         pe_mod.RESULT_REMOVED)
        args, kw = add.call_args
        self.assertEqual(args[2], "eBay削除(Counterfeit items)")
        self.assertTrue(kw["is_counterfeit"])
        add = self.route(pe_mod.CATEGORY_REMOVED, pe_mod.JUDGE_CONFIRMED, "25097", "Electronic equipment", "x",
                         pe_mod.RESULT_REMOVED)
        self.assertFalse(add.call_args[1]["is_counterfeit"])

    def test_publish_policy_ng(self):
        add = self.route(pe_mod.CATEGORY_PUBLISH, pe_mod.JUDGE_SUSPECTED, "25019",
                         "INF_TM_General_Donotsellcounterfeits_Block", "x", pe_mod.RESULT_POLICY_NG)
        self.assertTrue(add.call_args[1]["is_counterfeit"])
        add = self.route(pe_mod.CATEGORY_PUBLISH, pe_mod.JUDGE_ACCOUNT, "25019", "Tutorial_Block_7D_NR", "x",
                         pe_mod.RESULT_POLICY_NG)
        add.assert_not_called()
        add = self.route(pe_mod.CATEGORY_PUBLISH, pe_mod.JUDGE_SUSPECTED, "25019", None, "x",
                         pe_mod.RESULT_PUBLISH_FAILED)
        add.assert_not_called()

    def test_precheck(self):
        add = self.route(pe_mod.CATEGORY_PRECHECK, pe_mod.JUDGE_PRECHECK, "他社モデル名", "NG(偽物疑い)", "x",
                         pe_mod.RESULT_PRECHECK)
        self.assertTrue(add.call_args[1]["is_counterfeit"])
        add = self.route(pe_mod.CATEGORY_PRECHECK, pe_mod.JUDGE_PRECHECK, "ブランド不一致", "NG(ブランド不一致)", "x",
                         pe_mod.RESULT_PRECHECK)
        add.assert_not_called()

    def test_record_disabled_in_tests(self):
        with mock.patch.object(lb, "add") as add, mock.patch.object(pe_mod, "get_sql_server_connection") as gc:
            pe_mod.record(pe_mod.CATEGORY_REMOVED, "BUZZ", "m1", "eBay削除", "x", result=pe_mod.RESULT_REMOVED)
        gc.assert_not_called()
        add.assert_not_called()


class IntegrationSourceTest(unittest.TestCase):
    def test_heavy_check_order(self):
        src = inspect.getsource(pe.heavy_check_detail)
        i_block = src.index("listing_block.check(")
        i_jp = src.index('brand_check.other_model_reason(jp_title')
        i_tr = src.index("title_en_raw = translate_to_english(")
        i_cf = src.index("cf_reason = counterfeit_reason")
        i_en = src.index('brand_check.other_model_reason(title_en_now')
        i_desc = src.index("generate_ebay_description(")
        i_nov = src.index("novelty_reason(jp_title, desc_jp, category_group)")
        self.assertLess(i_block, i_jp)
        self.assertLess(i_nov, i_tr)      # ノベルティも翻訳の前
        self.assertIn('"NG(ノベルティ)"', src[i_nov:i_nov + 300])
        # 照合の失敗は出品せず、出品不可にもしない（_precheck_ng より前に返す）
        i_fail = src.index("blk[0] == listing_block.CHECK_FAILED")
        self.assertLess(i_fail, src.index("_precheck_ng(conn, rec, vendor_name, sku, preset, account, blk_head"))
        self.assertNotIn("upsert_vendor_item", src[i_fail:src.index("if blk:", i_fail)])
        self.assertNotIn("release_vendor_item", src[i_fail:src.index("if blk:", i_fail)])
        self.assertLess(i_jp, i_tr)       # 日本語の判定は翻訳の前（翻訳の費用をかけない）
        self.assertLess(i_cf, i_en)
        self.assertLess(i_en, i_desc)     # 英語タイトルの判定は説明文の生成の前
        self.assertIn("retry_raw = translate_to_english(_card_title_source(jp_title, category_id_ebay)", src[i_en:i_desc])
        self.assertIn("card_listing_check.CARD_CATEGORY_GROUPS", src[src.index("brand_check_on ="):i_jp])

    def test_precheck_commits_before_record(self):
        src = inspect.getsource(pe._precheck_ng)
        self.assertLess(src.index("conn.commit()"), src.index("policy_event.record("))
        self.assertIn("出品不可flg = 1", src)

    def test_call_site_passes_account(self):
        self.assertIn("account=acct.account,", inspect.getsource(pe.main))

    def test_translate_prompt_does_not_force_brand(self):
        src = inspect.getsource(utils.translate_to_english)
        self.assertNotIn('The brand must be "{expected_brand_en}"', src)
        self.assertNotIn("Do NOT output any other brand names", src)
        self.assertIn("NEVER replace it with", src)
        # 2026-12-04: BRAND RULE を実際にプロンプトへ差し込む（2/27 から外れていた）。名前が無い時は書かせない
        self.assertIn("{brand_rule}", src)
        self.assertIn("names no brand, do NOT write", src)

    def test_description_prompt_does_not_force_brand(self):
        src = inspect.getsource(utils.generate_ebay_description)
        self.assertNotIn('The brand is "{expected_brand_en}". Do not describe it as any other brand.', src)
        self.assertIn("{brand_rule}", src)
        self.assertIn("names no brand, do not state any brand", src)

    def test_ai_brand_check_before_translation(self):
        src = inspect.getsource(pe.heavy_check_detail)
        i_ai = src.index("brand_check.ai_brand_mismatch_reason(")
        self.assertLess(src.index("brand_check.needs_ai_brand_check("), i_ai)
        self.assertLess(i_ai, src.index("title_en_raw = translate_to_english("))
        # AI の判定に失敗したら出品せず、出品不可にもしない（今回は見送り、翌日に再判定）
        i_exc = src.index("except Exception as e:", i_ai)
        block = src[i_exc:src.index("if brand_ng:", i_exc)]
        self.assertIn('"保留(ブランド判定失敗)"', block)
        self.assertIn("return None, debug_unavailable_dump, writes_since_commit, 0, 1", block)
        self.assertNotIn("_precheck_ng", block)
        self.assertNotIn("出品不可flg", block)


# 2026-12-04 取り扱い中の全ブランド（mst.presets_brand）での判定
class AllBrandsTest(unittest.TestCase):
    def test_universal_geneve_watch_alias(self):
        conn = mock.MagicMock()
        conn.cursor.return_value.__enter__.return_value.fetchall.return_value = [
            ("UNIVERSAL GENEVE", "ユニバーサルジュネーブ")
        ]
        with mock.patch.object(bc, "_ALIAS_CACHE", {}), mock.patch.object(bc, "_ALIAS_LOADED_AT", 0):
            aliases = bc.load_brand_aliases(conn)
            for name in ("ユニバーサル・ジュネーブ", "ユニバーサルジュネーブ", "UNIVERSAL GENEVE"):
                self.assertEqual(bc.all_brands_in(name + " ラウンドケース 手巻", aliases), {"UNIVERSAL GENEVE"})
            self.assertNotIn("UNIVERSAL GENEVE", bc.all_brands_in("ユニバーサル 腕時計", aliases))

    ALIASES = {
        "MONTBLANC": {"Montblanc", "モンブラン"}, "WATERMAN": {"Waterman", "ウォーターマン"},
        "PILOT": {"PILOT", "パイロット"}, "PARKER": {"Parker", "パーカー"}, "COACH": {"Coach", "コーチ"},
        "TORY BURCH": {"Tory Burch", "トリーバーチ"}, "NIKON": {"Nikon", "ニコン"}, "TAMRON": {"Tamron", "タムロン"},
        "SONY": {"SONY", "ソニー"}, "SIGMA": {"Sigma", "シグマ"}, "SEIKO": {"SEIKO"}, "WIRED": {"WIRED", "ワイアード"},
        "GRAND SEIKO": {"Grand Seiko", "グランドセイコー"}, "ELGIN": {"ELGIN", "エルジン"},
        "JOHNSTONS OF ELGIN": {"Johnstons of Elgin", "ジョンストンズ"}, "CROSS": {"Cross"},
        "SWAROVSKI": {"Swarovski", "スワロフスキー"}, "ANNA SUI": {"ANNA SUI", "アナスイ"},
        "4°C": {"4°C", "ヨンドシー"}, "AHKAH": {"AHKAH", "アーカー"}, "ETERNA": {"Eterna", "エテルナ"},
        "ETE": {"ete", "エテ"}, "PANASONIC": {"Panasonic", "パナソニック", "LEICA DG"}, "LEICA": {"LEICA", "ライカ"},
    }

    def r(self, text, brand, label="英語タイトル"):
        return bc.brand_mismatch_reason(text, brand, self.ALIASES, label)

    def test_found_in_this_check(self):
        # 出品中に見つかった食い違い
        self.assertIsNotNone(self.r("WATERMAN ウォーターマン 万年筆 ブラック×ゴールド 専用ケース付", "Montblanc", "日本語の商品名"))
        self.assertIsNotNone(self.r("COACH Leather Long Wallet Gray Studded", "Tory Burch"))
        self.assertIsNotNone(self.r("パイロット 万年筆 カスタム74 中字 M ブラック", "Parker", "日本語の商品名"))
        self.assertIsNotNone(self.r("美品 4゜C k10 YG ダイヤ ネックレス", "AHKAH", "日本語の商品名"))

    def test_same_brand_related_and_collab_ok(self):
        self.assertIsNone(self.r("4゜C キュービック ネックレス", "4°C", "日本語の商品名"))   # 度の記号の揺れ
        self.assertIsNone(self.r("Grand Seiko SBGX261", "SEIKO"))
        self.assertIsNone(self.r("WIRED ワイアード VK68 クロノグラフ", "SEIKO", "日本語の商品名"))  # SEIKO のブランド
        self.assertIsNone(self.r("Coach x Tory Burch wallet", "Tory Burch"))
        self.assertIsNone(self.r("LEICA DG SUMMILUX 15mm F1.7", "Panasonic"))

    def test_mount_and_generic_words_are_not_brands(self):
        self.assertIsNone(self.r("Tamron SP 90mm F2.8 for Nikon F Mount", "Tamron"))
        self.assertIsNone(self.r("16mm F1.4 DC DN Contemporary ニコンZマウント用", "Sigma", "日本語の商品名"))
        self.assertIsNone(self.r("16mm F1.4 DC DN ソニー用【262】", "Sigma", "日本語の商品名"))
        self.assertIsNone(self.r("ライカＬ４５ｍｍ Ｆ２．８ＤＧ ＤＮ", "Sigma", "日本語の商品名"))
        self.assertIsNone(self.r("アナスイ ネックレス スワロフスキー クロス", "ANNA SUI", "日本語の商品名"))
        self.assertIsNone(self.r("Pilot Watch Chronograph", "SEIKO"))

    def test_kept_listings_are_not_mismatch(self):
        # 2026-12-04 出品中の見直しで維持した種類（レンズの対応マウント表記・ライセンスのプリセット）
        aliases = dict(self.ALIASES, DISNEY={"Disney", "ディズニー"}, **{"MITSUBISHI PENCIL": {"三菱鉛筆", "ジェットストリーム"}})
        self.assertIsNone(bc.brand_mismatch_reason("ニコン（Ｆ０１７）９０ｍｍ Ｆ２．８ＤＩマクロＶＣ", "Tamron", aliases, "日本語の商品名"))
        self.assertIsNone(bc.brand_mismatch_reason("Sony E 30mm F1.4 DC DN (C)", "Sigma", aliases, "英語タイトル"))
        self.assertIsNone(bc.brand_mismatch_reason("プーさん ジェットストリーム ボールペン", "Disney", aliases, "日本語の商品名"))
        # レンズメーカー以外のプリセットでは、他社のレンズは引き続き止める
        self.assertIsNotNone(bc.brand_mismatch_reason("シグマ SIGMA 70mm F2.8 DG MACRO Kマウント", "Nikon", aliases, "日本語の商品名"))

    def test_longest_name_and_katakana_boundary(self):
        self.assertEqual(bc.all_brands_in("Johnstons of Elgin cashmere stole", self.ALIASES), {"JOHNSTONS OF ELGIN"})
        self.assertEqual(bc.all_brands_in("エテルナ 腕時計", self.ALIASES), {"ETERNA"})


class AiBrandTest(unittest.TestCase):
    ALIASES = {"PILOT": {"PILOT", "パイロット", "Dr. Grip"}, "CITIZEN": {"Citizen", "シチズン", "Promaster", "プロマスター"}}

    def _ai(self, answer):
        resp = mock.Mock(output_text=answer)
        client = mock.Mock()
        client.responses.create.return_value = resp
        return mock.patch.object(utils, "get_openai_client", return_value=client)

    def test_needs_ai_only_without_preset_brand(self):
        self.assertTrue(bc.needs_ai_brand_check("YIHUA 939 II 電熱ペン", "温度制御型", "PILOT", self.ALIASES))
        self.assertFalse(bc.needs_ai_brand_check("万年筆 細字", "パイロット製です", "PILOT", self.ALIASES))
        self.assertFalse(bc.needs_ai_brand_check("プロマスター ダイバー", "", "Citizen", self.ALIASES))

    def test_other_maker_is_ng(self):
        with self._ai('{"brand": "YIHUA", "is_expected": "NO"}'):
            self.assertIn("YIHUA", bc.ai_brand_mismatch_reason("YIHUA 939 II 電熱ペン", "", "PILOT", self.ALIASES))

    def test_product_line_none_and_dictionary_match_are_ok(self):
        with self._ai('{"brand": "Custom Heritage", "is_expected": "YES"}'):
            self.assertIsNone(bc.ai_brand_mismatch_reason("カスタム ヘリテイジ912", "", "PILOT", self.ALIASES))
        with self._ai('{"brand": "NONE", "is_expected": "NONE"}'):
            self.assertIsNone(bc.ai_brand_mismatch_reason("万年筆 細字", "", "PILOT", self.ALIASES))
        with self._ai('{"brand": "Pilot Corporation", "is_expected": "NO"}'):
            self.assertIsNone(bc.ai_brand_mismatch_reason("万年筆", "", "PILOT", self.ALIASES))
        with self._ai("broken"):
            self.assertIsNone(bc.ai_brand_mismatch_reason("万年筆", "", "PILOT", self.ALIASES))


if __name__ == "__main__":
    unittest.main()
