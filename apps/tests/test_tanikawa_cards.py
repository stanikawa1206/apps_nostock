"""Offline checks for the new sources. No publishing or DB connections."""
import unittest
import sys
from apps.publish import source_checks as sc, publish_ebay as pe, card_listing_check as cc
from apps.inventory.fetch_active_ebay import ys_search_options
out, err = sys.stdout, sys.stderr
from apps.inventory import scrape_worker as sw
sys.stdout, sys.stderr = out, err


class Cards(unittest.TestCase):
    def check_card(self, vendor, title, desc="", grade=None, count="1枚", group="遊戯王カード"):
        fields = {"種別":"シングルカード", "枚数":count}
        if grade is not None:
            fields["グレーディング"] = grade
        rec = dict(title_jp=title, description=desc, yahoo_category_id=2420,
                   ys_genre_ids=[2511,2420], yahoo_specs=[
                       dict(name=k,specRefs=[dict(name=v)]) for k,v in fields.items()])
        attrs, problem = sc.card_evidence(vendor,group,rec,pe.CARD_GRADER_VALUE_IDS)
        if problem or cc.card_listing_ng(vendor,title,attrs,pe.parse_card_grade_text,
                                         pe.CARD_GRADER_VALUE_IDS,pe.CARD_GRADE_VALUE_IDS):
            return None
        return pe.build_card_condition_fields(attrs)

    def test_population_and_kaiba_origin(self):
        self.assertIsNone(self.check_card(sc.Y, "PSA10 ホロライブカードゲーム 世界22枚", "PSA10", "PSA10", group="トレカ"))
        for title, desc in [
            ("【世界で52枚】タイラントドラゴン PSA10", "PSA10は世界で52枚です"),
            ("遊戯王 青眼の白龍 PSA10 海馬セット", "海馬セットの青眼の白龍PSA10です"),
        ]:
            self.assertIsNotNone(self.check_card(sc.Y, title, desc, "PSA10"))
            self.assertIsNone(self.check_card(sc.Y, title, desc, "PSA10", "2枚"))
            self.assertIsNone(self.check_card(sc.Y, title, desc, "PSA9"))
            for more in (" 2枚", " 3枚セット", " 未開封", " まとめ売り", " 連番"):
                self.assertIsNone(self.check_card(sc.Y, title + more, desc, "PSA10"))
            self.assertIsNone(self.check_card(sc.Y, title, desc + " 2枚です", "PSA10"))
        self.assertIsNone(self.check_card(sc.Y, "海馬セット PSA10", "海馬セット本体", "PSA10"))
        self.assertIsNotNone(self.check_card(sc.R, "世界に2枚 青眼 PSA10", "PSA10"))

    def test_grade_buckets(self):
        for grade in ("BGS9.5", "BGS10"):
            self.assertIsNotNone(self.check_card(sc.Y, grade+" 青眼", "鑑定済", grade+" GL"))
            self.assertIsNone(self.check_card(sc.Y, grade+" 青眼", "PSA10相当", grade+" GL"))
        for raw, grade in [("PSA8以下","PSA3"), ("PSA8以下","PSA8"), ("その他","CGC10")]:
            check = self.check_card(sc.Y, grade + " 青眼", grade + "です", raw)
            self.assertEqual(check[1][1]["values"], [pe.CARD_GRADE_VALUE_IDS[grade[3:]]])
            for desc in ("", grade + "以下", grade + "相当", "未鑑定", "PSA9"):
                self.assertIsNone(self.check_card(sc.Y, grade + " 青眼", desc, raw))
        for raw, grade in [("PSA8以下","PSA9"), ("その他","PSA10"), ("ARS10","ARS10"), ("PSA8以下","PSA8以下")]:
            self.assertIsNone(self.check_card(sc.Y, grade, grade, raw))

    def test_boundary(self):
        from apps.inventory.update_jpy_price_range import listing_costs
        from apps.common.utils import compute_start_price_usd
        for vendor in ("R","Y","YS"):
            for cat in ("トレカ","遊戯王カード"):
                hi = listing_costs("谷川②",cat,vendor,"DDP",100,400)[1]
                lo = listing_costs("貴文",cat,vendor,"DDP",250,1000)[0]
                self.assertEqual(hi+1,lo)
                self.assertLess(float(compute_start_price_usd(hi,"DDP")),250)
                self.assertGreaterEqual(float(compute_start_price_usd(lo,"DDP")),250)
            self.assertEqual(listing_costs("谷川②","ペン",vendor,"DDP",100,1500)[1],32660)

    def test_yahoo(self):
        result = self.check_card(sc.Y,"遊戯王 青眼の白龍",grade="PSA10")
        self.assertEqual(result[0],"2750")
        self.assertEqual(result[1][1]["values"],["275020"])
        self.assertEqual(self.check_card(sc.Y,"遊戯王 青眼の白龍",grade="なし")[0],"4000")
        for grade in ("ARS10","PSA9","なし","PSA11"):
            self.assertIsNone(self.check_card(sc.Y,"PSA10 青眼の白龍",grade=grade))
        self.assertIsNone(self.check_card(sc.Y,"青眼",grade="PSA10",count="3枚"))

    def test_y_graded_single(self):
        def check(title, desc, grade="PSA9", count="1枚"):
            return self.check_card(sc.Y,title,desc,grade,count,"トレカ")

        title = "PSA9 シブヤのピカチュウ"
        owner = "全て自身でPSA鑑定に出しているワンオーナー品です。カードに傷が全く無いことが保証される訳ではありません。"
        cancel = "キャンセルさせて頂く可能性はあります。"
        for note in (owner,cancel,"鑑定評価以上の状態を保証するものではありません。"):
            self.assertEqual(check(title,note)[0],"2750")
            self.assertIsNone(check(title,note+"PSA9ではありません"))
        for phrase in ("PSA9の可能性","PSA鑑定に出す予定","2枚セット","未鑑定","PSA10"):
            self.assertIsNone(check(title,cancel+phrase))
        self.assertIsNone(check("ピカチュウ",cancel))
        deck = "PSA10 アルセウス LV.X 008/017 構築スタンダードデッキ アルセウス"
        desc = "構築スタンダードデッキ アルセウスに収録されていたカードです。"
        self.assertEqual(check(deck,desc,"PSA10")[0],"2750")
        self.assertIsNone(check(deck,desc,"PSA10","2枚"))
        self.assertIsNone(check(deck,desc,"なし"))
        self.assertIsNone(check(deck,"デッキ販売","PSA10"))
        self.assertIsNone(check("未開封 "+deck,desc,"PSA10"))
        self.assertIsNone(check(deck.replace("008/017",""),desc,"PSA10"))

    def test_two_sources(self):
        for vendor in [sc.Y,sc.R,sc.YS]:
            self.assertEqual(self.check_card(vendor,"遊戯王 ＰＳＡ９","【状態】psa 9")[1][1]["values"],["275022"])
            self.assertEqual(self.check_card(vendor,"PSA10 青眼","PSA10 (GEM MT)")[0],"2750")
            self.assertEqual(self.check_card(vendor,"青眼の白龍","目立つ傷なし")[0],"4000")
            for t,d in [("青眼 PSA10",""),("青眼 PSA10","PSA9"),("青眼","PSA10"),
                        ("PSA8 青眼","状態 PSA8"),("青眼 PSA10","PSA10ではありません"),
                        ("PSA10 青眼","PSA10相当"),("PSA10狙い","PSA10"),
                        ("青眼 3枚",""),("青眼","2枚セット"),("BOX",""),("デッキ",""),
                        ("ポケモンカード",""),("青眼 PSA10","PSA10とBGS9"),
                        ("青眼 鑑定済み",""),("青眼","未開封BOX")]:
                with self.subTest(vendor=vendor,title=t,description=d):
                    self.assertIsNone(self.check_card(vendor,t,d))

    def test_search(self):
        for brand in (67473,67476):
            url=sw.ys_category_search_url(2420,32660,86600,31,brand)
            self.assertIn(f"/2420/{brand}/brand/kspec-E366813/",url)
            self.assertIn("used=1",url)
        with self.assertRaises(ValueError):
            sw.ys_category_search_url(2420,32660,86600,1)
        for group in ("トレカ","遊戯王カード","ペン"):
            self.assertIsNone(ys_search_options(dict(category_group=group,is_active=True,brand_id=0)))
        self.assertNotIn("used=1",sw.ys_category_search_url(1647,5690,23670,1))


class Camera(unittest.TestCase):
    def test_camera(self):
        for typ,cid,name in [("Digital Single-Lens Reflex",47735,"Nikon D750 ボディ"),
                             ("Mirrorless Camera",47734,"ソニー ミラーレス一眼 ダブルズームキット"),
                             ("Compact Digital Camera",19801,"Canon IXY 200"),
                             ("Camcorders",49429,"Sony Handycam HDR-CX")]:
            rec=dict(title_jp=name,ys_genre_ids=[cid])
            self.assertIsNone(sc.camera_problem("デジカメ",typ,rec))
            for other in [name+"用 バッテリー",name+"用 充電器","交換レンズ 50mm F1.8","レンズ単体"]:
                self.assertTrue(sc.camera_problem("デジカメ",typ,dict(rec,title_jp=other)))
        self.assertTrue(sc.camera_problem("デジカメ","Mirrorless Camera",dict(title_jp="GoPro HERO",ys_genre_ids=[47734])))
        self.assertTrue(sc.camera_problem("デジカメ","Compact Digital Camera",dict(title_jp="Canon IXY",ys_genre_ids=[47734])))
        self.assertIsNone(sc.camera_problem("レンズ",None,dict(title_jp="Nikkor 50mm F1.8",ys_genre_ids=[2465])))
        self.assertTrue(sc.camera_problem("レンズ",None,dict(title_jp="Canon EOS 5D ボディ",ys_genre_ids=[2465])))
