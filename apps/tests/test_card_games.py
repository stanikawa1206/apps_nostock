import sys
import unittest

from apps.common import card_games as cg
from apps.publish import source_checks as sc, publish_ebay as pe, card_listing_check as cc
from apps.inventory.fetch_active_ebay import ys_search_options
from apps.inventory.update_jpy_price_range import listing_costs
out, err = sys.stdout, sys.stderr
from apps.inventory import scrape_worker as sw
sys.stdout, sys.stderr = out, err


class Games(unittest.TestCase):
    cases = (
        (cg.ONE, "ワンピースカード ルフィ OP05-119", 67521, "One Piece CCG"),
        (cg.WS, "ヴァイスシュヴァルツ ホロライブ SP", 67488, "Weiss Schwarz"),
        (cg.DB, "孫悟空 FB03-140", 92113, "Dragon Ball Super Card Game"),
        (cg.DB, "ゴジータ BM3-SEC3", 67485, "Super Dragon Ball Heroes"),
    )

    def item(self, title, b, count="1枚"):
        fields = {"種別":"シングルカード", "枚数":count, "グレーディング":"PSA10"}
        return dict(title_jp="PSA10 "+title, description=title+" PSA10鑑定済みです。",
                    yahoo_category_id=2420, ys_genre_ids=[2420], ys_registered_brand_id=str(b),
                    yahoo_specs=[{"name":k,"specRefs":[{"name":v}]} for k,v in fields.items()])

    def test_single(self):
        for group, title, b, game in self.cases:
            self.assertIn(group, cc.CARD_CATEGORY_GROUPS)
            for vendor in (sc.Y,sc.R,sc.YS):
                rec = self.item(title,b)
                self.assertEqual(cg.new_game(group,rec),game)
                attrs,problem = sc.card_evidence(vendor,group,rec,pe.CARD_GRADER_VALUE_IDS)
                self.assertIsNone(problem,(group, vendor, problem))
                self.assertIsNone(cc.card_listing_ng(vendor,rec["title_jp"],attrs,pe.parse_card_grade_text,
                                                    pe.CARD_GRADER_VALUE_IDS,pe.CARD_GRADE_VALUE_IDS))
                self.assertEqual(pe.build_card_condition_fields(attrs)[0],"2750")
            self.assertIn("/"+str(b)+"/brand/kspec-E366813/",sw.ys_category_search_url(2420,5690,86600,1,b))
            self.assertEqual(ys_search_options(dict(is_active=1,category_group=group,brand_id=b,default_brand_en=game))["ys_brand_id"],b)

    def test_pair(self):
        for group,title,b,game in self.cases:
            rec=self.item(title+" 2枚セット",b,"2枚")
            rec["description"]=title+" PSA10鑑定済みカード2枚セット"
            self.assertTrue(sc.psa_pair(sc.R,group,rec))
            self.assertTrue(sc.psa_pair(sc.YS,group,rec))
            self.assertFalse(sc.psa_pair(sc.Y,group,rec))
            rec["yahoo_specs"][0]["specRefs"][0]["name"]="複数カード"
            self.assertTrue(sc.psa_pair(sc.Y,group,rec))
            row={"*Title":"Test","*Description":""}
            pe._pair_payload(row,group,cg.new_game(group,rec))
            self.assertEqual(row["C:Game"],game)
            self.assertEqual(row["*ConditionID"],"3000")

    def test_guards(self):
        for g,t,b in [(cg.DB,"DB 孫悟空",0),(cg.DB,"ダイバーズ SDV1-001",0),
                      (cg.DB,"BM3-SEC3",92113),(cg.ONE,"遊戯王 OP05-119",67521),
                      (cg.WS,"Reバース ヴァイス",67488),(cg.WS,"ワンピースカード",67488),
                      (cg.DB,"FB01-001 BM3-SEC3",0)]:
            self.assertIsNone(cg.new_game(g,self.item(t,b)),t)
        for group,title,b,game in self.cases:
            for word in (" BOX"," 3枚セット"," 未鑑定"," 未開封パック"):
                self.assertIsNotNone(sc.card_evidence(sc.Y,group,self.item(title+word,b),pe.CARD_GRADER_VALUE_IDS)[1],word)
        self.assertIsNone(cg.new_game(cg.DB,dict(title_jp="FB02-001",preset="ヒーローズドラゴンボールカードY")))
        self.assertEqual(cg.stamped("Hand Signed SP"),"Facsimile Signature SP")

    def test_boundary(self):
        for group in cg.NEW:
            for v in ("Y","R","YS"):
                self.assertEqual(listing_costs("谷川②",group,v,"DDP",100,250)[1]+1,
                                 listing_costs("貴文",group,v,"DDP",250,1000)[0])
