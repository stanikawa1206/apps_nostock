import unittest
from unittest.mock import MagicMock, patch
from apps.publish.counterfeit_check import authenticity_hold as hold
from apps.publish import publish_ebay as pe
from apps.etc import register_counterfeit_2026q4 as reg


class PolicyTest(unittest.TestCase):
    def test_scope(self):
        for name in ("CHANEL", "シャネル", "Ｃｈａｎｅｌ"):
            self.assertTrue(hold("BUZZ","アクセサリー",name,""))
            self.assertTrue(hold("BUZZ","アクセサリー",None,name))
            self.assertFalse(hold("BUZZ②","財布",name,""))
        self.assertFalse(hold("川島","財布メンズ","CHANEL","財布"))
        self.assertFalse(hold("貴文","アクセサリー","CHANEL","チャーム"))
        self.assertFalse(hold("BUZZ","アクセサリー","TIFFANY","ネックレス"))
        self.assertFalse(hold("川島","小型ショルダーメンズ","GUCCI","チャーム付きバッグ"))

    def test_evidence(self):
        self.assertTrue(hold("川島","アクセサリーメンズ","GUCCI","鑑定済み 正規品 リング"))
        for title in ["ブルガリ ネックレス チャーム", "片耳ピアス", "ペンダントトップ", "社外品", "キャッチのみ"]:
            self.assertTrue(hold("BUZZ","アクセサリー","BVLGARI",title))
        self.assertTrue(hold("BUZZ","アクセサリー","DIOR","ネックレス","チェーンは社外製"))
        self.assertTrue(hold("BUZZ","アクセサリー","DIOR","ピアス","","Non-Original Back"))

    def test_candidate_filters(self):
        for sql in (pe.TAKE_ONE_SQL, pe.TAKE_ONE_NO_YS_SQL, pe.YS_PROBE_SQL,pe._shortlist_sql(pe.TAKE_ONE_SQL + " FROM trx.vendor_item v", False)):
            self.assertIn("@account=N'BUZZ' AND (a.default_brand_en=N'CHANEL'",sql)
            self.assertIn("@account=N'川島' AND a.category_group=N'アクセサリーメンズ'",sql)
            self.assertIn("保留(真贋確認)",sql)

    def test_retry(self):
        db=MagicMock()
        db.cursor.return_value.__enter__.return_value.fetchone.return_value=("CHANEL","ピアス","アクセサリー","","",None)
        with patch.object(pe,"blocked_listing_brand",return_value=None), patch.object(pe,"_finish_orphan_retry") as end, patch.object(pe,"retry_orphan_republish") as send, patch.object(pe.listing_block,"check",return_value=("block","reason",True)):
            for account in ["BUZZ","貴文"]:
                pe._retry_one_orphan(db,dict(account=account,vendor_name="ラクマ",vendor_item_id="x"))
            send.assert_not_called()
            self.assertEqual(end.call_count,2)

    def test_register(self):
        db=MagicMock(autocommit=False)
        cur=db.cursor.return_value
        cur.execute.return_value.fetchall.return_value=[("ラクマ","sku","BUZZ",None,None,None)]
        with patch.object(reg,"NOTICES",["820123456789"]), patch.object(reg.listing_block,"add") as add:
            self.assertEqual(len(reg.register(db)),1)
            add.assert_not_called()
            reg.register(db,apply=True)
            add.assert_called_once()
            self.assertTrue(add.call_args.kwargs["is_counterfeit"])
            cur.execute.return_value.fetchall.return_value=[("ラクマ","sku","BUZZ",1,None,True)]
            self.assertFalse(reg.register(db,apply=True))
            self.assertEqual(add.call_count,1)
            db.commit.assert_not_called()
