import unittest
import sys
from unittest.mock import patch
from apps.common import ys_mens_goods as goods
_out, _err = sys.stdout, sys.stderr
from apps.inventory import scrape_worker as sw
sys.stdout, sys.stderr = _out, _err
from apps.publish import publish_ebay as pe


class MensGoods(unittest.TestCase):
    def test_urls(self):
        for cid in goods.SEARCH_TO_ITEM:
            url = sw.ys_category_search_url(cid, 5690, 32660, 31)
            self.assertEqual("kspec-E413/" in url, cid in (70807,70810))
            self.assertIn("b=31", url)
        self.assertNotIn("kspec", sw.ys_category_search_url(69559,5690,32660,1))

    def test_list(self):
        for cid, leaf in goods.SEARCH_TO_ITEM.items():
            path = "13457,2494,1667," if leaf in goods.SHARED else "13457,2495,1695,"
            sample = dict(itemId="store_a", storeId="store", price=8000, name="メンズ 革小物",
                          categoryIds=path+str(leaf), freeCondition="FREE", shippingCode=2)
            seen = {str(i):(dict(sample, itemId="store_"+str(i),brandId=n),1)
                    for i,n in enumerate([279, None, 0, 38074, 88888])}
            with patch.object(sw,'ys_collect_category',return_value=(1,5,seen,[],[])), \
                 patch.object(sw,'ys_mark_excluded'), patch.object(goods,'brands',return_value={'279':'IL BISONTE'}), \
                 patch.object(sw,'ys_shop_check',return_value=(sw.YS_SHOP_OK,'')):
                result = sw.ys_collect_category_items(object(),cid,5690,32660)
            self.assertEqual([r["vendor_item_id"] for r in result[3]],['store_0'])
            self.assertIsNone(sw.ys_check_list_item(dict(sample,categoryIds='999'),'store',cid,5690,32660)[0])

    def test_gender(self):
        self.assertFalse(goods.mens_item({'name':'レディース Women'}))
        self.assertTrue(goods.mens_item({'name':'男女兼用'}))
        self.assertTrue(goods.mens_item({'specList':[dict(id=55,valueList=[dict(setId=413)])]}))
        self.assertFalse(goods.mens_item({'name':'メンズ','specList':[dict(id=55,valueList=[dict(setId=999)])]}))

    @patch.object(goods,'brands',return_value={'279':'IL BISONTE'})
    def test_detail(self, _):
        for preset,leaf in goods.PRESET_ITEM.items():
            genres=[2494 if leaf in goods.SHARED else 2495,leaf]
            rec=dict(ys_genre_ids=genres,ys_registered_brand_id='279',ys_mens_item=True)
            self.assertEqual(goods.check_detail(None,preset,rec),('IL BISONTE',None))
            for field in ['', '38074', '901']:
                self.assertIsNone(goods.check_detail(None,preset,dict(rec,ys_registered_brand_id=field))[0])
            if leaf in goods.SHARED:
                self.assertIsNone(goods.check_detail(None,preset,dict(rec,ys_mens_item=False))[0])
