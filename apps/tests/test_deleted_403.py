"""メルカリの削除済み403。外部接続なし。"""
import unittest
from unittest.mock import MagicMock,patch
from apps.adapters import mercari_item_status as m
from apps.inventory import source_methods as sm
from apps.inventory import source_recovery as recovery


class Deleted403(unittest.TestCase):
    def setUp(self):
        self.url = 'https://jp.mercari.com/item/m123'
        self.r = MagicMock(status=403, headers={'content-type':'application/json'})
        self.r.url = 'https://api.mercari.jp/items/get?id=m123'
        self.body = dict(result='error', errors=[dict(code='InvisibleItemException',
                                                 message='該当する商品は削除されています。')])
        self.r.json.return_value = self.body
        self.page = MagicMock()
        self.page.goto.side_effect = self.navigate
        self.http = 200
        self.events = [self.r]
        p = patch.object(sm, "observe")
        self.observe = p.start()
        self.addCleanup(p.stop)

    def navigate(self, *args, **kwargs):
        for r in self.events:
            self.page.on.call_args.args[1](r)
        return MagicMock(status=self.http)

    def test_exact_deletion(self):
        data, status = m.fetch_mercari_api_data(self.page, self.url)
        self.assertEqual((status, m._parse_status_from_res(data)), (403, ("削除", None)))
        self.observe.assert_not_called()

    def test_malformed_or_other_error_stops(self):
        for obj in (None, {}, [], dict(self.body, data={'id':'m456'}),
                    dict(self.body, result='OK'), dict(self.body, errors=[{}]),
                    dict(self.body, errors=self.body['errors']+[{'code':'denied'}]),
                    dict(self.body, errors=[{'code':'InvisibleItemException','message':'unauthorized'}])):
            self.r.json.return_value = obj
            with self.assertRaises(PermissionError):
                m.fetch_mercari_api_data(self.page,self.url)
            self.observe.assert_called_with(403,self.url)
        self.r.json.side_effect = ValueError()
        with self.assertRaises(PermissionError):
            m.fetch_mercari_api_data(self.page,self.url)

    def test_wrong_target(self):
        for suffix in ('m456','m123&id=m456','m1234'):
            self.r.url='https://api.mercari.jp/items/get?id='+suffix
            with self.assertRaises(PermissionError):
                m.fetch_mercari_api_data(self.page,self.url)
        self.r.url='https://other.example/items/get?id=m123'
        with self.assertRaises(PermissionError):
            m.fetch_mercari_api_data(self.page,self.url)

    def test_page_block_or_retry(self):
        self.http=403
        with self.assertRaises(PermissionError):
            m.fetch_mercari_api_data(self.page,self.url)
        self.http=200
        self.r.headers['retry-after']='300'
        with self.assertRaises(PermissionError):
            m.fetch_mercari_api_data(self.page,self.url)

    def test_other_status(self):
        for code in (401,429):
            self.r.status=code
            with self.assertRaises(PermissionError):
                m.fetch_mercari_api_data(self.page,self.url)
            self.observe.assert_called_with(code,self.url)

    def test_html_403_still_blocks(self):
        self.r.headers = {"content-type": "text/html"}
        with self.assertRaises(PermissionError):
            m.fetch_mercari_api_data(self.page, self.url)
        self.observe.assert_called_once_with(403, self.url)

    def test_shops(self):
        self.r.url="https://api.mercari.jp/v1/marketplaces/shops/products/123"
        with self.assertRaises(PermissionError):
            m.fetch_shops_api_data(self.page,"https://jp.mercari.com/shops/product/123")

    def test_recovery_does_not_unblock_on_deleted(self):
        pw=MagicMock()
        pw.chromium.launch.return_value.new_page.return_value=self.page
        self.assertFalse(recovery.verify("fetch.M.heavy_check_detail",2,self.url,pw))

    def test_stock_ends_deleted_item(self):
        import sys
        with patch.object(sys,"stdout",sys.stdout), patch.object(sys,"stderr",sys.stderr):
            from apps.inventory import check_remaining_ebay as stock
        for manual in (False, True):
            row=dict(has_preset=True,vendor_name='メルカリ',vendor_item_id='m123',account='test',listing_id='123',manual_hold=manual)
            self.page.goto.reset_mock()
            with patch.object(stock,'handle_listing_delete') as delete, patch.object(
                    stock,'handle_listing_price_update') as price, patch.object(
                    stock,'update_vendor_item_price_and_status') as update, patch.object(
                    stock.ops_stats,'issue') as issue, patch.object(stock.ops_stats,'count'):
                stock.process_status_and_sync(MagicMock(),self.page,None,row,'test')
                delete.assert_called_once_with(unittest.mock.ANY, 'm123', 'メルカリ', '削除')
                price.assert_not_called()
                issue.assert_not_called()
                self.assertEqual(update.call_args.args[-1],'削除')
                self.assertEqual(self.page.goto.call_count,1)
