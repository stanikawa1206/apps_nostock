"""Yahoo!の販売期間終了と単一SKU再取得。API・DB接続なし。"""
import unittest
from copy import deepcopy
from apps.tests import test_ys_link_variants as fixture

cr, check, item, page = fixture.cr, fixture.check, fixture.item, fixture.page


def single():
    it = item()
    it["delivery"]["messageText"] = "最短明日お届け"
    it["individualItemOptionList"] = [{"name": "色", "choiceList": [
        {"name": "黒", "charge": None, "isSelectable": True}]}]
    it["skuIdList"] = [{"a": [{"choiceName": "黒"}]}]
    it["individualItemList"] = [{"skuId": "a", "needsReload": True, "isPreOrder": False, "price": None,
        "stock": {"isAvailable": True, "quantity": 7, "isReserveOverdraft": False},
        "delivery": deepcopy(it["delivery"]), "optionList": [{"name": "色", "choiceName": "黒"}]}]
    return it


class PeriodSkuTest(unittest.TestCase):
    run_sync = fixture.LinkVariantFlowTest.run_sync

    def test_period_end_only_after_second_confirmation(self):
        expired = item(isOnSale=False, isAfterSalePeriod=True, isBeforeSalePeriod=False, salePeriodEnd=1700000000)
        calls, cur = self.run_sync(pages=[page(expired)])
        calls.delete.assert_not_called()
        calls.update.assert_not_called()
        self.assertEqual(cur.execute.call_args.args[1][0], cr.YS_WAIT_PERIOD)
        self.assertIn(cr.YS_WAIT_PERIOD, cr.RETRY_MARKS_SQL)
        calls, _ = self.run_sync(pages=[page(expired)], retry_reason=cr.YS_WAIT_PERIOD)
        calls.delete.assert_called_once()
        self.assertEqual(calls.delete.call_args.args[-1], "販売期間終了")
        for second in (item(), dict(expired, salePeriodEnd=None), dict(expired, isOnSale=True),
                       dict(expired, salePeriodEnd=4102444800), dict(expired, isBeforeSalePeriod=True)):
            calls, _ = self.run_sync(pages=[page(second)], retry_reason=cr.YS_WAIT_PERIOD)
            calls.delete.assert_not_called()
        calls, _ = self.run_sync(pages=[page(expired)], retry_reason=cr.YS_WAIT_LINKV)
        calls.delete.assert_not_called()

    def test_single_reloaded(self):
        self.assertEqual(check([page(single()), page(single())])[0], ("販売中", 14630))

    def test_changed_or_incomplete_reload(self):
        for change in (lambda i: i.update(applicablePrice=99), lambda i: i.update(isOnSale=False),
                       lambda i: i.update(skuIdList=[]), lambda i: i.update(individualItemList=[]),
                       lambda i: i["individualItemList"][0]["stock"].update(quantity=0),
                       lambda i: i["individualItemList"][0].update(price=50),
                       lambda i: i["individualItemList"][0]["delivery"].update(isBackOrder=True),
                       lambda i: i["individualItemOptionList"][0]["choiceList"][0].update(charge=100)):
            other = single()
            change(other)
            self.assertEqual(check([page(single()), page(other)])[0], ("判定不可", None))
        for bad in (fixture.Resp(500), page(single(), seller="other")):
            self.assertEqual(check([page(single()), bad])[0], ("判定不可", None))
