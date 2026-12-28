"""YS収集と中古出品の境界。DB・HTTP接続なし。"""
import unittest
from types import SimpleNamespace as Row
from unittest.mock import patch

from apps.common import yahoo_shopping as ys, ys_mens_goods as goods
from apps.inventory import daily_check, fetch_active_ebay
from apps.publish import publish_ebay as pe


class UsedOnly(unittest.TestCase):
    def test_detail_requires_used(self):
        for condition in (None, 0, 1, 2, 3, 4, 5, 6):
            rec = dict(item_condition_id=condition, ys_shipping_type="InStock",
                       ys_postage_free=True, ys_lead_days=3)
            self.assertEqual(pe.ys_listing_ng_reason(rec, None) is None, condition in (2, 3, 4))

    def test_only_watches_use_category(self):
        for group in ("腕時計", "財布", "小型ショルダー", "スカーフ", "スカーフメンズ", "財布メンズ", "アクセサリー", "アクセサリーメンズ", goods.GROUP):
            p = dict(category_group=group, is_active=True, brand_id=0, default_brand_en="")
            b = dict(p, brand_id=744, default_brand_en="Coach")
            self.assertEqual(bool(fetch_active_ebay.ys_search_options(p)), group == "腕時計")
            self.assertEqual(bool(fetch_active_ebay.ys_search_options(b)), group != "腕時計")
            for preset in (p, b):
                self.assertIsNone(fetch_active_ebay.ys_search_options(dict(preset, is_active=False)))

    def test_unregistered(self):
        self.assertIsNotNone(ys.brand_mismatch({"brandId": 744, "isNoRegisterBrand": True}, 744))

    @patch.object(goods, "brands", return_value={"744": "Coach"})
    def test_leather_brand_prefix(self, _):
        for preset, leaf in goods.PRESET_ITEM.items():
            for suffix in ("", "#744"):
                item = dict(ys_genre_ids=[2495, leaf], ys_mens_item=True, ys_registered_brand_id="744")
                self.assertEqual(goods.check_detail(None, "コーチ"+preset+suffix, item), ("Coach", None))

    def test_wallet_source_for_leather_and_exclusions(self):
        y = "Yahoo!ショッピング"
        src = dict(
            vendors=[Row(vendor_name=y, vendor_group=y, vendor_code="YS")],
            categories=[Row(category_id=70810, category_name_ja="キーケース", department="Men",
                            type_ebay="Key Case", category_id_ebay=2996, vendor_group=y, brand_id=0)],
            cgc_rows=[Row(category_id=70810, vendor_group=y, category_group=goods.GROUP, is_brand_dependent=0)],
            category_groups=[Row(category_group=goods.GROUP, mode="GA")],
            price_ranges=[Row(category_group=goods.GROUP, vendor_code="YS")],
            brands=[Row(brand_id=i, brand_name_ja=str(i), default_brand_en=str(i),
                        is_active=True, is_publish_blocked=i == 2) for i in range(1,6)],
            bcg_rows=[Row(brand_id=i, category_group="財布メンズ") for i in range(1,6)],
            bcgv_rows=[Row(brand_id=3, category_group="財布メンズ", vendor_name="ラクマ")],
            vbm_rows=[Row(brand_id=i, vendor_name=y, vendor_brand_id=v, is_primary=True)
                      for i, v in enumerate([744, 588, 913, 38074], 1)])
        rows = daily_check.generate_preset_rows(src)
        self.assertEqual([(r["preset"],r["brand_id"]) for r in rows], [("1キーケースmenYS",744)])
        src["vbm_rows"] = []
        self.assertEqual(daily_check.generate_preset_rows(src), [])
