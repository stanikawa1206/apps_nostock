"""Offline regression tests for the detail-check snapshot."""
import unittest
from unittest.mock import MagicMock

from apps.publish import publish_ebay as pe


class CardRefresh(unittest.TestCase):
    def detail(self, head, price):
        db = MagicMock()
        item = dict(vendor_name="ラクマ", vendor_item_id="k", price=price,
                    listing_head=head, listing_detail="確認待ち")
        pe.upsert_vendor_item(db, item)
        execute = db.cursor.return_value.__enter__.return_value.execute
        sql, values = execute.call_args.args
        self.assertEqual(sql.count("WHEN src.listing_head IN (N'保留(トレカ確認)'"), 2)
        self.assertEqual(item["listing_detail"], "確認待ち")
        return values[-2]

    def test_snapshot(self):
        self.assertEqual(self.detail(pe.source_checks.HOLD, "12300"), "確認待ち |判定時価格=12300")
        self.assertEqual(self.detail(pe.source_checks.HOLD, None), "確認待ち")

    def test_other_reasons(self):
        for head in ("保留(カメラ種別)", "出品", "古い更新"):
            self.assertEqual(self.detail(head, 12000), "確認待ち")
