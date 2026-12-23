"""take_oneの候補選択をSQL Serverのテーブル変数だけで検証する。"""
import contextlib
import unittest

from apps.publish import publish_ebay as pe


class ScarfPriority(unittest.TestCase):
    def pick(self, items, account="貴文", collectibles=0):
        # 本番SQLから確保前の優先度判定と並べ替えを使用。商品・出品履歴もテストデータだけ。
        sql = pe.TAKE_ONE_SQL
        declarations = sql.split("-- ① 候補の確定")[0]
        selection = sql[sql.index("-- 最小優先度の候補を、"):sql.index("-- ② 1件だけ確保する。")]
        selection = selection.replace("trx.vendor_item v", "@items v").replace("trx.listings l", "@history l")
        seed = """
        DECLARE @items TABLE(vendor_name nvarchar(100), vendor_item_id nvarchar(200),
            vendor_created_at datetime, created_at datetime, num_likes int);
        DECLARE @history TABLE(vendor_name nvarchar(100), vendor_item_id nvarchar(200), account nvarchar(100));
        """
        params = [account]
        for i, (category, priority) in enumerate(items):
            seed += """
            INSERT @all (vendor_name,vendor_item_id,category_group,prio,is_collectibles)
            VALUES (?,?,?,?,?);
            """
            params.extend([str(priority), str(i), category, priority, collectibles])
        seed += "INSERT @items SELECT vendor_name,vendor_item_id,NULL,DATEADD(day,CAST(vendor_item_id AS int),0),0 FROM @all;"
        with contextlib.closing(pe.get_sql_server_connection()) as conn:
            rows = conn.cursor().execute(declarations + seed + selection +
                "SELECT vendor_item_id FROM @cand ORDER BY ord", *params, 10).fetchall()
        return [int(r[0]) for r in rows]

    def test_scarves_before_better_vendor(self):
        self.assertEqual(self.pick([("アクセサリー",0),("スカーフメンズ",1),("スカーフ",2)]), [1])
        self.assertEqual(self.pick([("スカーフ",1),("アクセサリー",1),("スカーフメンズ",1)]), [2,0])

    def test_scarf_vendor_and_fallback(self):
        self.assertEqual(self.pick([("スカーフ",0),("スカーフメンズ",1)]), [0])
        self.assertEqual(self.pick([("アクセサリー",0),("アクセサリー",1)]), [0])
        self.assertEqual(self.pick([("スカーフ",None),("アクセサリー",1)]), [1])

    def test_scope(self):
        items = [("アクセサリー",0),("スカーフ",1)]
        for account in ("貴文③","川島","BUZZ"):
            self.assertEqual(self.pick(items, account), [0])
        self.assertEqual(self.pick([("トレカ",0),("スカーフ",1)], collectibles=1), [0])
        self.assertNotIn("N'スカーフメンズ'", pe.YS_PROBE_SQL.split("-- 最小優先度")[0].split("DECLARE @ys_left")[-1])
