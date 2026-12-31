"""手動の隔離結合テスト。専用LocalDBに検証用の空のFetchDevとmst.controlを用意する。"""
import os
from pathlib import Path
import re
import unittest
from unittest.mock import patch
import pyodbc
from apps.inventory import source_methods as sm, source_recovery as recovery


@unittest.skipUnless(os.environ.get("METHODS_LOCALDB_TEST") == "1", "専用LocalDBのみ")
class LocalTest(unittest.TestCase):
    def setUp(self):
        self.db = pyodbc.connect(r"Driver={ODBC Driver 17 for SQL Server};Server=(localdb)\Methods1231;"
                                 "Database=FetchDev;Trusted_Connection=Yes", autocommit=True)
        self.addCleanup(self.db.close)
        self.cur = self.db.cursor()
        self.assertEqual(self.cur.execute("select db_name()").fetchval(), "FetchDev")
        for stmt in re.split(r"(?m)^GO\s*$",Path(sm.__file__).with_name("sql").joinpath(
                "source_methods.sql").read_text(encoding="utf8")):
            if stmt.strip():
                self.cur.execute(stmt)
        self.cur.execute("DELETE FROM trx.fetch_health WHERE control_key='fetch.Y.fetch_active'")
        self.cur.execute("UPDATE mst.control SET param_value=1 WHERE param_key IN "
                         "('fetch.Y.fetch_active','run.fetch.Y.fetch_active')")

    def test_separate(self):
        k = "fetch.Y.fetch_active"
        c = self.cur
        c.execute("exec trx.note_fetch ?,?,1,'HTTP 403','test',1", k, sm.socket.gethostname().lower())
        c.execute("exec mst.set_fetch ?,'method',2,1",k)
        self.assertEqual(sm.search_modes(self.db,sm.ACTIVE)[sm.VENDORS["Y"]],0)
        self.assertEqual(sm.search_modes(self.db,sm.SOLD)[sm.VENDORS["Y"]],1)
        c.execute("exec mst.set_fetch ?,'running',0,1",k)
        for outcome in (False, True):
            c.execute("exec mst.set_fetch ?,'probe',0,0",k)
            c.execute("update trx.fetch_health set probe_after=SYSDATETIME() where control_key=?",k)
            with patch.object(recovery, "verify", return_value=outcome) as verify:
                recovery._last_poll=-1000
                recovery.poll(self.db,None)
                verify.assert_called_once_with(k,1,"test",None)
            r=c.execute("select method_id,running,blocked from mst.fetch_panel where control_key=?",k).fetchone()
            self.assertEqual(tuple(r),(2,0,int(not outcome)))
        c.execute("exec mst.set_fetch ?,'running',1,0",k)
        self.assertEqual(sm.search_modes(self.db,sm.ACTIVE)[sm.VENDORS["Y"]],2)

    def test_hp_detail_release(self):
        key = "fetch.M.heavy_check_detail"
        url = "https://jp.mercari.com/item/m123"
        c = self.cur
        c.execute("delete from trx.fetch_health where control_key=? and host='hp-pc'",key)
        c.execute("exec trx.note_fetch ?,'hp-pc',2,'HTTP 403',?,1",key,url)
        def run():
            recovery._last_poll = -1000
            recovery.poll(self.db, None, local=True)
            return c.execute("select blocked,probe_result from trx.fetch_health where control_key=? and host='hp-pc'",key).fetchone()
        with patch("socket.gethostname",return_value="HP-PC") as host, patch(
                "playwright.sync_api.sync_playwright") as pw, patch(
                "apps.adapters.mercari_item_status.fetch_mercari_api_data") as get:
            self.assertTrue(run()[0])
            c.execute("exec mst.set_fetch ?,'probe',0,0",key)
            self.assertTrue(run()[0])
            pw.assert_not_called()
            host.return_value = "MOUSE"
            c.execute("update trx.fetch_health set probe_after=SYSDATETIME() where control_key=?",key)
            self.assertTrue(run()[0])
            pw.assert_not_called()
            host.return_value = "HP-PC"
            for sku, status, http, expected in [("m123","on_sale",403,True), ("m999","on_sale",200,True),
                                               ("m123","unknown",200,True),("m123","on_sale",200,False)]:
                c.execute("exec mst.set_fetch ?,'probe',0,0",key)
                c.execute("update trx.fetch_health set probe_after=SYSDATETIME() where control_key=?",key)
                get.return_value = ({"result":"OK","data":{"id":sku,"status":status}},http)
                blocked,msg = run()
                self.assertEqual(blocked,expected)
            self.assertIn("HTTP 200",msg)
            self.assertIn("m123",msg)
            self.assertEqual(get.call_count,4)
            self.assertFalse(run()[0])
            self.assertEqual(get.call_count,4)

    def test_connection_is_not_a_release_or_a_job(self):
        k = "fetch.Y.fetch_active"
        c = self.cur
        c.execute("exec mst.set_fetch ?,'running',0,1", k)
        c.execute("exec mst.set_fetch ?,'connect',0,0", k)
        with patch.object(recovery, "sample_url", return_value="mock"), patch.object(
                recovery, "verify", return_value=True) as verify:
            recovery.check_connection(self.db, None)
            recovery.check_connection(self.db, None)
            verify.assert_called_once_with(k, 1, "mock", None)
        row = c.execute("select running,blocked,actual,probe_result from mst.fetch_panel where control_key=?", k).fetchone()
        self.assertEqual(tuple(row[:3]), (0,0,None))
        self.assertIn("商品情報を確認", row[3])

    def test_no_connect_when_blocked(self):
        k = "fetch.Y.fetch_active"
        self.cur.execute("exec trx.note_fetch ?,N'host',1,N'403',N'test',1", k)
        with self.assertRaises(pyodbc.Error):
            self.cur.execute("exec mst.set_fetch ?,'connect',0,0", k)

    def test_monitor_record_not_an_execution(self):
        recovery.show_rakuma_results(self.db, {"販売中検索": (False, "HTTP 403")})
        row = self.cur.execute("""select running,actual,last_error,probe_result from mst.fetch_panel
                              where control_key='fetch.R.fetch_active'""").fetchone()
        self.assertEqual(tuple(row[:3]), (0, None, "HTTP 403"))
        self.assertIn("HTTP 403", row[3])

    def test_auto_id_rejected(self):
        with self.assertRaises(pyodbc.Error):
            self.cur.execute("exec mst.set_fetch 'fetch.M.fetch_active','method',3,1")

    def test_invalid_choice(self):
        with self.assertRaises(pyodbc.Error):
            self.cur.execute("exec mst.set_fetch 'fetch.M.check_remaining','method',1,2")
