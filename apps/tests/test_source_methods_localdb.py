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

    def test_invalid_choice(self):
        with self.assertRaises(pyodbc.Error):
            self.cur.execute("exec mst.set_fetch 'fetch.M.check_remaining','method',1,2")
