from datetime import datetime, timedelta
from pathlib import Path
from unittest import TestCase, mock
import tempfile

from apps.inventory import rakuma_report as rr, inventory_daily_report as rep, daily_ops

NOW = datetime(2027, 1, 1, 8)
A, B = rr.lane.HOSTS


class ReportTest(TestCase):
    def data(self, hours=12, age_a=0, age_b=0, config=(1,0)):
        result = {"rows": [], "alerts": []}
        start = NOW - timedelta(hours=hours)
        rows = [(0, start, "1", NOW-timedelta(minutes=age_a), A, "売り切れ"),
                (1, start, "2", NOW-timedelta(minutes=age_b), B, "販売中"),
                (1, start, "3", None, None, None)]
        rr.describe(result, start, NOW, rows, config, set())
        return result

    def test_midnight_and_closed(self):
        d = self.data()
        self.assertEqual(d["progress"], "66.7%")
        self.assertIn("売り切れ 1", dict(d["rows"])["判定結果"])
        self.assertIn("1商品", dict(d["rows"])["確認後に出品終了"])
        self.assertFalse(d["alerts"])

    def test_stall(self):
        self.assertIn("要確認", self.data(age_a=20)["alerts"][0])
        self.assertIn("重大", self.data(age_a=21, age_b=22)["alerts"][0])
        self.assertFalse(self.data(age_a=21, age_b=22, config=(0,0))["alerts"])

    def test_long(self):
        self.assertIn("要確認", self.data(hours=24)["alerts"][0])
        self.assertIn("重大", self.data(hours=30)["alerts"][0])

    def test_previous(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)/"monitor.log"
            p.write_text(f"2027-01-01 07:50:00 ラクマ専用 開始=2026-12-31 07:00:00 残り=4 端末別=[('{A}', 102, datetime.datetime(2027,1,1))]", encoding="utf8")
            alerts = []
            summary = rr.previous(p, NOW, [(1, NOW-timedelta(days=3), "item", None, None, None)], alerts)
            self.assertIn("102件", summary)
            self.assertIn("前回巡回", alerts[0])

    def test_normal(self):
        for phase, minutes in (("完全 check_remaining",20), ("完全 fetch_active",60)):
            status = dict(state="running", phase=phase, outstanding=1,
                          last_progress_at=(NOW-timedelta(minutes=minutes)).isoformat())
            self.assertTrue(rr.normal_alerts(None,status,NOW,[],True))
            status["outstanding"] = 0
            self.assertFalse(rr.normal_alerts(None,status,NOW,[],True))

    def test_zero_once_and_hidden(self):
        conn = mock.Mock()
        for start, live, prior, expected in ((NOW,0,True,True), (NOW,0,False,False),
                                             (None,0,True,True), (None,50,True,False)):
            conn.cursor().execute().fetchone.return_value = (start,live,50,None,0)
            d = rr.snapshot(conn, None, NOW, {"state":"running"}, [], prior)
            self.assertFalse(d["rows"])
            self.assertEqual(d["zero"], expected)
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(rep,"STATE_PATH",Path(tmp)/"state"):
            rep.save_sent(NOW.date(),NOW,0)
            self.assertIn(NOW.date().isoformat(), rep.load_sent())
            self.assertIn('"rakuma_listed": false',rep.STATE_PATH.read_text(encoding="utf8"))

    def test_split_keeps_real_alerts(self):
        conn = mock.MagicMock()
        cur = conn.cursor.return_value
        def query(sql, *args):
            obj = mock.MagicMock()
            obj.fetchone.return_value = (NOW-timedelta(days=12),) if sql==daily_ops.SQL_STATS_FIRST else (0,)
            obj.fetchall.return_value = []
            if sql==daily_ops.SQL_STATS_DAYS:
                obj.fetchall.return_value = [(NOW.date(), "在庫チェック", vendor, "販売中", "", n, 0, 0)
                                             for vendor,n in [("ラクマ",5),("メルカリ",2)]]
            return obj
        cur.execute.side_effect = query
        with tempfile.TemporaryDirectory() as tmp:
            logs = Path(tmp)/"logs"
            logs.mkdir()
            import json
            outages = {"vendor:ラクマ":{"rakuma403":True}, "other":{"first":"12/31","detail":"別の障害"}}
            (logs/"ops_alerts_state.json").write_text(json.dumps({"outages": outages}),encoding="utf8")
            ops = daily_ops.fetch_ops(conn,NOW.date(),7,Path(tmp),NOW,split=True)
            self.assertEqual(list(ops["outages"]), ["other"])
            self.assertEqual(ops["rstats"]["在庫チェック"], [("販売中",5)])
            self.assertEqual([r["items"] for r in ops["stats"][NOW.date()]["在庫チェック"]], [2])
            self.assertNotIn("ラクマ", ops["vendors"])

    def test_rates(self):
        self.assertEqual(daily_ops._rate(26410,26418), "99.97%")
