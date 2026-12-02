# -*- coding: utf-8 -*-
"""
在庫管理の再起動（apps/inventory/inventory_restart.py、2026-12-02）のテスト。
DB・プロセス・メール・ウィンドウの起動はすべて差し替える（本番の inventory_loop には触れない）。
実行: python -m unittest apps.tests.test_inventory_restart -v
"""
import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

from apps.inventory import inventory_restart as ir

# 要求の時刻は実行時刻の2時間前にする（固定の日時だと、日がたつと「要求から10時間」のメールが出てテストが失敗する）
T0 = datetime.now().replace(microsecond=0) - timedelta(hours=2)


def iso(dt):
    return dt.isoformat(timespec="seconds")


class DecideTest(unittest.TestCase):
    REQ = {"requested_at": iso(T0), "launches": []}

    def test_no_request(self):
        self.assertEqual(ir.decide(None, {"state": "stopped"}, False, T0)[0], "none")

    def test_running_cycle_waits(self):
        st = {"state": "running", "started_at": iso(T0 - timedelta(hours=3))}
        self.assertEqual(ir.decide(self.REQ, st, True, T0 + timedelta(hours=1))[0], "wait")

    def test_stopped_but_process_exiting_waits(self):
        st = {"state": "stopped", "started_at": iso(T0 - timedelta(hours=3)), "stopped_at": iso(T0 + timedelta(hours=1))}
        self.assertEqual(ir.decide(self.REQ, st, True, T0 + timedelta(hours=1))[0], "wait")

    def test_normal_stop_launches(self):
        st = {"state": "stopped", "started_at": iso(T0 - timedelta(hours=3)), "stopped_at": iso(T0 + timedelta(hours=1))}
        self.assertEqual(ir.decide(self.REQ, st, False, T0 + timedelta(hours=1))[0], "launch")

    def test_not_running_at_request_launches(self):
        self.assertEqual(ir.decide(self.REQ, None, False, T0)[0], "launch")

    def test_started_after_request_is_done(self):
        st = {"state": "running", "pid": 1, "started_at": iso(T0 + timedelta(hours=1))}
        self.assertEqual(ir.decide(self.REQ, st, True, T0 + timedelta(hours=1))[0], "done")

    def test_error_is_not_restarted(self):
        st = {"state": "error", "started_at": iso(T0 - timedelta(hours=3)), "stop_reason": "x"}
        self.assertEqual(ir.decide(self.REQ, st, False, T0 + timedelta(hours=1))[0], "cancel")

    def test_dead_process_is_not_restarted(self):
        st = {"state": "running", "started_at": iso(T0 - timedelta(hours=3))}
        self.assertEqual(ir.decide(self.REQ, st, False, T0 + timedelta(hours=1))[0], "cancel")

    def test_launch_confirm_wait_then_retry_then_giveup(self):
        st = {"state": "stopped", "started_at": iso(T0 - timedelta(hours=3))}
        t1 = T0 + timedelta(hours=1)
        req = {"requested_at": iso(T0), "launches": [iso(t1)]}
        self.assertEqual(ir.decide(req, st, False, t1 + timedelta(minutes=2))[0], "wait")
        self.assertEqual(ir.decide(req, st, False, t1 + timedelta(minutes=10))[0], "launch")
        req["launches"] = [iso(t1)] * ir.MAX_LAUNCH_ATTEMPTS
        self.assertEqual(ir.decide(req, st, False, t1 + timedelta(minutes=30))[0], "giveup")


class HandleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.req_path = Path(self.tmp.name) / "req.json"
        self.patches = [
            mock.patch.object(ir, "REQUEST_PATH", self.req_path),
            mock.patch.object(ir, "launch_inventory_loop", return_value=999),
            mock.patch.object(ir, "_get_stop_flag", return_value=None),
            mock.patch.object(ir, "_set_stop_flag"),
            mock.patch("apps.common.utils.send_mail", return_value=True),
            mock.patch("apps.common.utils.get_sql_server_connection"),
        ]
        self.m = [p.start() for p in self.patches]
        self.launch, self.send_mail = self.m[1], self.m[4]
        self.logger = mock.Mock()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        self.tmp.cleanup()

    def run_handle(self, status, alive, now):
        with mock.patch("apps.inventory.inventory_loop.read_status", return_value=status), \
                mock.patch.object(ir, "_alive", return_value=alive), \
                mock.patch.object(ir, "EXIT_WAIT_SECONDS", 0):
            return ir.handle(self.logger, now)

    def test_no_request_does_nothing(self):
        self.assertIsNone(self.run_handle({"state": "stopped"}, False, T0))
        self.launch.assert_not_called()

    def test_intentional_stop_without_request_is_not_restarted(self):
        # 停止フラグだけの停止（要求ファイルなし）は起動しない
        self.assertIsNone(self.run_handle({"state": "stopped", "stop_reason": "mst.control 日次処理停止"}, False, T0))
        self.launch.assert_not_called()

    def test_full_flow(self):
        ir.write_request({"requested_at": iso(T0), "launches": []})
        old = {"state": "stopped", "started_at": iso(T0 - timedelta(hours=3)), "stopped_at": iso(T0 + timedelta(hours=1))}
        t1 = T0 + timedelta(hours=1)
        # まだ動いている間は起動しない（二重起動の防止）
        self.assertEqual(self.run_handle({"state": "running", "started_at": old["started_at"]}, True, t1), "wait")
        self.launch.assert_not_called()
        # 正常停止を確認して起動
        self.assertEqual(self.run_handle(old, False, t1), "launch")
        self.assertEqual(self.launch.call_count, 1)
        self.assertEqual(len(json.loads(self.req_path.read_text(encoding="utf-8"))["launches"]), 1)
        # 起動直後の監視では二度起動しない
        self.assertEqual(self.run_handle(old, False, datetime.now() + timedelta(minutes=1)), "wait")
        self.assertEqual(self.launch.call_count, 1)
        # 起動の記録が出たら要求を消す
        new = {"state": "running", "pid": 5, "started_at": iso(datetime.now() + timedelta(seconds=5))}
        self.assertEqual(self.run_handle(new, True, datetime.now() + timedelta(minutes=10)), "done")
        self.assertFalse(self.req_path.exists())
        self.send_mail.assert_not_called()   # 正常な再起動ではメールを送らない

    def test_launch_failure_is_notified_once_then_giveup(self):
        ir.write_request({"requested_at": iso(T0), "launches": []})
        st = {"state": "stopped", "started_at": iso(T0 - timedelta(hours=3))}
        self.run_handle(st, False, T0 + timedelta(hours=1))
        self.assertEqual(self.send_mail.call_count, 0)
        later = datetime.now() + timedelta(minutes=10)
        self.assertEqual(self.run_handle(st, False, later), "launch")       # 2回目の起動・失敗のメール
        self.assertEqual(self.send_mail.call_count, 1)
        self.assertIn("失敗", self.send_mail.call_args[0][0])
        self.assertEqual(self.run_handle(st, False, later + timedelta(minutes=10)), "launch")   # 3回目・メールなし
        self.assertEqual(self.send_mail.call_count, 1)
        self.assertEqual(self.run_handle(st, False, later + timedelta(minutes=20)), "giveup")
        self.assertEqual(self.run_handle(st, False, later + timedelta(minutes=30)), "giveup")
        self.assertEqual(self.send_mail.call_count, 2)
        self.assertEqual(self.launch.call_count, ir.MAX_LAUNCH_ATTEMPTS)

    def test_leftover_stop_flag_is_cleared_before_launch(self):
        ir.write_request({"requested_at": iso(T0), "launches": []})
        self.m[2].return_value = 1
        self.run_handle(None, False, T0)
        self.m[3].assert_called_once()
        self.assertIsNone(self.m[3].call_args[0][1])

    def test_stale_request_is_notified_once(self):
        ir.write_request({"requested_at": iso(T0), "launches": []})
        st = {"state": "running", "started_at": iso(T0 - timedelta(hours=3))}
        late = T0 + timedelta(hours=ir.REQUEST_STALE_HOURS + 1)
        self.assertEqual(self.run_handle(st, True, late), "wait")
        self.assertEqual(self.run_handle(st, True, late), "wait")
        self.assertEqual(self.send_mail.call_count, 1)
        self.launch.assert_not_called()


class LoopIntegrationSourceTest(unittest.TestCase):
    def test_loop_skips_stop_mail_and_kicks_monitor_on_request(self):
        src = (Path(__file__).resolve().parents[1] / "inventory" / "inventory_loop.py").read_text(encoding="utf-8")
        i = src.index("restart = inventory_restart.is_requested()")
        j = src.index("send_mail(", i)
        self.assertIn("inventory_restart.kick_monitor()", src[i:j])
        self.assertIn("return 0", src[i:j])


if __name__ == "__main__":
    unittest.main()
