# -*- coding: utf-8 -*-
"""
2026-12-16 端末ごとの YS（Yahoo!ショッピング）の割当のテスト（publish_ebay）。

12/16 は川島の残りの候補（非Collectibles）が YS だけで、川島の担当の VPS 3台は 489 でその日の YS を止めていたため、
60秒待ちを繰り返して数時間ほぼ出品しなかった。一方 YS を処理できる mouse・hp-pc は BUZZ から離れなかった。
  - YS を処理できる端末（mouse・YS を止めていない hp-pc）: 区分の中で YS を先に取る。担当を選ぶときは
    未達の区分に YS の候補があるアカウントを先にする。担当の YS が尽き、他のアカウントに YS があれば移る（SWITCH）。
    どこにも YS が無ければ従来の順番。
  - VPS: R/Y 等を先に取る（YS は最後）。489 の後に区分に YS しか残っていなければ、EMPTY を書かずに担当を解放し（RELEASE）、
    しばらく取り直さずに他のアカウントへ移る。hp-pc の一時停止（5分・1時間後の復旧確認）は従来どおり待つ。
  - 8台の上限・未達の条件・区分の処理枠は従来どおり。

テスト専用DB（test_account_listing_block と同じ nostock_test_blocked。最後に削除）で、本物の TAKE_ONE_SQL・
fetch_next_account_and_lock・pick_next_item・main() を実行する（base 関数は test_take_one_order と同じ代わりの関数）。
489 の停止は一時フォルダに作った本物のフラグファイルで判定させる。本番DB・本番の logs には触れない。

実行: python -m unittest apps.tests.test_ys_account_routing -v
"""

import contextlib
import os
import shutil
import tempfile
import time
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

from apps.common.utils import get_sql_server_connection
from apps.publish import listing_class as lc
from apps.publish import publish_ebay as pe
from apps.tests.test_account_listing_block import _fake_sync_playwright
from apps.tests.test_collectibles_split import NC, PRESET, SplitDbBase
from apps.tests.test_take_one_order import OBJECTS, take_conn

YS = pe.YS_VENDOR_NAME
T0 = datetime(2026, 12, 16, 3, 0, 0)


class RoutingDbBase(SplitDbBase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        with contextlib.closing(get_sql_server_connection()) as c:
            c.autocommit = True
            c.cursor().execute("ALTER DATABASE nostock_test_blocked SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE")
        with contextlib.closing(get_sql_server_connection()) as c:
            cur = c.cursor()
            cur.execute("SELECT DB_NAME()")
            assert cur.fetchone()[0] == "nostock_test_blocked"
            for sql in OBJECTS:
                cur.execute(sql)
            cur.execute("IF OBJECT_ID('mst.control') IS NULL CREATE TABLE mst.control ("
                        "param_key NVARCHAR(200) NOT NULL CONSTRAINT PK_control_parameter PRIMARY KEY, param_value INT NULL)")
            # YS の価格帯を持つアカウントか（SQL_SELECT_YS_ELIGIBLE_ACCOUNTS が読む本番の列だけ）
            cur.execute("IF OBJECT_ID('mst.presets_price_ranges') IS NULL CREATE TABLE mst.presets_price_ranges ("
                        "preset_group NVARCHAR(100), vendor_code VARCHAR(10), delete_flag BIT)")
            c.commit()

    def setUp(self):
        super().setUp()
        self.sql("DELETE FROM trx.test_cand; DELETE FROM mst.presets_price_ranges; DELETE FROM mst.control;")
        self.conn.commit()
        pe._ys_probe_cache.clear()
        self.addCleanup(pe._ys_probe_cache.clear)
        # 489 のフラグは一時フォルダに置く（本番の logs には触れない）
        self.tmp = Path(tempfile.mkdtemp(prefix="ys_route_"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        p = mock.patch.object(pe, "_ys_pause_path", lambda day: self.tmp / f"ys_publish_489_{day.isoformat()}.flag")
        p.start()
        self.addCleanup(p.stop)
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("YS_PUBLISH_VPS", None)
        self.host("testpc")
        self.n = 0

    def host(self, name, vps=False):
        if vps:
            os.environ["YS_PUBLISH_VPS"] = "1"
        else:
            os.environ.pop("YS_PUBLISH_VPS", None)
        p = mock.patch.object(pe.socket, "gethostname", return_value=name)
        p.start()
        self.addCleanup(p.stop)

    def flag_489(self, stop=False):
        """この端末の当日の 489 フラグ（VPS は当日停止。hp-pc は .stop があれば当日停止、無ければ復旧確認待ち）。"""
        path = pe._ys_pause_path(pe.ys.jst_today())
        path.write_text("489")
        if stop:
            path.with_suffix(".stop").write_text("489")

    def cand(self, account, vendor, prio, sku=None, collectibles=False):
        """account の候補（preset_group = account）。新しく足した候補ほど新しい。"""
        self.n += 1
        sku = sku or f"{'ys_' if vendor == YS else ''}{account}-{vendor}-{self.n}"
        c = get_sql_server_connection()
        try:
            cur = c.cursor()
            cur.execute("INSERT INTO trx.vendor_item (vendor_name, vendor_item_id, price, created_at) VALUES (?, ?, 1000, ?)",
                        vendor, sku, T0 + timedelta(minutes=self.n))
            cur.execute("INSERT INTO trx.test_cand (preset_group, vendor_name, vendor_item_id, publish_priority, is_collectibles) "
                        "VALUES (?, ?, ?, ?, ?)", account, vendor, sku, prio, collectibles)
            c.commit()
        finally:
            c.close()
        return sku

    def ys_range(self, *accounts):
        for a in accounts:
            self.sql("INSERT INTO mst.presets_price_ranges (preset_group, vendor_code, delete_flag) VALUES (?, 'YS', 0)", a)
        self.conn.commit()

    def locked(self):
        r = self.sql("SELECT vendor_item_id FROM trx.vendor_item WHERE processing_at IS NOT NULL ORDER BY vendor_item_id")
        out = [x[0] for x in r.fetchall()]
        self.conn.commit()
        return out

    def acct(self, account, post_target=10, post_target_collectibles=0):
        return pe.Account(account=account, preset_group=account, post_target=post_target,
                          post_target_collectibles=post_target_collectibles)


# ============================================================
# TAKE_ONE_SQL の YS の順番
# ============================================================
class TakeOneYsOrderTest(RoutingDbBase):
    def setUp(self):
        super().setUp()
        p = mock.patch("builtins.print")
        p.start()
        self.addCleanup(p.stop)

    def take_all(self, account="川島"):
        conn = take_conn()
        try:
            got = []
            while True:
                row = pe.take_one_vendor_item(conn, account, "w1", account)
                if row is None or isinstance(row, str):
                    return got, row
                got.append((row["vendor_item_id"], row["_ys_left"], row["_other_left"]))
        finally:
            conn.close()

    def seed(self, ys_prio):
        self.r1 = self.cand("川島", "ラクマ", 1)
        self.m1 = self.cand("川島", "メルカリ", 4)
        self.y1 = self.cand("川島", YS, ys_prio)
        self.y2 = self.cand("川島", YS, ys_prio)

    def test_ys_first_on_ys_worker(self):
        # mouse・hp-pc: YS を先（仕入先の優先度より先）。YS の中は従来どおり新しい順。残りの件数は取る前の商品数
        self.host("mouse")
        self.seed(ys_prio=5)
        got, last = self.take_all()
        self.assertEqual([g[0] for g in got], [self.y2, self.y1, self.r1, self.m1])
        self.assertEqual([(g[1], g[2]) for g in got], [(2, 2), (1, 2), (0, 2), (0, 1)])
        self.assertIsNone(last)

    def test_ys_last_on_vps(self):
        # VPS（489 前）: R/Y 等を先に取り、YS は最後（YS の優先度が高くても）
        self.host("vps1", vps=True)
        self.seed(ys_prio=0)
        got, last = self.take_all()
        self.assertEqual([g[0] for g in got], [self.r1, self.m1, self.y2, self.y1])
        self.assertIsNone(last)

    def test_vps_after_489_ys_only_is_paused_not_empty(self):
        # VPS（489 後）: YS を外す。YS しか無ければ枯渇（None）ではなく YS_PAUSED。YS は確保しない
        self.host("vps1", vps=True)
        self.flag_489()
        self.cand("川島", YS, 5)
        self.cand("川島", YS, 5)
        got, last = self.take_all()
        self.assertEqual(got, [])
        self.assertIs(last, pe.TAKE_YS_PAUSED)
        self.assertEqual(self.locked(), [])


# ============================================================
# fetch_next_account_and_lock の prefer／avoid
# ============================================================
class FetchRouteTest(RoutingDbBase):
    PC = "testpc"

    def setUp(self):
        super().setUp()
        for a in ("BUZZ", "川島", "貴文"):
            self.add_account(a, post_target=10)
        self.add_pc(self.PC)

    def fetch(self, **kw):
        a = pe.fetch_next_account_and_lock(self.conn, self.PC, **kw)
        return a.account if a else None

    def test_default_order_unchanged(self):
        self.assertEqual(self.fetch(), "BUZZ")
        self.assertEqual(self.fetch(prefer=None, avoid=()), "BUZZ")

    def test_prefer_first(self):
        self.assertEqual(self.fetch(prefer={"貴文": 0}), "貴文")
        self.assertEqual(self.fetch(prefer={"川島": 0}), "川島")
        # 順位が同じなら従来どおり（稼働中の台数 → アカウント名。名前の順は DB の照合順序）
        base = self.fetch(avoid=["BUZZ"])
        self.assertEqual(self.fetch(prefer={"貴文": 0, "川島": 0}), base)
        self.add_pc("other", base)  # 稼働中の台数が少ない方が先
        self.assertEqual(self.fetch(prefer={"貴文": 0, "川島": 0}), ({"貴文", "川島"} - {base}).pop())

    def test_avoid(self):
        self.assertIn(self.fetch(avoid=["BUZZ"]), ("川島", "貴文"))
        self.assertEqual(self.fetch(avoid=["BUZZ", "貴文"]), "川島")
        self.assertEqual(self.fetch(prefer={"川島": 0}, avoid=["川島"]), "BUZZ")  # 取り直さない方が順位より先
        self.assertIsNone(self.fetch(avoid=["BUZZ", "川島", "貴文"]))
        r = self.sql("SELECT account FROM mst.execute_pcs WHERE execute_pc = ?", self.PC).fetchone()
        self.conn.commit()
        self.assertIsNone(r[0])  # 割当なしのときは従来どおり担当を消す

    def test_cap_and_open_classes_still_apply(self):
        # 8台に達したアカウントは順位0でも取らない。目標に達した（DONE の）アカウントも取らない
        for i in range(pe.MAX_PARALLEL_PC):
            self.add_pc(f"other{i}", "貴文")
        self.sql("UPDATE mst.ebay_accounts SET close_reason = 'DONE' WHERE account = N'川島'")
        self.conn.commit()
        self.assertEqual(self.fetch(prefer={"貴文": 0, "川島": 0}), "BUZZ")


# ============================================================
# pick_next_item の RELEASE／SWITCH（本物の take_one）
# ============================================================
class PickRouteTest(RoutingDbBase):
    def setUp(self):
        super().setUp()
        for p in (mock.patch("builtins.print"),
                  mock.patch.object(pe, "take_one_vendor_item", wraps=pe.take_one_vendor_item)):
            self.take = p.start()
            self.addCleanup(p.stop)
        self.pconn = take_conn()
        self.addCleanup(self.pconn.close)

    def pick(self, account, paused, state):
        kind, row, x = pe.pick_next_item(self.pconn, self.acct(account), pe.get_processing_by(), paused, state=state)
        if kind == "ROW":
            lc.release_class_slot(self.pconn, x)
        return kind, row, x

    def test_kawashima_vps_489_ys_only_releases_without_empty(self):
        # 12/16 の川島: VPS が 489 で当日 YS を止めた後、非Collectibles の候補が YS だけ
        self.add_account("川島", post_target=500)
        self.host("vps1", vps=True)
        self.flag_489()
        for _ in range(3):
            self.cand("川島", YS, 5)
        paused, state = {}, {}
        kind, _, reason = self.pick("川島", paused, state)
        self.assertEqual(kind, "RELEASE")
        self.assertIn("YS", reason)
        self.assertEqual(self.cls_state("川島"), (None, "DONE"))  # EMPTY にしない（他の端末が YS を出品する）
        self.assertEqual(self.locked(), [])                        # YS は確保しない
        # 続けて呼んでも取り直さずに RELEASE（同じ担当で待ち続けない）
        self.assertEqual(self.pick("川島", paused, state)[0], "RELEASE")
        self.assertEqual(self.take.call_count, 1)

    def test_vps_489_mixed_takes_other_vendor(self):
        self.add_account("川島", post_target=500)
        self.host("vps1", vps=True)
        self.flag_489()
        self.cand("川島", YS, 5)
        m = self.cand("川島", "メルカリ", 4)
        kind, row, _ = self.pick("川島", {}, {})
        self.assertEqual((kind, row["vendor_item_id"]), ("ROW", m))

    def test_hp_pc_temporary_pause_still_waits(self):
        # hp-pc の 489 直後（5分・1時間後の復旧確認を待つ間）は従来どおり待つ（担当を手放さない・EMPTY にしない）
        self.add_account("川島", post_target=500)
        self.host("hp-pc")
        self.flag_489()
        self.cand("川島", YS, 5)
        kind, _, wait = self.pick("川島", {}, {})
        self.assertEqual(kind, "WAIT")
        self.assertGreater(wait, 0)
        self.assertEqual(self.cls_state("川島"), (None, "DONE"))

    def test_hp_pc_stop_releases(self):
        # hp-pc の復旧後の再 489（.stop = 当日停止）は VPS と同じく解放する
        self.add_account("川島", post_target=500)
        self.host("hp-pc")
        self.flag_489(stop=True)
        self.cand("川島", YS, 5)
        self.assertEqual(self.pick("川島", {}, {})[0], "RELEASE")
        self.assertEqual(self.cls_state("川島"), (None, "DONE"))

    def test_mouse_ignores_489_and_takes_ys(self):
        self.add_account("川島", post_target=500)
        self.host("mouse")
        self.flag_489()
        y = self.cand("川島", YS, 5)
        kind, row, _ = self.pick("川島", {}, {})
        self.assertEqual((kind, row["vendor_item_id"]), ("ROW", y))

    def test_mouse_switches_when_own_ys_runs_out(self):
        # 担当（BUZZ）の YS が尽き、川島に YS がある → 取った YS 以外の候補は手放して SWITCH
        for a in ("BUZZ", "川島"):
            self.add_account(a, post_target=500)
        self.ys_range("BUZZ", "川島")
        self.host("mouse")
        yb = self.cand("BUZZ", YS, 5)
        self.cand("BUZZ", "メルカリ", 4)
        self.cand("川島", YS, 5)
        state = {}
        kind, row, _ = self.pick("BUZZ", {}, state)
        self.assertEqual((kind, row["vendor_item_id"]), ("ROW", yb))   # 自分の YS はまだ出品する
        self.assertEqual(self.locked(), [yb])
        kind, _, reason = self.pick("BUZZ", {}, state)
        self.assertEqual(kind, "SWITCH")
        self.assertIn("川島", reason)
        self.assertEqual(self.locked(), [yb])                          # メルカリの候補は手放した
        self.assertEqual(self.cls_state("BUZZ"), (None, "DONE"))       # 区分は終えない

    def test_no_switch_to_avoided_account_after_day_change(self):
        # hp-pc が当日停止（.stop）中に川島を解放（取り直さない）→ 日付が替わり YS を処理できるようになった。
        # 川島に YS が残っていても、取り直さない間は移り先にしない（fetch でも取らないので、切り替えを空回りしない）
        for a in ("BUZZ", "川島"):
            self.add_account(a, post_target=500)
        self.ys_range("BUZZ", "川島")
        self.host("hp-pc")
        m = self.cand("BUZZ", "メルカリ", 4)
        self.cand("川島", YS, 5)
        kind, row, _ = self.pick("BUZZ", {}, {"avoid": {"川島"}})
        self.assertEqual((kind, row["vendor_item_id"]), ("ROW", m))
        # 取り直さない期限が切れた後（avoid に無い）は従来どおり移る
        self.sql("UPDATE trx.vendor_item SET processing_by = NULL, processing_at = NULL")
        self.conn.commit()
        self.assertEqual(self.pick("BUZZ", {}, {"avoid": set()})[0], "SWITCH")

    def test_mouse_stays_when_no_ys_elsewhere(self):
        for a in ("BUZZ", "川島"):
            self.add_account(a, post_target=500)
        self.ys_range("BUZZ", "川島")
        self.host("mouse")
        m = self.cand("BUZZ", "メルカリ", 4)
        self.cand("川島", "メルカリ", 4)
        kind, row, _ = self.pick("BUZZ", {}, {})
        self.assertEqual((kind, row["vendor_item_id"]), ("ROW", m))


# ============================================================
# account_route（担当を選ぶ前の順位）
# ============================================================
class AccountRouteTest(RoutingDbBase):
    PC = "mouse"

    def setUp(self):
        super().setUp()
        p = mock.patch("builtins.print")
        p.start()
        self.addCleanup(p.stop)
        for a in ("BUZZ", "川島", "貴文"):
            self.add_account(a, post_target=500)
        self.ys_range("BUZZ", "川島", "貴文")
        self.add_pc(self.PC)

    def test_ys_worker_prefers_accounts_with_ys(self):
        self.host("mouse")
        self.cand("BUZZ", "メルカリ", 4)
        self.cand("川島", YS, 5)
        mode, prefer, avoid = pe.account_route(self.PC, {})
        self.assertEqual((mode, prefer, avoid), ("ys", {"川島": 0}, []))
        a = pe.fetch_next_account_and_lock(self.conn, self.PC, prefer=prefer, avoid=avoid)
        self.assertEqual(a.account, "川島")

    def test_no_ys_anywhere_uses_existing_order_and_rechecks_new_ys(self):
        self.host("mouse")
        self.cand("BUZZ", "メルカリ", 4)
        self.assertEqual(pe.account_route(self.PC, {}), ("ys", None, []))
        # 途中で YS が増えた: 確認結果の使い回しの期限（YS_PROBE_TTL_SEC）の後に数え直して優先する
        self.cand("貴文", YS, 5)
        self.assertEqual(pe.account_route(self.PC, {})[1], None)  # 期限内は使い回す（DB の負荷を抑える）
        with mock.patch.object(pe, "YS_PROBE_TTL_SEC", 0):
            self.assertEqual(pe.account_route(self.PC, {})[1], {"貴文": 0})

    def test_ys_in_done_class_or_full_account_is_not_preferred(self):
        self.host("mouse")
        self.cand("川島", YS, 5)
        self.sql("UPDATE mst.ebay_accounts SET close_reason = 'DONE' WHERE account = N'川島'")
        self.conn.commit()
        self.assertIsNone(pe.account_route(self.PC, {})[1])
        self.sql("UPDATE mst.ebay_accounts SET close_reason = NULL WHERE account = N'川島'")
        self.conn.commit()
        for i in range(pe.MAX_PARALLEL_PC):
            self.add_pc(f"other{i}", "川島")
        pe._ys_probe_cache.clear()
        self.assertIsNone(pe.account_route(self.PC, {})[1])

    def test_vps_and_paused_worker_keep_existing_order_without_probe(self):
        self.host("vps1", vps=True)
        self.cand("川島", YS, 5)
        with mock.patch.object(pe, "ys_accounts_with_candidates") as probe:
            self.assertEqual(pe.account_route("vps1", {}), ("other", None, []))
            probe.assert_not_called()

    def test_avoid_expires(self):
        self.host("vps1", vps=True)
        now = time.time()
        avoid_until = {"川島": now + 10, "BUZZ": now - 1}
        self.assertEqual(pe.account_route("vps1", avoid_until, now=now)[2], ["川島"])
        self.assertEqual(avoid_until, {"川島": now + 10})

    def test_probe_failure_falls_back(self):
        self.host("mouse")
        self.cand("川島", YS, 5)
        with mock.patch.object(pe, "get_sql_server_connection", side_effect=RuntimeError("db down")):
            self.assertEqual(pe.account_route(self.PC, {}), ("ys", None, []))


# ============================================================
# main()（1 worker 分。本物の take_one・割当。商品の確認と eBay への出品だけ置き換え）
# ============================================================
class MainRouteTest(RoutingDbBase):
    def run_main(self, pc):
        calls = {"post": []}

        def _heavy_check(conn, page, url, sku, *a, **k):
            return ({"sku": sku}, None, 0, None, None)

        def _post(**kw):
            sku = kw["heavy"]["sku"]
            cls = lc.class_of(kw["is_collectibles"])
            calls["post"].append((kw["acct"], sku))
            self.add_class_listing(kw["acct"], cls, sku=f"{sku}-done")
            kw["acct_success"][kw["acct"]] += 1
            return (kw["acct_targets"], kw["acct_success"], kw["total_listings"], False, 0,
                    0, "NORMAL", 0, None, False)

        printed = []
        patches = [
            mock.patch.object(pe, "set_exit_report"),
            mock.patch.object(pe, "set_exit_context"),
            mock.patch.object(pe, "start_watchdog", return_value=mock.Mock()),
            mock.patch.object(pe.boto3, "client"),
            mock.patch.object(pe, "fetch_active_presets", return_value=[]),
            mock.patch.object(pe, "sync_playwright", _fake_sync_playwright),
            mock.patch.object(pe, "playwright_driver_monitor", contextlib.nullcontext),
            mock.patch.object(pe, "retry_pending_orphan_republishes"),
            mock.patch.object(pe, "heavy_check_detail", side_effect=_heavy_check),
            mock.patch.object(pe, "post_to_ebay", side_effect=_post),
            mock.patch("builtins.print", side_effect=lambda *a, **k: printed.append(" ".join(map(str, a)))),
        ]
        t0 = time.time()
        with contextlib.ExitStack() as st:
            for p in patches:
                st.enter_context(p)
            take = st.enter_context(mock.patch.object(pe, "take_one_vendor_item", wraps=pe.take_one_vendor_item))
            with self.assertRaises(SystemExit) as cm:
                pe.main()
        self.assertEqual(cm.exception.code, 10)        # 正常終了（無限待ちしない）
        self.assertLess(time.time() - t0, 60)          # YS 停止の 60秒待ちを繰り返さない
        calls["take"] = [(c.args[3], c.kwargs.get("is_collectibles")) for c in take.call_args_list]
        calls["printed"] = printed
        return calls

    def test_kawashima_case_vps_489_moves_to_other_account(self):
        # 12/16 の再現: 川島（非Collectibles の候補は YS だけ）を VPS 3台が担当し、3台とも 489 で当日 YS 停止。
        # 修正前は vps1 が川島で 60秒待ちを繰り返した。修正後は川島を EMPTY にせず解放し、貴文を出品して終わる
        self.host("vps1", vps=True)
        self.flag_489()
        self.add_account("川島", post_target=500)
        self.add_account("貴文", post_target=2)
        self.add_pc("vps1", "川島")
        # 川島を先に割り当てさせる（他の稼働中: 川島 2台・貴文 3台）
        for pc, a in (("vps2", "川島"), ("vps3", "川島"), ("vps4", "貴文"), ("vps5", "貴文"), ("vps6", "貴文")):
            self.add_pc(pc, a)
        ys_skus = [self.cand("川島", YS, 5) for _ in range(3)]
        m = [self.cand("貴文", "メルカリ", 4) for _ in range(2)]
        calls = self.run_main("vps1")
        self.assertEqual(calls["post"], [("貴文", m[1]), ("貴文", m[0])])
        self.assertEqual(calls["take"][0], ("川島", False))                                 # 最初は川島を担当した
        self.assertEqual([t for t in calls["take"] if t[0] == "川島"], [("川島", False)])  # 川島で取り直さない
        self.assertEqual(self.cls_state("川島"), (None, "DONE"))     # EMPTY にしない
        self.assertEqual(self.cls_state("貴文"), ("DONE", "DONE"))
        self.assertFalse(set(ys_skus) & set(self.locked()))          # 川島の YS は確保したままにしない
        rows = dict(self.sql("SELECT execute_pc, account FROM mst.execute_pcs").fetchall())
        self.conn.commit()
        self.assertIsNone(rows["vps1"])                               # 担当を解放した
        self.assertEqual(rows["vps2"], "川島")                        # 他の端末の担当は変えない
        log = "\n".join(calls["printed"])
        self.assertIn("RELEASE", log)                                  # 切り替えの理由がログに残る
        self.assertIn("取り直さない=['川島']", log)

    def test_mouse_prefers_ys_then_switches_then_existing_order(self):
        # mouse: YS のある川島を先に（BUZZ より名前が後でも）。BUZZ の YS が尽きたら川島へ移り、
        # どこにも YS が無くなったら従来の順番で BUZZ の残りを出品する
        self.host("mouse")
        self.add_account("BUZZ", post_target=3)
        self.add_account("川島", post_target=2)
        self.ys_range("BUZZ", "川島")
        self.add_pc("mouse")
        yb = self.cand("BUZZ", YS, 5)
        mb = [self.cand("BUZZ", "メルカリ", 4) for _ in range(3)]
        yk = [self.cand("川島", YS, 5) for _ in range(2)]
        calls = self.run_main("mouse")
        # 最初は両方に YS がある → 従来の順（BUZZ）。BUZZ の YS が尽きたら川島（YS）へ SWITCH。その後 BUZZ のメルカリ
        self.assertEqual(calls["post"], [("BUZZ", yb), ("川島", yk[1]), ("川島", yk[0]), ("BUZZ", mb[2]), ("BUZZ", mb[1])])
        self.assertEqual(self.cls_state("BUZZ"), ("DONE", "DONE"))
        self.assertEqual(self.cls_state("川島"), ("DONE", "DONE"))
        self.assertIn("SWITCH", "\n".join(calls["printed"]))
        # SWITCH で手放した候補は後で出品され、出品しなかった候補（mb[0]）は確保したままにならない
        self.assertEqual(sorted(self.locked()), sorted(s for _, s in calls["post"]))

    def test_mouse_goes_to_ys_account_first(self):
        self.host("mouse")
        self.add_account("BUZZ", post_target=1)
        self.add_account("川島", post_target=1)
        self.ys_range("BUZZ", "川島")
        self.add_pc("mouse")
        mb = self.cand("BUZZ", "メルカリ", 4)
        yk = self.cand("川島", YS, 5)
        calls = self.run_main("mouse")
        self.assertEqual(calls["post"], [("川島", yk), ("BUZZ", mb)])


if __name__ == "__main__":
    unittest.main()
