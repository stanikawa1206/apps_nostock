# -*- coding: utf-8 -*-
"""
apps/common/fcc_lookup.py（マスターに無い型番の自動確認）のテスト。
DB・ネットワーク・OpenAI には接続しない（HTTP は偽の関数、requests の実通信・OpenAI は呼ばれたら失敗にする）。
実行: python -m unittest apps.tests.test_fcc_lookup -v
"""
import os
import unittest
from unittest import mock

from apps.common import fcc_id as fcc
from apps.common import fcc_lookup as fl


# ---- 隔離（実通信・本番 DB・API・OpenAI に接続しない。apps/tests/fcc_isolation.py） ----
from apps.tests import fcc_isolation as _iso  # noqa: E402


def setUpModule():
    _iso.start()


def tearDownModule():
    _iso.stop()
    if _iso.blocked():
        raise AssertionError(f"テストが実接続しようとした: {_iso.blocked()}")


class Resp:
    def __init__(self, code, text=""):
        self.status_code = code
        self.text = text


def page(*lines):
    return "<html><body>" + "".join(f"<p>{x}</p>" for x in lines) + "</body></html>"


def record(fcc_id, grantee, model, device, product_code=None, eas=True):
    """
    fccid.io の記録のページの形（2026-12-17 に BCG-A2770・IPH-04714・BBQGB6900 で確かめた表の行）。
    ヘッダ「Grantee Code: … Product Code: …」・概要の表・EAS の許可書の表（Name of Grantee / FCC IDENTIFIER）。
    """
    pc = product_code if product_code is not None else fcc_id.split("-", 1)[-1] if "-" in fcc_id else fcc_id[3:]
    rows = [("FCC ID", fcc_id), ("Grantee Code", fcc_id[:3]), ("Product Code", pc),
            ("Applicant Business", grantee), ("Model", model), ("Device Description", device)]
    html = [f"<h1>FCC ID {fcc_id}</h1><h4>by {grantee}</h4><h5>Grantee Code: {fcc_id[:3]} Product Code: {pc}</h5>",
            "<table>" + "".join(f"<tr><td>{a}</td><td>{b}</td></tr>" for a, b in rows) + "</table>"]
    if eas:
        html.append(f"<table><tr><td>FCC IDENTIFIER: </td><td>{fcc_id}</td></tr>"
                    f"<tr><td><b>Name of Grantee: </b></td><td>{grantee}</td></tr></table>")
    return "<html><body>" + "".join(html) + "</body></html>"


# 実在の記録の欄の値（2026-12-17 fccid.io で確認）
APPLE_A2980 = record("BCG-A2980", "Apple Inc.", "A2980", "Apple Watch")
APPLE_A2770 = record("BCG-A2770", "Apple Inc.", "A2770", "Apple Watch")
GARMIN_04714 = record("IPH-04714", "Garmin International Inc", "04714", "Portable Transceiver")
CASIO_GB6900 = record("BBQGB6900", "Casio Computer Co Ltd", "GB6900", "Bluetooth Watch", product_code="GB6900")
# B の経路のテスト用（架空の記録。Model 欄に商品名の型番がある時の動作）
CASIO_S40W = record("BBQS40W", "Casio Computer Co., Ltd.", "GBD-200, 3482", "Wrist Watch", product_code="S40W")


class FakeHttp:
    def __init__(self, pages=None, default=404):
        self.pages = pages or {}
        self.default = default
        self.urls = []

    def __call__(self, url):
        self.urls.append(url)
        v = self.pages.get(url.rsplit("/", 1)[-1], self.default)
        return v if isinstance(v, Resp) else Resp(v) if isinstance(v, int) else Resp(200, v)


class NoNetworkBase(unittest.TestCase):
    def setUp(self):
        fl.reset_state()
        p1 = mock.patch("requests.sessions.Session.request", side_effect=AssertionError("実通信しようとした"))
        p2 = mock.patch("apps.common.utils.get_openai_client", side_effect=AssertionError("OpenAI を呼ぼうとした"))
        p3 = mock.patch.dict(os.environ, {"FCC_VISION": "0"})
        self.assertTrue(_iso.active(), "隔離が外れている")
        self.real_request = p1.start()
        p2.start()
        p3.start()
        for p in (p1, p2, p3):          # stopall は使わない（モジュールの隔離を外さない）
            self.addCleanup(p.stop)

    def tearDown(self):
        self.real_request.assert_not_called()


class IsolationSelfTest(unittest.TestCase):
    """隔離そのものの確認（接続を試みると必ず例外。記録は確認の後に消す）。"""

    def test_connections_denied(self):
        import socket
        from apps.common import utils
        # 隔離が外れていたら接続を試みずに失敗する。試す先も自分の PC（127.0.0.1）だけ（外部には向けない）
        self.assertTrue(_iso.active(), "隔離が外れている")
        before = len(_iso.blocked())
        with self.assertRaises(_iso.IsolationViolation):
            socket.create_connection(("127.0.0.1", 9), timeout=1)
        s = socket.socket()
        try:
            with self.assertRaises(_iso.IsolationViolation):
                s.connect(("127.0.0.1", 1))
        finally:
            s.close()
        with self.assertRaises(Exception):
            utils.get_sql_server_connection()            # pyodbc.connect が拒否される
        import requests
        with self.assertRaises(_iso.IsolationViolation):
            requests.get("http://127.0.0.1:9/", timeout=1)
        self.assertEqual(os.environ["DB_SERVER"], "127.0.0.1,1")
        self.assertEqual(os.environ["FCC_AUTO_LOOKUP"], "0")
        self.assertIn("pyodbc.connect", _iso.blocked()[before:])
        _iso.truncate(before)     # この確認で記録した分だけ消す（他のテストの記録は残す）

    def test_auto_lookup_flag_default_off(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FCC_AUTO_LOOKUP", None)
            self.assertFalse(fl.enabled())
        with mock.patch.dict(os.environ, {"FCC_AUTO_LOOKUP": "1"}):
            self.assertTrue(fl.enabled())

    def test_publish_passes_researcher_only_when_enabled(self):
        import inspect
        from apps.publish import publish_ebay as pe
        self.assertIn("researcher=fcc_lookup.research if fcc_lookup.enabled() else None",
                      inspect.getsource(pe.heavy_check_detail))


class FetchRecordTest(NoNetworkBase):
    def test_found_and_cached(self):
        http = FakeHttp({"BCG-A2980": APPLE_A2980})
        self.assertEqual(fl.fetch_record("bcg-a2980", http).state, fl.FOUND)
        self.assertEqual(fl.fetch_record("BCG-A2980", http).state, fl.FOUND)
        self.assertEqual(http.urls, ["https://fccid.io/BCG-A2980"])      # 同じ ID は1回だけ

    def test_not_found(self):
        http = FakeHttp()
        self.assertEqual(fl.fetch_record("BCG-A1111", http).state, fl.NOT_FOUND)
        self.assertEqual(fl.fetch_record("XYZ", http).state, fl.NOT_FOUND)   # 書式でなければ取得しない
        self.assertEqual(len(http.urls), 1)
        # 200 でもページに ID が無ければ記録なし
        http2 = FakeHttp({"BCG-A2222": page("Search results")})
        self.assertEqual(fl.fetch_record("BCG-A2222", http2).state, fl.NOT_FOUND)

    def test_403_stops_fetching(self):
        http = FakeHttp({"BCG-A2980": 403})
        self.assertEqual(fl.fetch_record("BCG-A2980", http).state, fl.UNAVAILABLE)
        self.assertEqual(fl.fetch_record("BCG-A2999", http).state, fl.UNAVAILABLE)
        self.assertEqual(len(http.urls), 1)                                  # 403 の後は取得しない（回避しない）

    def test_consecutive_errors_stop(self):
        http = FakeHttp(default=500)
        for i in range(5):
            fl.fetch_record(f"BCG-A30{i}0", http)
        self.assertEqual(len(http.urls), fl.MAX_CONSECUTIVE_ERRORS)

    def test_exception_is_unavailable(self):
        def boom(url):
            raise TimeoutError("timeout")
        self.assertEqual(fl.fetch_record("BCG-A2980", boom).state, fl.UNAVAILABLE)

    def test_record_proves(self):
        rec = fl.fetch_record("BCG-A2980", FakeHttp({"BCG-A2980": APPLE_A2980}))
        self.assertTrue(fl.record_proves(rec, "APPLE", "A2980"))
        self.assertFalse(fl.record_proves(rec, "APPLE", "A298"))             # 単語として一致
        self.assertFalse(fl.record_proves(rec, "GARMIN", "A2980"))           # 申請者が違う
        self.assertFalse(fl.record_proves(rec, "SEIKO", "A2980"))            # 申請者が分からないブランド

    def test_fields_parsed(self):
        f = fl.record_fields(APPLE_A2770)
        self.assertEqual(f["model"], ["A2770"])
        self.assertEqual(f["device"], ["APPLE WATCH"])
        self.assertEqual(f["grantee"], ["APPLE INC."])
        self.assertEqual(f["fcc_id"], ["BCG-A2770"])                         # 概要と EAS の許可書で同じ値は1つ

    def test_product_code_is_not_model(self):
        # Product Code（FCC ID の一部）に A2980 があっても Model 欄が別の型番なら確かめられない
        html = record("BCG-A2980", "Apple Inc.", "A2981", "Apple Watch")
        rec = fl.fetch_record("BCG-A2980", FakeHttp({"BCG-A2980": html}))
        self.assertEqual(rec.state, fl.FOUND)
        self.assertFalse(fl.record_proves(rec, "APPLE", "A2980"))

    def test_apple_non_watch_record(self):
        # Apple の A番号は iPhone 等にもある。機器の説明が腕時計でなければ確かめられない
        html = record("BCG-A2848", "Apple Inc.", "A2848", "Phone")
        rec = fl.fetch_record("BCG-A2848", FakeHttp({"BCG-A2848": html}))
        self.assertFalse(fl.record_proves(rec, "APPLE", "A2848"))

    def test_page_text_only_not_proof(self):
        # 表の欄が無い（本文に語があるだけ）のページは記録として扱わない
        html = page("FCC ID BCG-A2980", "Grantee: Apple Inc.", "Apple Watch", "Model: A2980")
        self.assertEqual(fl.fetch_record("BCG-A2980", FakeHttp({"BCG-A2980": html})).state, fl.NOT_FOUND)

    def test_other_record_page_not_found(self):
        # 取得したページの記録が別の FCC ID（転送先・関連の記録）なら記録なし
        http = FakeHttp({"BCG-A2980": APPLE_A2770})
        self.assertEqual(fl.fetch_record("BCG-A2980", http).state, fl.NOT_FOUND)

    def test_http_300_held_not_error(self):
        # fccid.io は記録が1つに決まらない時 300（2026-12-17 BCG-A2987・BCG-A2848 で確認）。保留で、失敗に数えない
        http = FakeHttp({"BCG-A2987": 300, "BCG-A2848": 300, "BCG-A2984": 300, "BCG-A2770": APPLE_A2770})
        for fid in ("BCG-A2987", "BCG-A2848", "BCG-A2984"):
            self.assertEqual(fl.fetch_record(fid, http).state, fl.NOT_FOUND)
        self.assertEqual(fl.fetch_record("BCG-A2770", http).state, fl.FOUND)   # 止まっていない
        self.assertEqual(len(http.urls), 4)

    def test_real_garmin_record_does_not_prove_a_number(self):
        # 実在の記録の Model 欄は「04714」。A04714 の完全一致は確かめられない
        rec = fl.fetch_record("IPH-04714", FakeHttp({"IPH-04714": GARMIN_04714}))
        self.assertEqual(rec.state, fl.FOUND)
        self.assertFalse(fl.record_proves(rec, "GARMIN", "A04714"))

    def test_real_casio_record_hyphen_mismatch(self):
        # 実在の記録の Model 欄は「GB6900」。商品名の GB-6900 とは完全一致しない（決めない）
        rec = fl.fetch_record("BBQGB6900", FakeHttp({"BBQGB6900": CASIO_GB6900}))
        self.assertEqual(rec.state, fl.FOUND)
        self.assertFalse(fl.record_proves(rec, "CASIO", "GB-6900"))
        self.assertTrue(fl.record_proves(rec, "CASIO", "GB6900"))


class RegisterMasterTest(NoNetworkBase):
    def conn(self, read_value, insert_error=None):
        cur = mock.MagicMock()
        if insert_error:
            def ex(sql, *p):
                if sql.strip().startswith("INSERT"):
                    raise insert_error
            cur.execute.side_effect = ex
        cur.fetchone.return_value = (read_value,) if read_value else None
        c = mock.MagicMock()
        c.cursor.return_value.__enter__.return_value = cur
        return c, cur

    def test_parameterized_insert(self):
        c, cur = self.conn("BCG-A2980")
        self.assertEqual(fl.register_master(c, "APPLE", "A2980", "BCG-A2980", "https://fccid.io/BCG-A2980"),
                         (True, "BCG-A2980"))
        sql, *params = cur.execute.call_args_list[0][0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("UPDLOCK, HOLDLOCK", sql)
        self.assertNotIn("A2980", sql)                                       # 値は SQL 文に埋め込まない
        self.assertEqual(params, ["APPLE", "A2980", "BCG-A2980", "https://fccid.io/BCG-A2980", "APPLE", "A2980"])

    def test_conflict_not_overwritten(self):
        c, cur = self.conn("BCG-OTHER1")
        self.assertEqual(fl.register_master(c, "APPLE", "A2980", "BCG-A2980", "https://x.test/a"),
                         (False, "BCG-OTHER1"))
        self.assertFalse(any("UPDATE" in a[0][0] or "DELETE" in a[0][0] for a in cur.execute.call_args_list))

    def test_parallel_duplicate_key(self):
        c, cur = self.conn("BCG-A2980", insert_error=RuntimeError("Violation of PRIMARY KEY"))
        self.assertEqual(fl.register_master(c, "APPLE", "A2980", "BCG-A2980", "https://x.test/a"), (True, "BCG-A2980"))
        c.rollback.assert_called_once()

    def test_invalid_row_rejected(self):
        c, cur = self.conn("x")
        with self.assertRaises(ValueError):
            fl.register_master(c, "apple", "A2980", "BCG-A2980", "https://x.test/a")
        cur.execute.assert_not_called()


def cands(brand, title, desc=""):
    return fcc.candidate_models(brand, title, desc)


class ResearchTest(NoNetworkBase):
    def run_research(self, brand, title, desc="", pages=None, images=(), vision=None, registered=None):
        http = FakeHttp(pages)
        reg = mock.patch.object(fl, "register_master",
                                side_effect=lambda c, b, m, f, u: (registered in (None, f), registered or f))
        with reg as rm:
            r = fl.research(mock.MagicMock(), cands(brand, title, desc), title, desc, images, "Bluetooth",
                            http_get=http, vision=vision)
        return r, http, rm

    def test_apple_registers_master(self):
        r, http, rm = self.run_research("Apple", "Apple Watch Series 9 45mm", "A2980", {"BCG-A2980": APPLE_A2980})
        self.assertEqual((r.status, r.fcc_id, r.model), (fcc.OK, "BCG-A2980", "A2980"))
        rm.assert_called_once_with(mock.ANY, "APPLE", "A2980", "BCG-A2980", "https://fccid.io/BCG-A2980")
        self.assertIn("マスター登録", r.reason)

    def test_apple_unregistered_real_record(self):
        r, http, rm = self.run_research("Apple", "Apple Watch Series 8 41mm", "型番 A2770", {"BCG-A2770": APPLE_A2770})
        self.assertEqual((r.status, r.fcc_id, r.model), (fcc.OK, "BCG-A2770", "A2770"))
        rm.assert_called_once_with(mock.ANY, "APPLE", "A2770", "BCG-A2770", "https://fccid.io/BCG-A2770")

    def test_apple_ambiguous_300_held(self):
        r, http, rm = self.run_research("Apple", "Apple Watch Ultra 2", "A2987", {"BCG-A2987": 300})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("300", r.reason)
        rm.assert_not_called()

    def test_apple_phone_a_number_held(self):
        r, http, rm = self.run_research("Apple", "Apple Watch", "iPhone A2848 で確認",
                                        {"BCG-A2848": record("BCG-A2848", "Apple Inc.", "A2848", "Phone")})
        self.assertEqual(r.status, fcc.HOLD)
        rm.assert_not_called()

    def test_garmin_route_disabled_no_fetch(self):
        r, http, rm = self.run_research("Garmin", "Forerunner 165 A04714", "", {"IPH-04714": GARMIN_04714})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("経路が無効", r.reason)
        self.assertEqual(http.urls, [])
        rm.assert_not_called()

    def test_garmin_real_record_held_even_if_enabled(self):
        with mock.patch.object(fl, "MASTER_ROUTE_BRANDS", ("APPLE", "GARMIN")):
            r, http, rm = self.run_research("Garmin", "Forerunner 165 A04714", "", {"IPH-04714": GARMIN_04714})
        self.assertEqual(r.status, fcc.HOLD)
        rm.assert_not_called()

    def test_item_route_disabled_no_fetch_no_vision(self):
        vision = mock.MagicMock(return_value=["BBQS40W"])
        r, http, rm = self.run_research("CASIO", "G-SHOCK GBD-200-1JF Bluetooth", "裏蓋 FCC ID: BBQS40W",
                                        {"BBQS40W": CASIO_S40W}, images=["https://example.test/1.jpg"], vision=vision)
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("経路が無効", r.reason)
        self.assertEqual(http.urls, [])
        vision.assert_not_called()

    def test_master_conflict_held(self):
        r, http, rm = self.run_research("Apple", "Apple Watch", "A2980", {"BCG-A2980": APPLE_A2980},
                                        registered="BCG-ZZZZ1")
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("上書きしない", r.reason)

    def test_record_without_model_held(self):
        r, http, rm = self.run_research("Apple", "Apple Watch", "A2980",
                                        {"BCG-A2980": page("FCC ID BCG-A2980", "Apple Inc.", "Model: A2981")})
        self.assertEqual(r.status, fcc.HOLD)
        rm.assert_not_called()

    def test_two_a_numbers_no_fetch(self):
        r, http, rm = self.run_research("Apple", "Apple Watch", "A2980 または A2978", {"BCG-A2980": APPLE_A2980})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertEqual(http.urls, [])

    def test_unavailable_held(self):
        r, http, rm = self.run_research("Apple", "Apple Watch", "A2980", {"BCG-A2980": 403})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("403", r.reason)
        rm.assert_not_called()


class ItemRouteEnabledTest(NoNetworkBase):
    """B の経路（既定は無効）を有効にした時の動作（有効化の判断の材料。本番は ITEM_ROUTE_ENABLED=False）。"""
    run_research = ResearchTest.run_research

    def setUp(self):
        super().setUp()
        p = mock.patch.object(fl, "ITEM_ROUTE_ENABLED", True)
        p.start()
        self.addCleanup(p.stop)

    def test_real_casio_record_hyphen_held(self):
        r, http, rm = self.run_research("CASIO", "G-SHOCK GB-6900AA Bluetooth", "FCC ID: BBQGB6900",
                                        {"BBQGB6900": CASIO_GB6900})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertEqual(http.urls, ["https://fccid.io/BBQGB6900"])

    def test_casio_seller_id_verified_item_only(self):
        r, http, rm = self.run_research("CASIO", "G-SHOCK GBD-200-1JF Bluetooth", "裏蓋 FCC ID: BBQS40W",
                                        {"BBQS40W": CASIO_S40W})
        self.assertEqual((r.status, r.fcc_id, r.model), (fcc.OK, "BBQS40W", "GBD-200"))
        self.assertIn("この商品だけ", r.reason)
        rm.assert_not_called()                                              # ベース型番はマスターに入れない

    def test_casio_seller_id_record_other_model_held(self):
        r, http, rm = self.run_research("CASIO", "G-SHOCK GW-B5600HR-1JF", "FCC ID: BBQS40W", {"BBQS40W": CASIO_S40W})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("明示が無い", r.reason)

    def test_casio_seller_id_not_in_fcc_held(self):
        r, http, rm = self.run_research("CASIO", "G-SHOCK GBD-200 Bluetooth", "FCC ID: BBQS99W")
        self.assertEqual(r.status, fcc.HOLD)
        self.assertEqual(http.urls, ["https://fccid.io/BBQS99W"])

    def test_two_verified_ids_held(self):
        other = record("BBQS41W", "Casio Computer Co., Ltd.", "GBD-200", "Wrist Watch", product_code="S41W")
        r, http, rm = self.run_research("CASIO", "GBD-200 Bluetooth", "FCC ID: BBQS40W / FCC ID: BBQS41W",
                                        {"BBQS40W": CASIO_S40W, "BBQS41W": other})
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("複数", r.reason)

    def test_fetch_limit_per_item(self):
        desc = " ".join(f"FCC ID: BBQS{n}W" for n in range(50, 56))
        r, http, rm = self.run_research("CASIO", "GBD-200 Bluetooth", desc)
        self.assertEqual(len(http.urls), fl.MAX_FETCH_PER_ITEM)

    def test_vision_candidate_verified(self):
        vision = mock.MagicMock(return_value=["BBQS40W"])
        r, http, rm = self.run_research("CASIO", "GBD-200-1JF Bluetooth", "美品", {"BBQS40W": CASIO_S40W},
                                        images=["https://example.test/1.jpg"], vision=vision)
        self.assertEqual((r.status, r.fcc_id), (fcc.OK, "BBQS40W"))
        vision.assert_called_once()
        rm.assert_not_called()

    def test_vision_misread_held(self):
        # AI の読み取り（誤読・推測）だけでは決めない: 記録に商品名の型番が無ければ保留
        vision = mock.MagicMock(return_value=["BBQS10W"])
        r, http, rm = self.run_research("CASIO", "GBD-200 Bluetooth", "",
                                        {"BBQS10W": record("BBQS10W", "Casio Computer", "GBA-900", "Wrist Watch")},
                                        images=["https://example.test/1.jpg"], vision=vision)
        self.assertEqual(r.status, fcc.HOLD)

    def test_vision_off_by_default(self):
        self.assertEqual(fl.vision_fcc_candidates(["https://example.test/1.jpg"]), [])

    def test_unknown_brand_held_no_fetch(self):
        r, http, rm = self.run_research("SEIKO", "SEIKO SBEP001 Bluetooth", "FCC ID: XYZ12345")
        self.assertEqual(r.status, fcc.HOLD)
        self.assertEqual(http.urls, [])


class ResolveWithResearchTest(NoNetworkBase):
    def test_master_hit_no_research(self):
        researcher = mock.MagicMock()
        with mock.patch.object(fcc, "lookup_master", return_value={"A2999": ("BCG-A2999", "https://x.test")}):
            r = fcc.resolve(None, "Apple", "Apple Watch", "A2999", researcher=researcher)
        self.assertEqual(r.fcc_id, "BCG-A2999")
        researcher.assert_not_called()

    def test_partial_hit_no_research(self):
        researcher = mock.MagicMock()
        with mock.patch.object(fcc, "lookup_master", return_value={"GBA-900": ("BBQS10W", "https://x.test")}):
            r = fcc.resolve(None, "CASIO", "GBA-900 GBD-200 Bluetooth", "", researcher=researcher)
        self.assertEqual(r.status, fcc.HOLD)
        researcher.assert_not_called()

    def test_unregistered_researched(self):
        researcher = mock.MagicMock(return_value=fcc.Result(fcc.OK, "auto", "BCG-A2980", "A2980", "https://x", "w"))
        with mock.patch.object(fcc, "lookup_master", return_value={}):
            r = fcc.resolve(None, "Apple", "Apple Watch", "A2980", images=["u"], researcher=researcher)
        self.assertEqual(r.fcc_id, "BCG-A2980")
        researcher.assert_called_once()

    def test_research_hold_keeps_reason(self):
        researcher = mock.MagicMock(return_value=fcc.Result(fcc.HOLD, "自動確認できない x"))
        with mock.patch.object(fcc, "lookup_master", return_value={}):
            r = fcc.resolve(None, "CASIO", "GW-B5600 Bluetooth", "", researcher=researcher)
        self.assertIn("マスター未登録", r.reason)
        self.assertIn("自動確認できない", r.reason)

    def test_research_db_error_fail_closed(self):
        researcher = mock.MagicMock(side_effect=RuntimeError("DB"))
        with mock.patch.object(fcc, "lookup_master", return_value={}):
            r = fcc.resolve(None, "Apple", "Apple Watch", "A2980", researcher=researcher)
        self.assertEqual(r.status, fcc.CHECK_FAILED)

    def test_audit_does_not_research(self):
        import inspect
        from apps.publish import audit_fcc_id_listings as audit
        self.assertNotIn("researcher", inspect.getsource(audit))
        self.assertNotIn("fcc_lookup", inspect.getsource(audit))


if __name__ == "__main__":
    unittest.main()
