# -*- coding: utf-8 -*-
"""apps/common/fcc_id.py・FCC ID マスターの初期データ・適用スクリプト・監査ツールの単体テスト（DB に接続しない）。"""
import csv
import re
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from apps.common import fcc_id as fcc  # noqa: E402
from apps.publish import audit_fcc_id_listings as audit  # noqa: E402
from apps.publish.sql import apply_fcc_id_master_20261217 as apply  # noqa: E402

SQL_DIR = ROOT / "apps" / "publish" / "sql"


# ---- 隔離（実通信・本番 DB・API・OpenAI に接続しない。apps/tests/fcc_isolation.py） ----
from apps.tests import fcc_isolation as _iso  # noqa: E402


def setUpModule():
    _iso.start()


def tearDownModule():
    _iso.stop()
    if _iso.blocked():
        raise AssertionError(f"テストが実接続しようとした: {_iso.blocked()}")


class NormalizeTest(unittest.TestCase):
    def test_brand(self):
        self.assertEqual(fcc.normalize_brand("G-SHOCK"), "CASIO")
        self.assertEqual(fcc.normalize_brand("Ｃａｓｉｏ"), "CASIO")
        self.assertEqual(fcc.normalize_brand("Apple"), "APPLE")
        self.assertEqual(fcc.normalize_brand("ガーミン"), "GARMIN")
        self.assertEqual(fcc.normalize_brand(""), "")

    def test_model(self):
        self.assertEqual(fcc.normalize_model(" gba-900 "), "GBA-900")
        self.assertEqual(fcc.normalize_model("ＧＢＡ－９００"), "GBA-900")
        self.assertEqual(fcc.normalize_model("A 2999"), "A2999")
        self.assertEqual(fcc.normalize_model("GBA_900"), "")      # 型番に無い文字
        self.assertEqual(fcc.normalize_model("-GBA"), "")

    def test_fcc_id(self):
        self.assertEqual(fcc.normalize_fcc_id("bcg-a2999"), "BCG-A2999")
        self.assertEqual(fcc.normalize_fcc_id("IPH-04452"), "IPH-04452")
        self.assertEqual(fcc.normalize_fcc_id("2AB12-X1"), "2AB12-X1")
        self.assertEqual(fcc.normalize_fcc_id(""), "")
        self.assertEqual(fcc.normalize_fcc_id("FCC"), "")
        self.assertEqual(fcc.normalize_fcc_id("BBQ S10W 備考"), "")

    def test_master_row_error(self):
        self.assertIsNone(fcc.master_row_error("APPLE", "A2999", "BCG-A2999", "https://fccid.io/BCG-A2999"))
        self.assertIn("brand", fcc.master_row_error("Apple", "A2999", "BCG-A2999", "https://x"))
        self.assertIn("model", fcc.master_row_error("APPLE", "a2999", "BCG-A2999", "https://x"))
        self.assertIn("FCC ID", fcc.master_row_error("APPLE", "A2999", "", "https://x"))
        self.assertIn("https", fcc.master_row_error("APPLE", "A2999", "BCG-A2999", "http://x"))


class WirelessTest(unittest.TestCase):
    def test_wireless(self):
        self.assertTrue(fcc.wireless_reason("CASIO G-SHOCK Bluetooth搭載 ソーラー", brand="CASIO"))
        self.assertTrue(fcc.wireless_reason("カシオ GBA-900-1AJF ランニング", brand="CASIO"))
        self.assertTrue(fcc.wireless_reason("腕時計 Forerunner 265", brand="Garmin"))
        self.assertTrue(fcc.wireless_reason("腕時計", "スマートフォンリンク機能付き", brand="CASIO"))

    def test_not_wireless(self):
        # 電波時計（受信だけ）・機械式・GPS 受信は無線対応にしない
        self.assertIsNone(fcc.wireless_reason("CASIO G-SHOCK GW-M5610 電波ソーラー", brand="CASIO"))
        self.assertIsNone(fcc.wireless_reason("SEIKO 自動巻き SBDC101", brand="SEIKO"))
        self.assertIsNone(fcc.wireless_reason("カシオ GW-M5610U", "#bluetooth #スマートウォッチ", brand="CASIO"))
        self.assertIsNone(fcc.wireless_reason("CASIO Bluetooth なし DW-5600", brand="CASIO"))


class CandidateTest(unittest.TestCase):
    def test_apple_from_description(self):
        c = fcc.candidate_models("Apple", "Apple Watch Series 10 46mm", "モデル番号 A2999 です")
        self.assertEqual((c.models, c.where), (["A2999"], "説明文"))

    def test_fcc_id_suffix_not_model(self):
        # 2026-12-18: 説明文の FCC ID の末尾（BCG-A2978 の A2978）を型番として拾わない
        c = fcc.candidate_models("Apple", "Apple Watch", "型番 A2980 FCC ID: BCG-A2978")
        self.assertEqual(c.models, ["A2980"])
        self.assertEqual(fcc.candidate_models("Apple", "Apple Watch", "FCC ID: BCG-A2980").models, [])
        self.assertEqual(fcc.candidate_models("Garmin", "Forerunner", "FCC ID IPH-04714").models, [])

    def test_apple_name_only(self):
        self.assertEqual(fcc.candidate_models("Apple", "Apple Watch Series 9 45mm", "美品").models, [])

    def test_garmin(self):
        self.assertEqual(fcc.candidate_models("Garmin", "ガーミン Forerunner 265 A04452", "").models, ["A04452"])

    def test_casio_sales_and_base(self):
        c = fcc.candidate_models("CASIO", "G-SHOCK GBA-900-1AJF 新品", "")
        self.assertEqual(c.models, ["GBA-900-1AJF", "GBA-900"])
        self.assertEqual(c.groups, [["GBA-900-1AJF", "GBA-900"]])

    def test_not_model_words(self):
        c = fcc.candidate_models("CASIO", "カシオ 46mm 20BAR 2024 GBD-200-1JF", "")
        self.assertEqual(c.models, ["GBD-200-1JF", "GBD-200"])

    def test_general_brand_ignores_description(self):
        self.assertEqual(fcc.candidate_models("CASIO", "カシオ 腕時計", "GBA-900 と GBD-200").models, [])


def hits(**kw):
    return {k.replace("_", "-"): (v, "https://example") for k, v in kw.items()}


class DecideTest(unittest.TestCase):
    W = "Bluetooth"

    def test_hit(self):
        c = fcc.candidate_models("CASIO", "GBA-900-1AJF", "")
        r = fcc.decide("CASIO", c, {"GBA-900": ("BBQS10W", "https://x")}, self.W)
        self.assertEqual((r.status, r.fcc_id, r.model), (fcc.OK, "BBQS10W", "GBA-900"))

    def test_sales_model_hit_preferred(self):
        c = fcc.candidate_models("CASIO", "GBA-900-1AJF", "")
        r = fcc.decide("CASIO", c, {"GBA-900-1AJF": ("AAA-1", "https://x"), "GBA-900": ("AAA-1", "https://x")}, self.W)
        self.assertEqual(r.model, "GBA-900-1AJF")

    def test_unregistered(self):
        c = fcc.candidate_models("CASIO", "GW-B5600HR-1JF", "")
        r = fcc.decide("CASIO", c, {}, self.W)
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("マスター未登録", r.reason)

    def test_empty_brand_and_models(self):
        self.assertEqual(fcc.decide("", fcc.Candidates(""), {}, self.W).reason, "ブランド不明")
        r = fcc.decide("APPLE", fcc.Candidates("APPLE"), {}, self.W)
        self.assertIn("A番号", r.reason)

    def test_conflicting_ids_hold(self):
        c = fcc.candidate_models("APPLE", "A2999 A2997", "")
        r = fcc.decide("APPLE", c, {"A2999": ("BCG-A2999", "https://x"), "A2997": ("BCG-A2997", "https://x")}, self.W)
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("FCC ID が違う", r.reason)

    def test_partial_hit_hold(self):
        c = fcc.candidate_models("CASIO", "GBA-900 GBD-200 セット", "")
        r = fcc.decide("CASIO", c, {"GBA-900": ("BBQS10W", "https://x")}, self.W)
        self.assertEqual(r.status, fcc.HOLD)
        self.assertIn("未登録の型番も記載", r.reason)


class ResolveTest(unittest.TestCase):
    def test_not_wireless_no_lookup(self):
        with mock.patch.object(fcc, "lookup_master") as lk:
            self.assertEqual(fcc.resolve(None, "SEIKO", "SEIKO 自動巻き", "").status, fcc.NOT_WIRELESS)
            lk.assert_not_called()

    def test_db_error_check_failed(self):
        with mock.patch.object(fcc, "lookup_master", side_effect=RuntimeError("down")):
            r = fcc.resolve(None, "CASIO", "GBA-900-1AJF Bluetooth", "")
        self.assertEqual(r.status, fcc.CHECK_FAILED)

    def test_seller_fcc_text_ignored(self):
        # 説明文の「FCC ID: …」はマスターに無ければ使わない
        with mock.patch.object(fcc, "lookup_master", return_value={}):
            r = fcc.resolve(None, "CASIO", "GBA-900-1AJF Bluetooth", "FCC ID: BBQS10W")
        self.assertEqual((r.status, r.fcc_id), (fcc.HOLD, ""))

    def test_ai_misread_not_used(self):
        # 画像・AI の読み取り値（例: GBA-900 を BBQS40W と誤読）は入力に無いので結果は常にマスターの値
        with mock.patch.object(fcc, "lookup_master", return_value={"GBA-900": ("BBQS10W", "https://x")}):
            r = fcc.resolve(None, "CASIO", "GBA-900-1AJF Bluetooth", "AI読み取り FCC ID BBQS40W")
        self.assertEqual(r.fcc_id, "BBQS10W")

    def test_lookup_master_skips_bad_rows(self):
        cur = mock.MagicMock()
        cur.fetchall.return_value = [("CASIO", "GBA-900", "BBQS10W", "https://x"),
                                     ("CASIO", "GBD-200", "bad id!", "https://x"),
                                     ("CASIO", "GBX-100", "BBQS20W", "http://x")]
        conn = mock.MagicMock()
        conn.cursor.return_value.__enter__.return_value = cur
        out = fcc.lookup_master(conn, "CASIO", ["GBA-900", "GBD-200", "GBX-100"])
        self.assertEqual(out, {"GBA-900": ("BBQS10W", "https://x")})
        sql, *params = cur.execute.call_args[0]
        self.assertEqual(params, ["CASIO", "GBA-900", "GBD-200", "GBX-100"])
        self.assertEqual(sql.count("?"), 4)


class SmartwatchSpecificsTest(unittest.TestCase):
    R = fcc.Result(fcc.OK, fcc_id="BCG-A2999", model="A2999")

    def test_ok(self):
        sp, why = fcc.smartwatch_specifics("Apple", "Apple Watch 46mm スポーツバンド", self.R)
        self.assertIsNone(why)
        self.assertEqual((sp["case_size"], sp["band_material"], sp["fcc_id"]), ("46 mm", "Silicone", "BCG-A2999"))

    def test_hold(self):
        self.assertIsNone(fcc.smartwatch_specifics("Apple", "Apple Watch 41mm 45mm シリコン", self.R)[0])
        self.assertIsNone(fcc.smartwatch_specifics("Apple", "Apple Watch 45mm", self.R)[0])
        self.assertIsNone(fcc.smartwatch_specifics("Fitbit", "Fitbit 40mm シリコン", self.R)[0])


class SeedTest(unittest.TestCase):
    def test_seed_valid(self):
        rows, errors = apply.load_seed(SQL_DIR / "fcc_id_seed_20261217.csv")
        self.assertEqual(errors, [])
        self.assertEqual(len(rows), 11)
        self.assertEqual(Counter_of(r[0] for r in rows), {"APPLE": 7, "GARMIN": 4})
        self.assertEqual(len({(r[0], r[1]) for r in rows}), len(rows))
        models = {r[1] for r in rows}
        for m in ("GW-B5600", "GMW-B5000"):   # 型番だけで FCC ID が決まらない（モジュール違い）
            self.assertNotIn(m, models)
        for b, m, fid, url in rows:
            self.assertTrue(url.startswith("https://"))
            if b == "APPLE":
                self.assertEqual(fid, "BCG-" + m)
            if b == "GARMIN":
                self.assertEqual(fid, "IPH-" + m[1:])
                self.assertTrue(url.startswith("https://static.garmin.com/"))

    def test_seed_rejects_bad_rows(self):
        import tempfile
        bad = ("brand,model,fcc_id,source_url,evidence\n"
               "APPLE,A2999,BCG-A2999,https://fccid.io/BCG-A2999,x\n"
               "APPLE,A2999,BCG-A2997,https://fccid.io/BCG-A2997,x\n"      # 同じ型番に別の ID
               "CASIO,GBA-900,TEST-1,https://fccid.io/TEST-1,x\n"          # 試験用
               "casio,GBA-900,BBQS10W,https://x,x\n"                         # 正規化されていない
               "GARMIN,A04452,IPH-04452,https://static.garmin.com/a.pdf,\n")  # 根拠が空
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "seed.csv"
            p.write_text(bad, encoding="utf-8")
            rows, errors = apply.load_seed(p)
        self.assertEqual(len(rows), 1)
        self.assertEqual(len(errors), 4)

    def test_plan_no_overwrite(self):
        rows = [("APPLE", "A2999", "BCG-A2999", "https://a"), ("APPLE", "A2997", "BCG-A2997", "https://a"),
                ("GARMIN", "A04452", "IPH-04452", "https://g")]
        existing = {("APPLE", "A2999"): "BCG-A2999", ("APPLE", "A2997"): "BCG-XXXX"}
        add, same, conflict = apply.plan(existing, rows)
        self.assertEqual([a[1] for a in add], ["A04452"])
        self.assertEqual([s[1] for s in same], ["A2999"])
        self.assertEqual(conflict, [("APPLE", "A2997", "BCG-XXXX", "BCG-A2997")])

    def test_ddl_five_columns(self):
        ddl = (SQL_DIR / "fcc_id_master_20261217.sql").read_text(encoding="utf-8")
        body = ddl[ddl.index("CREATE TABLE"):]
        cols = re.findall(r"^\s{4}(\w+)\s+(?:NVARCHAR|VARCHAR|DATETIME2)", body, flags=re.M)
        self.assertEqual(cols, ["brand", "model", "fcc_id", "source_url", "checked_at"])
        self.assertIn("PRIMARY KEY (brand, model)", ddl)
        self.assertEqual(apply.COLUMNS, tuple(cols))
        self.assertEqual(len(apply.batches(SQL_DIR / "fcc_id_master_20261217.sql")), 1)


def Counter_of(it):
    from collections import Counter
    return dict(Counter(it))


class AuditTest(unittest.TestCase):
    def row(self, **kw):
        d = dict(account="新規アカウント", listing_id="1", start_time=None, vendor_name="メルカリ", vendor_item_id="m1",
                 title_jp="", description="", category_id=None, default_brand_en="CASIO", category_id_ebay="31387",
                 has_order=0)
        d.update(kw)
        return SimpleNamespace(**d)

    def test_classify(self):
        master = {"GBA-900": ("BBQS10W", "https://x")}
        rows = [
            self.row(listing_id="fix", title_jp="G-SHOCK GBA-900-1AJF Bluetooth"),
            self.row(listing_id="end", title_jp="G-SHOCK GW-B5600HR-1JF"),
            self.row(listing_id="amb", title_jp="Bluetooth 腕時計", default_brand_en=""),
            self.row(listing_id="ord", title_jp="G-SHOCK GW-B5600HR-1JF", has_order=1),
            self.row(listing_id="na", title_jp="SEIKO 自動巻き", default_brand_en="SEIKO"),
        ]
        with mock.patch.object(fcc, "lookup_master", side_effect=lambda c, b, ms: {m: master[m] for m in ms if m in master}):
            out = {o["listing_id"]: o for o in audit.audit_rows(None, rows)}
        self.assertEqual({k: v["区分"] for k, v in out.items()},
                         {"fix": audit.FIX, "end": audit.END, "amb": audit.AMBIGUOUS,
                          "ord": audit.ORDERED, "na": audit.NOT_TARGET})
        self.assertEqual(out["fix"]["FCC ID"], "BBQS10W")

    def test_audit_db_failure_is_ambiguous(self):
        with mock.patch.object(fcc, "lookup_master", side_effect=RuntimeError("down")):
            out = audit.audit_rows(None, [self.row(title_jp="GBA-900-1AJF Bluetooth")])
        self.assertEqual(out[0]["区分"], audit.AMBIGUOUS)

    def test_audit_sql_read_only(self):
        sql = audit.LISTINGS_SQL.upper()
        for w in ("UPDATE ", "INSERT ", "DELETE ", "MERGE ", "DROP ", "EXEC"):
            self.assertNotIn(w, sql)


if __name__ == "__main__":
    unittest.main()
