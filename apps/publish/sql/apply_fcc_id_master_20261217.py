# -*- coding: utf-8 -*-
"""
FCC ID マスター（mst.fcc_id）の作成と初期データの登録（2026-12-17）を1トランザクションで適用する。

  1. fcc_id_master_20261217.sql（表が無ければ作る。5列: brand, model, fcc_id, source_url, checked_at）
  2. fcc_id_seed_20261217.csv の行を検査して登録する
     - 値は apps.common.fcc_id の正規化と同じ形（master_row_error が空）でないと中止
     - CSV の中で brand + model が重複していたら中止（1つの型番に複数の FCC ID を入れない）
     - 既に同じ brand + model がある場合は上書きしない。同じ FCC ID なら「登録済み」、違えば「保留（矛盾）」として表示し、
       保留が1件でもあれば中止（どちらが正しいか人が確かめるまで入れない）
     - 試験用のデータ（TEST / DUMMY / example.com 等）は入れない
  3. 検査: 表の列が5列だけ・主キー・登録後の行が CSV と一致・1つの brand + model に FCC ID が1つ
  4. --commit のときだけ commit。指定しなければ rollback（予行）。

出品処理（publish_ebay.py）の新しいコードより先に適用する（新しい TAKE_ONE_SQL は mst.fcc_id を読む）。
実行: python apps/publish/sql/apply_fcc_id_master_20261217.py [--commit] [--csv 別のCSV]
"""

import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from apps.common import fcc_id as fcc  # noqa: E402

SQL_DIR = Path(__file__).resolve().parent
DDL = SQL_DIR / "fcc_id_master_20261217.sql"
SEED = SQL_DIR / "fcc_id_seed_20261217.csv"
COLUMNS = ("brand", "model", "fcc_id", "source_url", "checked_at")
_TEST_DATA = re.compile(r"TEST|DUMMY|SAMPLE|EXAMPLE\.(?:COM|ORG)|LOCALHOST", re.I)


def batches(path):
    text = path.read_text(encoding="utf-8")
    return [b for b in re.split(r"^\s*GO\s*$", text, flags=re.M | re.I) if b.strip()]


def load_seed(path):
    """CSV を読み、(登録する行, エラー) を返す。DB には触らない。"""
    rows, errors, seen = [], [], {}
    with open(path, encoding="utf-8-sig", newline="") as f:
        for n, r in enumerate(csv.DictReader(f), start=2):
            brand, model = (r.get("brand") or "").strip(), (r.get("model") or "").strip()
            fid, url = (r.get("fcc_id") or "").strip(), (r.get("source_url") or "").strip()
            err = fcc.master_row_error(brand, model, fid, url)
            if err:
                errors.append(f"{n}行目 {brand} {model}: {err}")
                continue
            if any(_TEST_DATA.search(v) for v in (brand, model, fid, url)):
                errors.append(f"{n}行目 {brand} {model}: 試験用のデータは登録しない")
                continue
            if not (r.get("evidence") or "").strip():
                errors.append(f"{n}行目 {brand} {model}: 根拠（evidence）が空")
                continue
            key = (brand, model)
            if key in seen:
                errors.append(f"{n}行目 {brand} {model}: CSV の中で重複（{seen[key]} と {fid}）")
                continue
            seen[key] = fid
            rows.append((brand, model, fid, url))
    return rows, errors


def plan(existing, rows):
    """existing: {(brand, model): fcc_id}。(追加, 登録済み, 矛盾) を返す。既存の行は上書きしない。"""
    add, same, conflict = [], [], []
    for brand, model, fid, url in rows:
        old = existing.get((brand, model))
        if old is None:
            add.append((brand, model, fid, url))
        elif old == fid:
            same.append((brand, model, fid))
        else:
            conflict.append((brand, model, old, fid))
    return add, same, conflict


def main():
    commit = "--commit" in sys.argv
    path = Path(sys.argv[sys.argv.index("--csv") + 1]) if "--csv" in sys.argv else SEED

    rows, errors = load_seed(path)
    print(f"CSV {path.name}: 登録候補 {len(rows)} 行 / エラー {len(errors)}")
    for e in errors:
        print("  ", e)
    if errors:
        raise SystemExit("CSV にエラーがあるので中止します（DB には接続していません）")

    from apps.common.utils import get_sql_server_connection

    conn = get_sql_server_connection()
    conn.autocommit = False
    cur = conn.cursor()
    try:
        existed = cur.execute("SELECT OBJECT_ID('mst.fcc_id', 'U')").fetchone()[0] is not None
        for b in batches(DDL):
            cur.execute(b)
            while cur.nextset():
                pass
        print("mst.fcc_id:", "既にある（作成しない）" if existed else "作成")

        cols = [r[0] for r in cur.execute(
            "SELECT name FROM sys.columns WHERE object_id = OBJECT_ID('mst.fcc_id') ORDER BY column_id")]
        if tuple(cols) != COLUMNS:
            raise RuntimeError(f"mst.fcc_id の列が想定と違う: {cols}")
        pk = [r[0] for r in cur.execute("""
            SELECT c.name FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            WHERE i.object_id = OBJECT_ID('mst.fcc_id') AND i.is_primary_key = 1 ORDER BY ic.key_ordinal""")]
        if pk != ["brand", "model"]:
            raise RuntimeError(f"mst.fcc_id の主キーが brand, model でない: {pk}")

        existing = {(r.brand, r.model): r.fcc_id for r in cur.execute(
            "SELECT brand, model, fcc_id FROM mst.fcc_id WITH (UPDLOCK, HOLDLOCK)")}
        add, same, conflict = plan(existing, rows)
        print(f"既存 {len(existing)} 行 / 追加 {len(add)} / 登録済み（同じ FCC ID） {len(same)} / 保留（矛盾） {len(conflict)}")
        for b, m, old, new in conflict:
            print(f"   保留: {b} {m} 登録済み {old} ≠ CSV {new}（上書きしない）")
        if conflict:
            raise RuntimeError("既存の行と FCC ID が違う型番があるので中止します（人が確かめてから CSV か表を直す）")

        for b, m, fid, url in add:
            cur.execute("INSERT INTO mst.fcc_id (brand, model, fcc_id, source_url) VALUES (?, ?, ?, ?)", b, m, fid, url)
            print(f"   追加: {b} {m} {fid}")

        after = {(r.brand, r.model): r.fcc_id for r in cur.execute("SELECT brand, model, fcc_id FROM mst.fcc_id")}
        missing = [(b, m) for b, m, fid, _ in rows if after.get((b, m)) != fid]
        bad = [k for k, v in after.items() if fcc.master_row_error(k[0], k[1], v, "https://x")]
        print(f"登録後 {len(after)} 行 / CSV と不一致 {len(missing)} / 形式の不正 {len(bad)}")
        if missing or bad:
            raise RuntimeError(f"検査で不一致: {missing} {bad}")

        if commit:
            conn.commit()
            print("commit しました")
        else:
            conn.rollback()
            print("予行のため rollback しました（--commit で確定）")
    except Exception:
        conn.rollback()
        print("rollback しました")
        raise


if __name__ == "__main__":
    main()
