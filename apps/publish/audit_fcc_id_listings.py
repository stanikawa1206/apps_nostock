# -*- coding: utf-8 -*-
"""
出品中の腕時計の FCC ID の監査（2026-12-17。読み取りだけ。全アカウント）。

eBay への終了・修正・DB の書き込みは一切しない。結果は CSV に出すだけ
（対象と件数をユーザーが確かめ、本番の承認の後に別の手順で終了・修正する）。

対象: trx.listings の削除されていない出品（全アカウント）のうち、vendor_item の preset が
      mst.presets_lookup で腕時計グループのもの。
判定: 出品処理と同じ apps/common/fcc_id.resolve（無線対応か → 型番 → mst.fcc_id の完全一致）。
区分:
  修正候補  : 無線対応で FCC ID が1つに決まる（eBay の Item Specifics「FCC ID」を入れる修正の候補）
  終了候補  : 無線対応だが FCC ID を確かめられない（型番が無い・マスター未登録）
  要確認    : 無線対応だが判定が曖昧（ブランド不明・型番ごとに FCC ID が違う・未登録の型番も記載・照合の失敗）
  対象外    : 無線対応と分からない腕時計
  受注あり  : 上の区分に関わらず、同じ account の受注がある出品（終了・修正の対象にしない）
制約:
  - eBay の出品に今 FCC ID が入っているかは DB に無いので分からない（確かめるには GetItem 等の読み取り）。
  - Yahoo!ショッピングはプリセットにブランドが無く（出品時に商品ページから決める）、ここでは「要確認」になる。
  - 商品名・説明文は出品時点の vendor_item の値（その後に仕入先で変わっていることがある）。
  - bridge_reporting のビューには商品名が無いので、このツールは本番 DB（trx.vendor_item）を読む。
    実行は本番の読み取りの承認を得てから。

実行: python apps/publish/audit_fcc_id_listings.py [--account 谷川④] [--out 出力.csv]
"""

import argparse
import csv
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from apps.common import fcc_id as fcc  # noqa: E402
from apps.common import watch_check  # noqa: E402

FIX, END, AMBIGUOUS, NOT_TARGET, ORDERED = "修正候補", "終了候補", "要確認", "対象外", "受注あり"

LISTINGS_SQL = """
SELECT l.account, l.listing_id, l.start_time, l.vendor_name, l.vendor_item_id,
       v.title_jp, v.description, v.preset, p.category_id, p.default_brand_en, p.category_id_ebay,
       CASE WHEN EXISTS (SELECT 1 FROM trx.ebay_orders o
                         WHERE o.account = l.account
                           AND (o.ebay_id = l.listing_id
                                OR (o.vendor_item_id = l.vendor_item_id AND o.vendor_item_id <> '')))
            THEN 1 ELSE 0 END AS has_order
FROM trx.listings l
JOIN trx.vendor_item v ON v.vendor_name = l.vendor_name AND v.vendor_item_id = l.vendor_item_id
CROSS APPLY (SELECT TOP 1 pl.category_id, pl.default_brand_en, pl.category_id_ebay, pl.category_group
             FROM mst.presets_lookup pl WHERE pl.preset = v.preset) p
WHERE ISNULL(l.is_deleted, 0) = 0
  AND p.category_group = ?
  {account_filter}
ORDER BY l.account, l.start_time
"""

_AMBIGUOUS_REASONS = ("ブランド不明", "型番ごとに FCC ID が違う", "マスター未登録の型番も記載")


def classify(res, has_order):
    """fcc.Result と受注の有無から区分。"""
    if res.status == fcc.NOT_WIRELESS:
        return NOT_TARGET
    if has_order:
        return ORDERED
    if res.status == fcc.OK:
        return FIX
    if res.status == fcc.CHECK_FAILED or any(res.reason.startswith(r) for r in _AMBIGUOUS_REASONS):
        return AMBIGUOUS
    return END


def audit_rows(conn, rows):
    """rows: LISTINGS_SQL の行（属性アクセス）。DB は mst.fcc_id の読み取りだけ。"""
    out = []
    for r in rows:
        sw_why = watch_check.smartwatch_reason(r.vendor_name, r.category_id, None, r.title_jp)
        res = fcc.resolve(conn, r.default_brand_en, r.title_jp, r.description, sw_why)
        out.append({
            "区分": classify(res, bool(r.has_order)),
            "account": r.account, "listing_id": r.listing_id,
            "start_time": r.start_time, "vendor_name": r.vendor_name, "vendor_item_id": r.vendor_item_id,
            "brand": r.default_brand_en or "", "category_id_ebay": r.category_id_ebay or "",
            "判定": res.status, "無線の理由": res.wireless, "FCC ID": res.fcc_id, "型番": res.model,
            "根拠URL": res.source_url, "理由": res.reason, "商品名": (r.title_jp or "")[:120],
        })
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--account", default="")
    ap.add_argument("--out", default="")
    a = ap.parse_args()

    from apps.common.utils import get_sql_server_connection

    conn = get_sql_server_connection()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            sql = LISTINGS_SQL.format(account_filter="AND l.account = ?" if a.account else "")
            params = [watch_check.WATCH_CATEGORY_GROUP] + ([a.account] if a.account else [])
            rows = cur.execute(sql, *params).fetchall()
        out = audit_rows(conn, rows)
    finally:
        conn.rollback()   # 読み取りだけ（書き込みは無いが、念のためトランザクションを確定させない）
        conn.close()

    path = Path(a.out or ROOT / "logs" / f"audit_fcc_id_listings_{datetime.now():%Y%m%d_%H%M%S}.csv")
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0].keys()) if out else ["区分"])
        w.writeheader()
        w.writerows(out)

    print(f"出品中の腕時計 {len(out)} 件 → {path}")
    by = Counter((o["account"], o["区分"]) for o in out)
    for acc in sorted({o["account"] for o in out}):
        print(f"  {acc}: " + " / ".join(f"{k} {by[(acc, k)]}" for k in (FIX, END, AMBIGUOUS, ORDERED, NOT_TARGET)))
    total = Counter(o["区分"] for o in out)
    print("  計: " + " / ".join(f"{k} {total[k]}" for k in (FIX, END, AMBIGUOUS, ORDERED, NOT_TARGET)))
    print("eBay の終了・修正はしていません。")


if __name__ == "__main__":
    main()
