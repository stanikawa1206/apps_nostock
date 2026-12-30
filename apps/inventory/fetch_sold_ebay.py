# fetch_sold_mercari_producer.py
# -*- coding: utf-8 -*-

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
import sys


# ===== path bootstrap =====
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from apps.common.utils import get_sql_server_connection
from apps.adapters.mercari_search import fetch_scrape_presets


JOB_KIND = "fetch_sold_ebay"

# fetch_sold のジョブを積まない仕入先（mst.vendors.vendor_code）。在庫取得の停止（is_scrape_stopped）とは別に、
# 停止を解除しても常に除く。
#   YS（Yahoo!ショッピング）: 売り切れ・取引中だけの一覧が無く、scrape_worker にも fetch_sold の処理が無い
#   （ジョブが来るとエラーにする）。売れた商品は在庫確認で扱う設計（2026-12-07）。
FETCH_SOLD_EXCLUDED_VENDOR_CODES = ("YS",)


def exclude_vendors_without_sold(conn, presets):
    """FETCH_SOLD_EXCLUDED_VENDOR_CODES の仕入先の preset を除く（他の仕入先の preset はそのまま・順序も変えない）。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT vendor_name FROM mst.vendors WHERE vendor_code IN "
            f"({','.join('?' for _ in FETCH_SOLD_EXCLUDED_VENDOR_CODES)})",
            *FETCH_SOLD_EXCLUDED_VENDOR_CODES,
        )
        excluded = {r[0] for r in cur.fetchall()}
    kept = [p for p in presets if p["vendor_name"] not in excluded]
    if len(kept) != len(presets):
        print(f"[PRODUCER] fetch_sold を積まない仕入先 {sorted(excluded)}: {len(presets) - len(kept)} preset を除外")
    return kept


def insert_job(conn, job_kind: str, payload: dict):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO trx.scrape_job
                (job_kind, job_payload, status, created_at)
            VALUES
                (?, ?, 'pending', GETDATE())
            """,
            job_kind,
            json.dumps(payload, ensure_ascii=False),
        )
    conn.commit()


def main():
    conn = get_sql_server_connection()

    presets = exclude_vendors_without_sold(conn, fetch_scrape_presets(conn))
    from apps.inventory import source_methods as sm
    presets = sm.enabled_presets(conn, presets, sm.SOLD)
    # 広域停止解除後の最初の数時間だけ、売切れを見落とした可能性のあるラクマから投入する。
    from apps.inventory.rakuma_guard import KEY
    with conn.cursor() as cur:
        if cur.execute("""SELECT 1 FROM mst.control WHERE param_key=? AND param_value<0
                          AND -param_value >= DATEDIFF(second,'20000101',SYSDATETIME())-21600""", KEY).fetchone():
            presets.sort(key=lambda p: p["vendor_name"] != "ラクマ")
    print(f"[PRODUCER] presets={len(presets)}")

    count = 0
    for p in presets:
        payload = {
            "preset": p["preset"],
            "vendor_name": p["vendor_name"],          # メルカリ / メルカリshops
            "brand_id": p["brand_id"],
            "category_id": p["category_id"],
            "mode": p.get("mode", "DDP"),
            # fetch_active_ebay.py と同じ（search_* は検索の範囲、low/high は価格行の無い出品の判定の予備）
            "low_usd_target": p["low_usd_target"],
            "high_usd_target": p["high_usd_target"],
            "search_low_usd_target": p["low_usd_target"],
            "search_high_usd_target": p["high_usd_target"],
            "status": "sold_out|trading",
        }

        insert_job(conn, JOB_KIND, payload)
        count += 1

    conn.close()
    print(f"✅ job投入完了: {count} 件")


if __name__ == "__main__":
    main()
