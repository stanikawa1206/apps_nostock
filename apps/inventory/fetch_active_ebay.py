# fetch_active_ebay.py
# 役割: fetch_active_ebay の task を trx.scrape_job に積むだけ

import os
import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parents[2]))

import argparse
import json
import time
from datetime import datetime
import pyodbc
from apps.common.utils import get_sql_server_connection
from apps.common.yahoo_shopping import BRAND_SOURCES
from apps.adapters.mercari_search import fetch_scrape_presets, fetch_active_presets

# --vendor で積む手動ジョブの status。ワーカーの常駐ループ（SQL_PICK_JOBS: pending・pending2・retry_wait）と
# inventory_loop の待ち合わせはこの status を数えない。実行は
#   python -m apps.inventory.scrape_worker --manual-job <job_id>
# だけ（2026-12-07 Yahoo!ショッピングの試験。在庫取得停止中の仕入先を、定期の収集に流さずに1回だけ取る）。
MANUAL_JOB_STATUS = "manual"

# 移行中はスカーフを従来どおりローカルで処理し、財布の定期収集を保留する。
# 全常駐workerとinventory_loopを更新後、投入側で YS_DISTRIBUTED=1 に切り替える。
YS_DISTRIBUTED = os.environ.get("YS_DISTRIBUTED") == "1"
# YS の preset（スカーフmenYS 等）は店を含まない。ジョブは preset ごとに1件で、payload の ys_search=category で
# 店を指定しないカテゴリー横断の検索にする（scrape_worker が商品ごとに店のインボイス・キャンセル率を確かめる。2026-12-08）。
YS_VENDOR_CODE = "YS"
YS_SEARCH_CATEGORY = "category"
INLINE_MANUAL_TIMEOUT_SEC = 30 * 60


def is_ys_brand_preset(p) -> bool:
    """カテゴリー×ブランドの YS preset（ブランド名あり・brand_id = Yahoo!ショッピングのブランドID）。"""
    return bool(p.get("default_brand_en")) and int(p.get("brand_id") or 0) > 0


def ys_search_options(p):
    if not p["is_active"]:
        return None
    if p["category_group"] in BRAND_SOURCES:
        if not is_ys_brand_preset(p) or int(p["brand_id"]) == 38074:
            return None
        return {"ys_search": YS_SEARCH_CATEGORY, "ys_brand_id": int(p["brand_id"])}
    return None if is_ys_brand_preset(p) else {"ys_search": YS_SEARCH_CATEGORY}


def run_inline_manual_jobs(job_ids):
    """手動ジョブを1件ずつ別プロセス（python -m apps.inventory.scrape_worker --manual-job）で実行する。"""
    import subprocess
    root = Path(__file__).resolve().parents[2]
    for job_id in job_ids:
        print(f"[INLINE_MANUAL] job_id={job_id} 開始", flush=True)
        try:
            r = subprocess.run([sys.executable, "-m", "apps.inventory.scrape_worker", "--manual-job", str(job_id)],
                               cwd=str(root), timeout=INLINE_MANUAL_TIMEOUT_SEC)
            print(f"[INLINE_MANUAL] job_id={job_id} 終了 code={r.returncode}", flush=True)
        except subprocess.TimeoutExpired:
            print(f"[INLINE_MANUAL] job_id={job_id} {INLINE_MANUAL_TIMEOUT_SEC}秒で打ち切り", flush=True)

# 直前の事前soldジョブ（VPSワーカーの MERGE trx.vendor_item）がまだ running のうちに
# 下記の全件UPDATEが走ると、vendor_item のページロックでデッドロック(1205)の犠牲になり
# fetch_active_ebay.py 全体が異常終了していた（2026-10-18 21:55 / 10-19 15:01 他）。
# 1205の場合だけ、ロールバック→待機→同じUPDATEを再実行する。
# status を NULL にするだけのUPDATEなので、再実行しても結果は変わらない。
DEADLOCK_RETRY_MAX = 3  # 初回実行を含む
DEADLOCK_RETRY_WAIT_SEC = 5


def _is_deadlock(e: pyodbc.Error) -> bool:
    return bool(e.args) and e.args[0] == "40001" and "(1205)" in str(e)


from apps.inventory import rakuma_lane as lane

def reset_vendor_item_status_for_active_skus(conn):
    """listings に存在する SKU の vendor_item.status を NULL クリア（vendor_nameも一致させる）"""
    for attempt in range(1, DEADLOCK_RETRY_MAX + 1):
        try:
            with conn.cursor() as cur:
                cur.execute(f"""
                    UPDATE vi
                       SET vi.[status] = NULL
                    FROM [trx].[vendor_item] AS vi
                    INNER JOIN [trx].[listings] AS l
                        ON vi.[vendor_name] = l.[vendor_name]
                       AND vi.[vendor_item_id] = l.[vendor_item_id]
                    WHERE l.[is_deleted] = 0
                      AND (vi.vendor_name<>N'ラクマ' OR NOT {lane.ENABLED})
                """)
                conn.commit()
            break
        except pyodbc.Error as e:
            if not _is_deadlock(e) or attempt == DEADLOCK_RETRY_MAX:
                raise
            conn.rollback()
            print(
                f"[WARN] デッドロック(1205)検知 → {DEADLOCK_RETRY_WAIT_SEC}秒後にリトライ "
                f"({attempt}/{DEADLOCK_RETRY_MAX - 1})",
                flush=True,
            )
            time.sleep(DEADLOCK_RETRY_WAIT_SEC)
    print("[INIT] status cleared on vendor_item joined with listings", flush=True)

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="fetch_active_ebay のジョブを trx.scrape_job に積む")
    ap.add_argument(
        "--vendor", metavar="VENDOR_CODE",
        help="この仕入先（mst.vendors.vendor_code）の preset だけを手動ジョブ（status=manual）で積む。"
             "在庫取得停止中（is_scrape_stopped=1）の仕入先も対象。listings の status クリアはしない",
    )
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    conn = None
    try:
        # === DB接続 ===
        conn = get_sql_server_connection()
        run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        if args.vendor:
            # === 手動: 1仕入先だけ。定期の収集（status=pending）には積まない ===
            with conn.cursor() as cur:
                cur.execute("SELECT vendor_name FROM mst.vendors WHERE vendor_code = ?", args.vendor)
                row = cur.fetchone()
            if row is None:
                raise SystemExit(f"mst.vendors に vendor_code={args.vendor!r} がありません")
            if row[0] == "ラクマ" and conn.cursor().execute(f"SELECT 1 WHERE {lane.ENABLED}").fetchone():
                raise RuntimeError("ラクマ専用巡回中は手動の検索も停止中")
            presets = [p for p in fetch_active_presets(conn) if p["vendor_name"] == row[0]]
            job_status = MANUAL_JOB_STATUS
            print(f"[MANUAL] vendor={args.vendor} ({row[0]}) presets={len(presets)}", flush=True)
        else:
            # === 初期化（fetch_active 全体で1回だけ） ===
            print("[INIT] clearing status...", flush=True)
            reset_vendor_item_status_for_active_skus(conn)

            # === 有効プリセット取得 ===
            presets = fetch_scrape_presets(conn)
            job_status = "pending"
        from apps.inventory import source_methods as sm
        presets = sm.enabled_presets(conn, presets, sm.ACTIVE)
        if not presets:
            print("[INFO] 有効なプリセットなし", flush=True)
            return

        with conn.cursor() as cur:
            cur.execute("SELECT vendor_name FROM mst.vendors WHERE vendor_code = ?", YS_VENDOR_CODE)
            ys_vendor_names = {r[0] for r in cur.fetchall()}
        # 手動・定期で同じ条件を使用。旧方式の管理用presetは投入しない。
        presets = [p for p in presets if p["vendor_name"] not in ys_vendor_names or ys_search_options(p)]
        inline_job_ids = []

        # === job 登録 ===
        with conn.cursor() as cur:
            for p in presets:
                payload = {
                    "preset": p["preset"],
                    "vendor_name": p["vendor_name"],
                    "mode": p["mode"],
                    # search_* は検索（収集）の範囲。既存出品の「価格範囲外」判定は、出品している
                    # アカウント自身の presets_price_ranges で行う（scrape_worker → listing_price_range）。
                    # low/high_usd_target は、その価格行が無い出品の判定に使う予備（収集範囲と同じ。2026-11-24）。
                    "low_usd_target": p["low_usd_target"],
                    "high_usd_target": p["high_usd_target"],
                    "search_low_usd_target": p["low_usd_target"],
                    "search_high_usd_target": p["high_usd_target"],
                    "brand_id": p["brand_id"],
                    "category_id": p["category_id"],
                }

                is_ys = p["vendor_name"] in ys_vendor_names
                if is_ys:
                    payload.update(ys_search_options(p))
                    if YS_DISTRIBUTED and not args.vendor:
                        payload["ys_distributed"] = 1

                if args.vendor or (is_ys and not YS_DISTRIBUTED):
                    cur.execute("""
                        INSERT INTO trx.scrape_job (job_kind, job_payload, status, created_at)
                        OUTPUT inserted.job_id VALUES (?, ?, ?, ?)
                    """, "fetch_active_ebay", json.dumps(payload, ensure_ascii=False), MANUAL_JOB_STATUS, run_ts)
                    manual_id = cur.fetchone()[0]
                    print(f"[MANUAL] job_id={manual_id} preset={p['preset']}", flush=True)
                    if not args.vendor:
                        inline_job_ids.append(manual_id)
                    continue

                cur.execute("""
                    INSERT INTO trx.scrape_job
                      (job_kind, job_payload, status, created_at)
                    VALUES
                      (?, ?, 'pending', ?)
                """, (
                    "fetch_active_ebay",
                    json.dumps(payload, ensure_ascii=False),
                    run_ts
                ))

            conn.commit()

        print(f"[DONE] {len(presets)} jobs inserted (status={job_status}"
              f"{f'、うち manual でこの場で実行 {len(inline_job_ids)}' if inline_job_ids else ''})", flush=True)
        # 常駐ワーカー向けのジョブを commit した後に実行する（ワーカーはその間も他の仕入先を処理する）
        if inline_job_ids:
            run_inline_manual_jobs(inline_job_ids)

    except Exception:
        import traceback
        traceback.print_exc()
        raise

    finally:
        if conn is not None:
            conn.close()

if __name__ == "__main__":
    main()
