# ============================================================
# update_jpy_price_range.py
#
# ■ 目的
# nostock.mst.presets_price_ranges の全行（アカウント×カテゴリーグループ×仕入先）について、
# USDレンジと mst.category_groups の mode から compute_cost_range_jpy_from_usd_range() で
# 円レンジを逆算し、low_jpy_target / high_jpy_target を UPDATE する。
# 仕入先ごとに USDレンジが違ってもよいように、1行ずつ vendor_code まで指定して更新する。
# （2026-11-14 mst.category_groups の価格範囲4列は廃止。価格範囲は presets_price_ranges だけで管理する）
# ============================================================

# -*- coding: utf-8 -*-

from apps.common import card_games
from apps.common.utils import (
    get_sql_server_connection,
    compute_cost_range_jpy_from_usd_range,
)


SQL_SELECT_CATEGORY_GROUPS = """
SELECT
    category_group,
    mode
FROM nostock.mst.category_groups
ORDER BY category_group
"""

SQL_SELECT_PRESETS_BY_CATEGORY_GROUP = """
SELECT
    preset_group,
    category_group,
    vendor_code,
    low_usd_target,
    high_usd_target
FROM nostock.mst.presets_price_ranges
WHERE category_group = ?
ORDER BY preset_group, vendor_code
"""

SQL_UPDATE_PRESETS_JPY = """
UPDATE nostock.mst.presets_price_ranges
SET
    low_jpy_target  = ?,
    high_jpy_target = ?
WHERE category_group = ?
  AND preset_group  = ?
  AND vendor_code   = ?
"""


def new_listing_high_usd(group, category, vendor, low, high):
    # 2026-12-24から新規だけ縮小。既存出品の在庫確認は従来のUSD上限を使う。
    # マスターが別の価格帯に変更されたら、この移行用上限は適用しない。
    # 谷川②のペンも新規のみ400ドル未満。既存の高額ペンは従来どおり管理する。
    if (group, category, low, high) == ("谷川②", "ペン", 100, 1500) and vendor in ("R", "Y", "YS"):
        return 400
    if (group, low, high) == ("谷川②", 100, 400) and category in card_games.GROUPS and vendor in ("R", "Y", "YS"):
        return 250
    if category == "アクセサリー" and vendor in ("R", "Y", "YS"):
        return {("BUZZ", 200, 600): 400, ("貴文", 400, 1000): 600}.get(
            (group, low, high), high
        )
    return high


def listing_costs(group, category, vendor, mode, low, high):
    high = new_listing_high_usd(group, category, vendor, low, high)
    lower, upper = compute_cost_range_jpy_from_usd_range(mode, float(low), float(high))
    if (group == "貴文" and low == 250 and category in card_games.GROUPS
            and vendor in ("R", "Y", "YS")):
        # 両端を含む仕入範囲。境界の原価そのものは $249.99 なので谷川②に残す。
        lower += 1
    return lower, upper


def main():
    conn = get_sql_server_connection()
    cur = conn.cursor()

    # ===== 外側: category_groups（mode だけ使う） =====
    cur.execute(SQL_SELECT_CATEGORY_GROUPS)
    category_rows = cur.fetchall()
    print(f"[category_groups] 対象件数: {len(category_rows)}")

    for row in category_rows:
        category_group = (row.category_group or "").strip()
        mode          = (row.mode or "").strip()

        if not category_group:
            raise RuntimeError(f"category_groupが空: {row}")
        if not mode:
            raise RuntimeError(f"modeが空: category_group={category_group}")
        # ===== 内側: presets_price_ranges（同じcategory_group配下を全部） =====
        cur.execute(SQL_SELECT_PRESETS_BY_CATEGORY_GROUP, category_group)
        preset_rows = cur.fetchall()

        # category_groupに紐づくpresetが0件でも問題ない（0件ならスキップ）
        print(f"  [presets] {category_group} 対象件数: {len(preset_rows)}")

        for prow in preset_rows:
            preset_group = (prow.preset_group or "").strip()
            vendor_code  = prow.vendor_code
            cg2          = (prow.category_group or "").strip()
            p_low_usd    = prow.low_usd_target
            p_high_usd   = prow.high_usd_target

            if cg2 != category_group:
                raise RuntimeError(
                    f"[presets] category_group不整合: outer={category_group} inner={cg2}"
                )
            if not preset_group:
                raise RuntimeError(f"[presets] preset_groupが空: category_group={category_group}")

            if p_low_usd is None or p_high_usd is None:
                raise RuntimeError(
                    f"[presets] USDレンジNULL: category_group={category_group} preset_group={preset_group}"
                )

            p_min_cost, p_max_cost = listing_costs(
                preset_group, category_group, vendor_code, mode, p_low_usd, p_high_usd
            )
            p_high_usd = new_listing_high_usd(preset_group, category_group, vendor_code, p_low_usd, p_high_usd)

            cur.execute(
                SQL_UPDATE_PRESETS_JPY,
                p_min_cost,
                p_max_cost,
                category_group,
                preset_group,
                vendor_code,
            )

            if cur.rowcount != 1:
                raise RuntimeError(
                    f"[presets] UPDATE一意でない: category_group={category_group} "
                    f"preset_group={preset_group} vendor_code={vendor_code} rowcount={cur.rowcount}"
                )

            print(
                f"    [presets] 更新: preset={preset_group} vendor={vendor_code} "
                f"usd={p_low_usd}-{p_high_usd} -> jpy={p_min_cost}-{p_max_cost} (mode={mode})"
            )

    conn.commit()
    conn.close()
    print("完了")


if __name__ == "__main__":
    main()
