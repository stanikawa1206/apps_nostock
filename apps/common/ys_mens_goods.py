"""川島のYS革小物。カテゴリー一覧のbrandIdと商品詳細の登録ブランドをそれぞれ検査する。"""
import re
import unicodedata

GROUP = "革小物メンズ"
# Yahooの絞り込み用カテゴリIDと、取得商品のcategoryIds末尾が異なる。
SEARCH_TO_ITEM = {70807: 48241, 70810: 24032, 48374: 48374, 69568: 69568}
PRESET_ITEM = {"IDカードケースmenYS": 48241, "キーケースmenYS": 24032,
               "名刺入れmenYS": 48374, "小銭入れmenYS": 69568}
SHARED = {48241, 24032}

def preset_leaf(preset):
    # B方式のブランド接頭辞と、複数ID時の末尾 #ID に対応。
    name = re.sub(r"#\d+$", "", preset or "")
    return next((leaf for key, leaf in PRESET_ITEM.items() if name.endswith(key)), None)


def brands(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT m.vendor_brand_id, b.default_brand_en
            FROM mst.brand_category_groups g
            JOIN mst.presets_brand b ON b.brand_id=g.brand_id
            JOIN mst.vendor_brand_map m ON m.brand_id=b.brand_id
            WHERE g.category_group=N'財布メンズ' AND b.is_active=1 AND b.is_publish_blocked=0
              AND m.vendor_name=N'Yahoo!ショッピング' AND m.is_active=1
              AND NULLIF(b.default_brand_en,N'') IS NOT NULL
              AND (NOT EXISTS (SELECT 1 FROM mst.brand_category_group_vendors x
                    WHERE x.brand_id=g.brand_id AND x.category_group=g.category_group)
                OR EXISTS (SELECT 1 FROM mst.brand_category_group_vendors x
                    WHERE x.brand_id=g.brand_id AND x.category_group=g.category_group
                    AND x.vendor_name=m.vendor_name))
        """)
        return {str(i): name.strip() for i, name in cur.fetchall() if int(i or 0) not in (0, 38074)}

def mens_title(title):
    text = unicodedata.normalize("NFKC", title or "")
    return bool(re.search(r"メンズ|男性用|紳士|男女兼用|ユニセックス|\b(?:men(?:'s|s)?|unisex)\b", text, re.I))

def mens_item(item):
    genders = {str(v.get("setId")) for spec in item.get("specList") or []
               if isinstance(spec, dict) and str(spec.get("id")) == "55"
               for v in spec.get("valueList") or [] if isinstance(v, dict)}
    return "413" in genders if genders else mens_title(item.get("name"))

def check_detail(conn, preset, rec):
    leaf = preset_leaf(preset)
    genres = rec.get("ys_genre_ids") or []
    mens = rec.get("ys_mens_item") if leaf in SHARED else 2495 in genres
    if not leaf or leaf not in genres or not mens:
        return None, ("NG(カテゴリー不一致)", "革小物の種類・メンズ区分を確認できない")
    brand = brands(conn).get(rec.get("ys_registered_brand_id"))
    if not brand:
        return None, ("保留(ブランド対象外)", "革小物の対象ブランドIDを確認できない")
    return brand, None

def matches_list_category(category_id, path, item):
    leaf = SEARCH_TO_ITEM[category_id]
    if not path or path[-1] != str(leaf):
        return False
    if leaf in SHARED:
        return mens_item(item)
    return "2495" in path

def list_brand(item, allowed):
    if item.get("isNoRegisterBrand"):
        return None
    return allowed.get(str(item.get("brandId") or ""))
