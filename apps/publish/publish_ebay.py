# -*- coding: utf-8 -*-
# publish_ebay.py — listings / vendor_item 対応（Shops/通常 両対応・processing_by方式, Py3.8/3.9互換）

from __future__ import annotations

# =========================
# Standard library
# =========================
import json
import random
import re
import unicodedata
import sys
import traceback
import time
import socket
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
import os
from dotenv import load_dotenv
import boto3
from datetime import timedelta  # 追加（mainのstateで使う）
from dataclasses import dataclass
from playwright.sync_api import sync_playwright
from selenium import webdriver
from PIL import Image
from io import BytesIO
import requests

# =========================
# Third-party
# =========================
import pyodbc

# =========================
# sys.path bootstrap: file-direct run safe
# =========================
# このファイル: D:\apps_nostock\apps\publish\publish_ebay.py
# プロジェクトルート: D:\apps_nostock  ← parents[2]
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

# =========================
# Local (project)
# =========================
from apps.common.utils import (
    compute_start_price_usd,
    generate_ebay_description,
    get_sql_server_connection,
    send_mail,
    translate_to_english,
    get_openai_client,
    log_listings_change,
)
from apps.common.process_watchdog import (
    kill_own_descendants_and_exit,
    playwright_driver_is_dead,
    playwright_driver_monitor,
    set_exit_context,
    set_exit_report,
    start_watchdog,
)

from apps.adapters.ebay_api import (
    AccountListingBlockedError, ApiHandledError, ListingLimitError, ListingStateUnknownError, post_one_item,
    OrphanRepublishPendingError, retry_orphan_republish, get_orphan_offer_payload, _orphan_log,
)
from apps.adapters.mercari_search import fetch_active_presets
from apps.adapters.mercari_item_status import (
    MercariItemUnavailableError,
    mark_vendor_item_unavailable,
)
from apps.adapters.mercari_item_status import fetch_shops_api_data,fetch_mercari_api_data,_parse_status_from_res,detect_status_from_mercari_shops
from apps.adapters.rakuma_item_status import parse_detail_rakuma, RakumaItemUnavailableError, is_rakuma_update_too_old
from apps.inventory import rakuma_lane as lane, source_methods as sm
from apps.adapters import web_transport
from contextlib import nullcontext

from apps.adapters import rakuma_outage
from apps.common import policy_event
from apps.adapters.rakuma_outage import RakumaHttpError
from apps.adapters import yahoo_fleamarket as yahoo
from apps.common import yahoo_shopping as ys
from apps.common import ys_mens_goods as goods
from apps.publish import listing_class
from apps.publish.listing_images import select_listing_images, upload_upscaled_image
from apps.publish.ys_images import select_ys_images
from apps.publish.material_check import (
    adjust_title_materials, check_material_with_cache, description_material_note, ensure_title_labels, material_labels,
)
from apps.publish.counterfeit_check import counterfeit_reason, fix_faux_material_en, authenticity_hold, AUTH_HOLD
from apps.publish import card_listing_check, source_checks
from apps.common import card_games
from apps.publish import brand_check
from apps.publish.novelty_check import novelty_reason
from apps.publish import ivory_check
from apps.common import listing_block
from apps.common import watch_check
from apps.common import external_contact
from apps.common import fcc_id as fcc
from apps.common import fcc_lookup
from datetime import datetime

# ========= 固定値／運用設定 =========
IMG_LIMIT     = 20
BATCH_COMMIT  = 10
MAX_PARALLEL_PC = 8  # 1アカウントあたりの最大同時稼働PC数
PIC_LIMIT=20

# ========= NG打刻・スキップ関連定義 =========
NG_HEADS_FOR_TIMESTAMP: Set[str] = {
    "古い更新",
    "計算価格が範囲外",
}

HEADS_FOR_7DAY_SKIP: Set[str] = {
    "古い更新",
    "計算価格が範囲外",
}

# ========= トレカ（鑑定済みカード）Condition 関連定義 =========
# eBay get_item_condition_policies（categoryId=183454）で確認した実際の conditionDescriptorValueId。
# 鑑定機関の略称 → conditionDescriptorValues[].conditionDescriptorValueId (descriptor 27501: Professional Grader)
CARD_GRADER_VALUE_IDS: Dict[str, str] = {
    "PSA": "275010",
    "BCCG": "275011",
    "BVG": "275012",
    "BGS": "275013",
    "CGC": "275015",
    "SGC": "275016",
    "KSA": "275017",
    "GMA": "275018",
    "HGA": "275019",
    "ISA": "2750110",
    "PCA": "2750111",
    "GSG": "2750112",
    "PGS": "2750113",
    "MNT": "2750114",
    "TAG": "2750115",
    "RCG": "2750117",
    "PCG": "2750118",
    "ACE": "2750119",
    "CGA": "2750120",
    "TCG": "2750121",
    "ARK": "2750122",
    "ARS": "2750123",  # EBAY_US 183454 Other。Yの照合済み単品限定。
    "AGS": "2750124",
    "DSG": "2750125",
    "GRAAD": "2750127",
}

# ========= トレカ: eBay "Game" aspect 値マッピング =========
# default_brand_en (mst.presets_lookup) → eBay aspects["Game"] の有効値
CARD_BRAND_TO_GAME: Dict[str, str] = {
    "Pokemon":    "Pokémon TCG",
    "Pokémon":   "Pokémon TCG",
    "Yu-Gi-Oh!": "Yu-Gi-Oh! TCG",
    "Konami":    "Yu-Gi-Oh! TCG",
}

# グレード数値 → conditionDescriptorValueId (descriptor 27502: Grade)
CARD_GRADE_VALUE_IDS: Dict[str, str] = {
    "10": "275020",
    "9.5": "275021",
    "9": "275022",
    "8.5": "275023",
    "8": "275024",
    "7.5": "275025",
    "7": "275026",
    "6.5": "275027",
    "6": "275028",
    "5.5": "275029",
    "5": "2750210",
    "4.5": "2750211",
    "4": "2750212",
    "3.5": "2750213",
    "3": "2750214",
    "2.5": "2750215",
    "2": "2750216",
    "1.5": "2750217",
    "1": "2750218",
}

_CARD_GRADE_TEXT_RE = re.compile(r"^([A-Za-z]{2,6})\s*([0-9]+(?:\.[0-9])?)$")

def parse_card_grade_text(text: str) -> Tuple[Optional[str], Optional[str]]:
    """
    「グレード」属性の values[0].text（例: "PSA10" / "BGS 9.5"）から
    鑑定機関の略称とグレード数値を抽出する。解析できない場合は (None, None)。
    """
    s = (text or "").strip().upper()
    m = _CARD_GRADE_TEXT_RE.match(s)
    if not m:
        return None, None
    return m.group(1), m.group(2)

def ars_listing_title(title, attrs):
    grade = next(a["values"][0]["text"] for a in attrs if a.get("text") == "グレード")
    body = re.sub(r"(?<![A-Z])ARS\s*\d+\b", "", title, flags=re.I).strip()
    return smart_truncate80(f"{grade} {body}")


def build_card_condition_fields(item_attributes: List[Dict[str, Any]]) -> Tuple[str, List[Dict[str, Any]]]:
    """
    トレカの item_attributes から *ConditionID と conditionDescriptors を組み立てる。

    - 「グレード」属性が存在しない → 未鑑定（4000 / Card Condition = Lightly Played (Excellent) 固定）
    - 「グレード」属性が存在し、values[0].text が "PSA10" 等の形式で解析できる
        → 鑑定済み（2750 / Professional Grader + Grade）
    - 「グレード」属性が存在するが解析できない（未知の鑑定機関表記など）
        → タイトル/説明文は見ずに安全側に倒し、未鑑定（4000）として扱う
    """
    grade_attr = next((a for a in (item_attributes or []) if a.get("text") == "グレード"), None)

    if grade_attr:
        values = grade_attr.get("values") or []
        grade_text = (values[0].get("text") if values else "") or ""
        grader_abbr, grade_num = parse_card_grade_text(grade_text)
        grader_value_id = CARD_GRADER_VALUE_IDS.get(grader_abbr or "")
        grade_value_id = CARD_GRADE_VALUE_IDS.get(grade_num or "")

        if grader_value_id and grade_value_id:
            return "2750", [
                {"name": "27501", "values": [grader_value_id]},
                {"name": "27502", "values": [grade_value_id]},
            ]

        print(f"[WARN] トレカ グレード解析失敗: text={grade_text!r} → 未鑑定として処理")

    return "4000", [{"name": "40001", "values": ["400015"]}]

def is_fatal_renderer_error(e: Exception) -> bool:
    # Playwright の driver(node) が死んだ後の例外は、個別商品のエラーではなく
    # プロセス全体の致命エラーとして扱う。driver 死亡後は sync API の2回目以降の呼び出しが
    # 例外も出さず CPU100% で永久に空回りする（Playwright 1.58 で再現確認済み。2026-07-10 に
    # x210-131-209-232 で81日間残ったゾンビの原因候補）ため、処理を続けてはいけない。
    # driver 死亡直後の1回目の例外は playwright の Error ではなく素の Exception
    # （"Connection closed while reading from the driver"）で来るため、例外の型や文言ではなく
    # driver の生死で判定する。browser/context/page 側だけが落ちた場合（driver は生存）は
    # 商品ごとに browser を起動し直すので処理を継続できる。
    if playwright_driver_is_dead():
        return True

    s = str(e).lower()

    return (
        "timed out receiving message from renderer" in s
        or "unable to receive message from renderer" in s
        or ("disconnected" in s and "renderer" in s)
        or "chrome not reachable" in s
        or "httpconnectionpool(host='localhost'" in s
        or "read timed out" in s
    )

class FatalRendererError(Exception):
    pass


def is_selenium_driver_connection_refused(e: Exception) -> bool:
    """
    Selenium の chromedriver が既に終了していて、localhost の chromedriver へ接続できない（接続拒否）。
    例: HTTPConnectionPool(host='localhost', port=63481): Max retries exceeded with url: /session/.../url
        (Caused by NewConnectionError(... [WinError 10061] ...))   ※Linux は [Errno 111] Connection refused
    Playwright は localhost の HTTP を使わないので、この形は Selenium（メルカリshops）だけで起きる。
    応答が無い（read timed out）場合は含めない（chromedriver が固まっている可能性があり、従来どおり致命扱い）。
    """
    s = str(e)
    return "host='localhost'" in s and "NewConnectionError" in s


class SeleniumDriverDeadError(Exception):
    """メルカリshops の確認中に chromedriver が死んでいた。呼び出し側で driver を捨てて作り直す。"""
    pass


# ========= プロセスが処理を進められなくなった時の自己終了 =========
# 仕組みは apps/common/process_watchdog.py（check_remaining_ebay と共通）。
# exit code は 0/10 以外なので VPS の publish_ebay_loop.sh が15秒後に新しい publish_ebay を起動する。

# 1商品の処理（ブラウザ起動〜解析〜出品〜ブラウザ終了）の上限秒数。
# 2026-09-30 の実測（4,668件）は p50=16秒 / p99=35秒 / p99.9=57秒 / 最大77秒で、120秒超は0件。
# 一方、処理中の個々の通信にも長いタイムアウトがあり（Selenium 120秒、OpenAI クライアントは
# タイムアウト未指定で既定600秒×再試行2回）、それらが正常に時間切れするまでは止めたくない。
# 30分は実測最大の20倍以上かつ OpenAI 1呼び出し分の最悪時間を上回るため、
# これを超えた場合は「処理が進まなくなった」とみなす。
ITEM_WATCHDOG_TIMEOUT_SEC = 30 * 60

# 自己終了の記録（理由・終了コード・担当アカウント/SKU・全スレッドのスタック）。異常終了時だけ追記される。
EXIT_REPORT_PATH = _PROJECT_ROOT / "logs" / "publish_ebay_exit.log"

# 画面出力の保存先。ローカルは publish_manager.py（logs/publish_ebay_local_YYYYMMDD.log）、
# VPS は publish_ebay_loop.sh（logs/publish_ebay/publish_ebay_YYYYMMDD.log）が設定する
CONSOLE_LOG_PATH_ENV = "PUBLISH_EBAY_LOG_PATH"


# ========= 詳細解析（Shops / 通常） =========
def parse_detail_shops(page, url: str, preset: str, vendor_name: str, driver,
                       found: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    メルカリShops:
    状態判定 → Selenium
    データ取得 → Playwright(API)

    found: API から取れた値を、この関数が例外で終わっても呼び出し側が使えるよう入れておく
    （今は seller_id。画像不足などで解析失敗にしても trx.vendor_item にショップIDを残すため）。
    """
    import time
    
    # =========================
    # ① 状態判定（Selenium）
    # =========================
    if driver is None:
        from apps.adapters.mercari_item_status import shops_browser_status
        (status, price), res = shops_browser_status(page, url.rstrip("/").rsplit("/", 1)[-1])
        if status == "判定不可":
            raise ValueError("Shopsの在庫状態が不明")
    else:
        driver.get(url)
        status, price = detect_status_from_mercari_shops(driver)

    if status != "販売中":
        raise MercariItemUnavailableError(status)

    # =========================
    # ② API取得（Playwright）
    # =========================    
    print("[DEBUG] waiting API...", datetime.now().strftime("%H:%M:%S"))
    if driver is not None:
        res = fetch_shops_api_data(page, url)[0]
    print("[DEBUG] API取得完了", datetime.now().strftime("%H:%M:%S"))
    
    # ❌ ここで削除判定しない（Seleniumに任せる）
    if res is None:
        raise Exception("API取得失敗")  # ← retry対象

    detail = res.get("productDetail", {})
    shop = detail.get("shop", {})
    variants = res.get("variants", [])
    if found is not None:
        found["seller_id"] = shop.get("name", "")

    update_time_str = res.get("updateTime")
    vendor_updated_at = datetime.fromisoformat(update_time_str.replace("Z", "+00:00")) if update_time_str else None

    create_time_str = res.get("createTime")
    vendor_created_at = datetime.fromisoformat(create_time_str.replace("Z", "+00:00")) if create_time_str else None

    if variants:
        return {
            "vendor_name": vendor_name,
            "title_jp": res.get("displayName"),
            "title_en": "",
            "price": int(res.get("price", 0)),
            "vendor_created_at": vendor_created_at,
            "vendor_updated_at": vendor_updated_at,
            "shipping_region": detail.get("shippingFromArea", {}).get("displayName", ""),
            "shipping_days": detail.get("shippingDuration", {}).get("displayName", ""),
            "seller_id": shop.get("name", ""),
            "seller_name": shop.get("displayName", ""),
            "rating_count": int(shop.get("shopStats", {}).get("reviewCount", 0)),
            "num_likes": int((detail.get("productStats") or {}).get("likesCount", 0)),
            "images": [],
            "preset": preset,
            "description": detail.get("description", ""),
            "description_en": "",
            "item_attributes": detail.get("item_attributes", []),
            "is_variant": True,
            "variants": variants,
        }

    filtered_images, upscale_images = select_listing_images(detail.get("photos", []) or [])
    if not filtered_images:
        raise Exception("no valid images (all <500px or error)")

    return {
        "vendor_name": vendor_name,
        "title_jp": res.get("displayName"),
        "title_en": "",
        "price": int(res.get("price", 0)),  # ← JSON優先
        "vendor_created_at": vendor_created_at,
        "vendor_updated_at": vendor_updated_at,
        "shipping_region": detail.get("shippingFromArea", {}).get("displayName", ""),
        "shipping_days": detail.get("shippingDuration", {}).get("displayName", ""),
        "seller_id": shop.get("name", ""),
        "seller_name": shop.get("displayName", ""),
        "rating_count": int(shop.get("shopStats", {}).get("reviewCount", 0)),
        "num_likes": int((detail.get("productStats") or {}).get("likesCount", 0)),
        "images": filtered_images,
        "upscale_images": upscale_images,
        "preset": preset,
        "description": detail.get("description", ""),
        "description_en": "",
        "item_attributes": detail.get("item_attributes", []),
        # 種別・グレード等の属性（productDetail.variants[0].attributes をメルカリの item_attributes の形にしたもの）。
        # トレカの出品前判定（card_listing_check）だけで使う。item_attributes に入れると素材判定等の入力も
        # 変わるので分けている（2026-11-24）。
        "card_attributes": card_listing_check.shops_attributes_to_item_attributes(detail),
        "is_variant": False,
        "variants": [],
    }


def parse_detail_personal(page, url: str, preset: str, vendor_name: str,
                          found: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    【Newer Version】通常メルカリ: Playwright(API) 1回で全データを解析。
    Seleniumを使わず、JSONから直接「39分前」や「セラー評価」を抽出します。

    found: parse_detail_shops と同じ（API から取れた seller_id を、例外で終わっても残す）。
    """
    # 1. APIからJSONデータを取得
    res, _ = fetch_mercari_api_data(page, url)
    if not res or res.get("result") != "OK":
        if res and _parse_status_from_res(res)[0] == "削除":
            raise MercariItemUnavailableError("削除")
        raise ValueError("商品詳細の有効な応答なし")
    
    # 2. ステータスチェック
    status, _ = _parse_status_from_res(res)
    if status != "販売中":
        raise MercariItemUnavailableError(status)
    
    item = res.get("data", {})
    if found is not None:
        found["seller_id"] = str(item.get("seller", {}).get("id", ""))

    updated = item.get("updated")

    vendor_updated_at = None
    if updated:
        vendor_updated_at = datetime.fromtimestamp(updated)

    created = item.get("created")
    vendor_created_at = None
    if created:
        vendor_created_at = datetime.fromtimestamp(created)

    filtered_images, upscale_images = select_listing_images(item.get("photos", []) or [])
    if not filtered_images:
        raise Exception("no valid images (all <500px or error)")

    # 4. rec の組み立て
    return {
        "vendor_name": vendor_name,
        "title_jp": item.get("name"),
        "title_en": "",
        "price": int(item.get("price", 0)),
        "vendor_created_at": vendor_created_at,
        "vendor_updated_at": vendor_updated_at,   #
        "shipping_region": item.get("shipping_from_area", {}).get("name", ""),
        "shipping_days": item.get("shipping_duration", {}).get("name", ""),
        "seller_id": str(item.get("seller", {}).get("id", "")),
        "seller_name": item.get("seller", {}).get("name", ""),
        "rating_count": int(item.get("seller", {}).get("num_ratings", 0)),
        "num_likes": int(item.get("num_likes", 0)),
        "images": filtered_images,
        "upscale_images": upscale_images,
        "preset": preset,
        "description": item.get("description", ""),
        "description_en": "",
        "item_attributes": item.get("item_attributes", []),
    }

# ========= DB I/O =========
def _none_if_blank(s: Any) -> Optional[str]:
    if s is None:
        return None
    if not isinstance(s, str):
        s = str(s)
    s = s.strip()
    return s if s else None

UPSERT_VENDOR_ITEM_SQL = """
MERGE INTO [trx].[vendor_item] WITH (HOLDLOCK) AS tgt
USING (
    VALUES (?,?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
) AS src (
    vendor_name, vendor_item_id,
    title_jp, title_en,
    description, description_en,
    price,
    vendor_created_at,
    vendor_updated_at,
    last_updated_str,
    shipping_region, shipping_days,
    seller_id, num_likes,
    preset, vendor_page,
    image_url1, image_url2, image_url3, image_url4, image_url5,
    image_url6, image_url7, image_url8, image_url9, image_url10,
    image_url11, image_url12, image_url13, image_url14, image_url15,
    image_url16, image_url17, image_url18, image_url19, image_url20,
    listing_head, listing_detail,
    item_condition_id
)
ON (tgt.vendor_name = src.vendor_name AND tgt.vendor_item_id = src.vendor_item_id)
WHEN MATCHED THEN
    UPDATE SET
        title_jp         = COALESCE(src.title_jp, tgt.title_jp),
        title_en         = COALESCE(src.title_en, tgt.title_en),
        description      = COALESCE(src.description, tgt.description),
        description_en   = COALESCE(src.description_en, tgt.description_en),

        last_updated_str = COALESCE(src.last_updated_str, tgt.last_updated_str),
        shipping_region  = COALESCE(src.shipping_region, tgt.shipping_region),
        shipping_days    = COALESCE(src.shipping_days, tgt.shipping_days),
        seller_id        = COALESCE(src.seller_id, tgt.seller_id),
        num_likes        = src.num_likes,
        image_url1       = COALESCE(src.image_url1, tgt.image_url1),
        image_url2       = COALESCE(src.image_url2, tgt.image_url2),
        image_url3       = COALESCE(src.image_url3, tgt.image_url3),
        image_url4       = COALESCE(src.image_url4, tgt.image_url4),
        image_url5       = COALESCE(src.image_url5, tgt.image_url5),
        image_url6       = COALESCE(src.image_url6, tgt.image_url6),
        image_url7       = COALESCE(src.image_url7, tgt.image_url7),
        image_url8       = COALESCE(src.image_url8, tgt.image_url8),
        image_url9       = COALESCE(src.image_url9, tgt.image_url9),
        image_url10      = COALESCE(src.image_url10, tgt.image_url10),
        image_url11      = COALESCE(src.image_url11, tgt.image_url11),
        image_url12      = COALESCE(src.image_url12, tgt.image_url12),
        image_url13      = COALESCE(src.image_url13, tgt.image_url13),
        image_url14      = COALESCE(src.image_url14, tgt.image_url14),
        image_url15      = COALESCE(src.image_url15, tgt.image_url15),
        image_url16      = COALESCE(src.image_url16, tgt.image_url16),
        image_url17      = COALESCE(src.image_url17, tgt.image_url17),
        image_url18      = COALESCE(src.image_url18, tgt.image_url18),
        image_url19      = COALESCE(src.image_url19, tgt.image_url19),
        image_url20      = COALESCE(src.image_url20, tgt.image_url20),
        prev_price       = CASE
                             WHEN src.price IS NOT NULL AND tgt.price <> src.price THEN tgt.price
                             ELSE tgt.prev_price
                           END,
        price            = COALESCE(src.price, tgt.price),
        vendor_created_at = COALESCE(tgt.vendor_created_at, src.vendor_created_at),
        vendor_updated_at = COALESCE(src.vendor_updated_at, tgt.vendor_updated_at),
        status           = N'販売中',
        preset           = COALESCE(src.preset, tgt.preset),
        vendor_page      = COALESCE(src.vendor_page, tgt.vendor_page),
        last_checked_at  = SYSDATETIME(),
        -- 詳細解析で取れた有効な状態だけ書く（NULL では既存の値を消さない。upsert_vendor_item 参照）
        item_condition_id = COALESCE(src.item_condition_id, tgt.item_condition_id),

        [出品状況]       = COALESCE(src.listing_head, tgt.[出品状況]),
        [出品状況詳細] = CASE
            WHEN src.listing_head = N'出品' THEN N''
            ELSE COALESCE(src.listing_detail, tgt.[出品状況詳細])
        END,
        last_ng_at = CASE
            WHEN src.listing_head = N'出品' THEN NULL
            WHEN src.listing_head IN (N'保留(トレカ確認)', N'古い更新', N'計算価格が範囲外',N'NG(セラー評価)') THEN SYSDATETIME()
            ELSE NULL
        END
WHEN NOT MATCHED THEN
    INSERT (
        vendor_name, vendor_item_id,
        title_jp, title_en, title_en_bk,
        description, description_en,
        price,vendor_created_at,vendor_updated_at,
        last_updated_str, shipping_region, shipping_days, seller_id, num_likes,
        preset, vendor_page,
        image_url1, image_url2, image_url3, image_url4, image_url5,
        image_url6, image_url7, image_url8, image_url9, image_url10,
        created_at, last_checked_at, prev_price, status,
        image_url11, image_url12, image_url13, image_url14, image_url15,
        image_url16, image_url17, image_url18, image_url19, image_url20,
        [出品状況], [出品状況詳細],
        last_ng_at,
        item_condition_id
    )

    VALUES (
        src.vendor_name,
        src.vendor_item_id,
        src.title_jp,
        src.title_en,
        src.title_en,
        src.description,
        src.description_en,
        src.price,
        src.vendor_created_at,
        src.vendor_updated_at,
        src.last_updated_str,
        src.shipping_region,
        src.shipping_days,
        src.seller_id,
        src.num_likes,
        src.preset,
        src.vendor_page,

        -- ① まず image1〜10
        src.image_url1,
        src.image_url2,
        src.image_url3,
        src.image_url4,
        src.image_url5,
        src.image_url6,
        src.image_url7,
        src.image_url8,
        src.image_url9,
        src.image_url10,

        -- ② 次に日付系
        SYSDATETIME(),   -- created_at
        SYSDATETIME(),   -- last_checked_at
        NULL,            -- prev_price
        N'販売中',        -- status

        -- ③ そのあと image11〜20
        src.image_url11,
        src.image_url12,
        src.image_url13,
        src.image_url14,
        src.image_url15,
        src.image_url16,
        src.image_url17,
        src.image_url18,
        src.image_url19,
        src.image_url20,

        -- ④ 最後
        COALESCE(src.listing_head, N''),
        COALESCE(src.listing_detail, N''),

        CASE
            WHEN src.listing_head IN (N'保留(トレカ確認)', N'古い更新', N'計算価格が範囲外', N'NG(セラー評価)')
            THEN SYSDATETIME()
            ELSE NULL
        END,
        src.item_condition_id
    )
    
OUTPUT
    $action                 AS action,
    inserted.vendor_item_id AS vendor_item_id,
    deleted.price           AS old_price,
    inserted.price          AS new_price,
    inserted.status         AS status;
"""

def upsert_vendor_item(conn, rec: Dict[str, Any]):
    imgs = (rec.get("images") or [])
    imgs = (imgs + [None] * 20)[:20]

    preset_val  = _none_if_blank(rec.get("preset"))
    vendor_page = rec.get("vendor_page")

    title_jp = _none_if_blank(rec.get("title_jp"))
    title_en = _none_if_blank(rec.get("title_en"))
    desc_jp  = _none_if_blank(rec.get("description"))
    desc_en  = _none_if_blank(rec.get("description_en"))

    last_updated_str = _none_if_blank(rec.get("last_updated_str"))
    shipping_region  = _none_if_blank(rec.get("shipping_region"))
    shipping_days    = _none_if_blank(rec.get("shipping_days"))
    seller_id        = _none_if_blank(rec.get("seller_id"))

    vendor_created_at = rec.get("vendor_created_at")
    vendor_updated_at = rec.get("vendor_updated_at")

    price_val = rec.get("price")
    if price_val is not None:
        try:
            price_val = int(price_val)
        except Exception:
            price_val = None

    num_likes = rec.get("num_likes")
    try:
        num_likes = int(num_likes)
    except Exception:
        num_likes = 0


    listing_head   = _none_if_blank(rec.get("listing_head"))
    listing_detail = _none_if_blank(rec.get("listing_detail"))
    # 一覧更新で price / last_checked_at が変わっても、直近の詳細判定と比較できるようにする。
    if listing_head == source_checks.HOLD and price_val is not None:
        listing_detail = f"{listing_detail or ''} |判定時価格={price_val}"

    # 商品状態はラクマだけ保存する（2026-11-19）。ラクマは検索一覧で状態が取れず、詳細解析
    # (parse_detail_rakuma)の値を保存しないと vendor_item が全件 NULL のままで、候補関数⑧で
    # 新品かどうかを判断できない。parse_detail_rakuma の値は 1〜6 か None（状態欄なし・未知の表記）で、
    # None では既存の値を残す（SQL 側は COALESCE）。他の仕入先は従来どおり None（検索で保存した値を変えない）。
    # 出品直前の判定は保存値ではなく、その時の詳細解析の値を使う（4.6）。
    item_condition_id = rec.get("item_condition_id") if rec["vendor_name"] in ("ラクマ", YS_VENDOR_NAME) else None

    params = (
        rec["vendor_name"],
        rec["vendor_item_id"],

        title_jp,
        title_en,
        desc_jp,
        desc_en,

        price_val,
        vendor_created_at,
        vendor_updated_at,

        last_updated_str,
        shipping_region,
        shipping_days,
        seller_id,
        num_likes,

        preset_val,
        vendor_page,

        *imgs,

        listing_head,
        listing_detail,
        item_condition_id,
    )

    with conn.cursor() as cur:
        cur.execute(UPSERT_VENDOR_ITEM_SQL, params)
        _ = cur.fetchall()




RECORD_LISTING_DEADLOCK_WAITS = [0, 1, 3, 6]
# 出品成功の記録で、DB への接続・通信の失敗も再試行する（2026-11-25）。
# 11/16 谷川② 227616250122 は eBay に出品できた直後の接続で 08001（Login timeout）になり、記録されないまま
# 「出品失敗(未分類)」として再出品候補に戻っていた。再試行するのは DB への書き込みだけで、eBay への出品はしない。
RECORD_LISTING_RETRY_WAITS = [0, 2, 5, 15, 30, 60]
_DB_CONNECTION_SQLSTATES = ("08001", "08S01", "08004", "HYT00", "HYT01")


def _is_deadlock_error(e: Exception) -> bool:
    return isinstance(e, pyodbc.Error) and (
        (e.args and e.args[0] == "40001") or "(1205)" in str(e)
    )


def _is_db_connection_error(e: Exception) -> bool:
    return isinstance(e, pyodbc.Error) and bool(e.args) and e.args[0] in _DB_CONNECTION_SQLSTATES


def record_ebay_listing(listing_id: str, account_name: str, vendor_item_id: str, vendor_name: str,
                        start_price: float, is_collectibles=None, ys_lt=None):
    """
    出品成功時の trx.listings 登録と、商品の区分の月間無料出品残数(listing_left / listing_left_collectibles)の減算、
    区分の当日の出品数が目標(post_target / post_target_collectibles)に達した場合の区分の終了理由
    (close_reason / close_reason_collectibles)='DONE' を、1つのトランザクションで行う。
    以前は登録と減算が別トランザクションで、減算側がデッドロック(1205)で失敗すると
    登録だけ残って残数が減らず、eBayの残数とずれていた（2026-10-16 谷川④ 137847598624）。
    デッドロック・DB への接続や通信の失敗は、RECORD_LISTING_RETRY_WAITS の間隔で DB への記録だけを再試行する。
    毎回、先にその listing_id が登録済みかを確かめる（前回の commit が実は成功していた場合）。登録と減算は
    同じトランザクションなので、登録済みなら減算も済んでおり、何もせずに終える（二重登録・二重減算にならない）。
    登録済みの行のアカウント・商品が違う場合と、再試行しても記録できない場合・再試行しないエラーの場合は、
    eBayには出品済みのため、出品失敗として再出品されないよう ListingStateUnknownError を送出する
    （呼び出し元で出品不可にして通知）。
    """
    if not listing_id:
        return

    last_error = None
    for wait in RECORD_LISTING_RETRY_WAITS:
        if wait:
            time.sleep(wait)
        conn = None
        left = None
        try:
            conn = get_sql_server_connection()
            with conn.cursor() as cur:
                cur.execute("SELECT account, vendor_item_id FROM trx.listings WHERE listing_id = ?", listing_id)
                existing = cur.fetchone()
                if existing:
                    conn.commit()
                    if (existing[0], existing[1]) != (account_name, vendor_item_id):
                        raise ListingStateUnknownError(
                            -1, f"出品成功(listing_id={listing_id})だが trx.listings に別の出品として登録済み "
                                f"(account={existing[0]} sku={existing[1]})")
                    print(f"[RECORD_LISTING_EXISTS] acct={account_name} listing_id={listing_id} sku={vendor_item_id} "
                          f"→ 登録済みのため記録・残数の減算はしない", flush=True)
                    return
                cur.execute("""
INSERT INTO [trx].[listings]
    ([listing_id], [start_time], [account], [vendor_item_id], [vendor_name], [start_price], [is_deleted], [ys_handling_days])
VALUES
    (?, SYSDATETIME(), ?, ?, ?, ?, 0, ?);
""", (listing_id, account_name, vendor_item_id, vendor_name, start_price, ys_lt))
                # 月間無料出品残数は商品の区分（Collectibles／非Collectibles）の列から1件減らす
                cls = listing_class.class_of(is_collectibles)
                left_col = listing_class.LEFT_COL[cls]
                cur.execute(f"""
                    UPDATE mst.ebay_accounts
                    SET {left_col} = {left_col} - 1
                    OUTPUT '{left_col}', inserted.{left_col}
                    WHERE account = ?
                """, account_name)
                left = cur.fetchone()

                # 投稿成功直後、その場で区分の当日COUNTを再取得し、区分の目標に到達済みならその区分をDONEにする。
                # close_reasonがLIMIT中でも上書き対象に含めるのは、このworkerの投稿が
                # 確定する前に別workerが実際のeBay制限でLIMITを書いていた場合でも、
                # target到達という事実が判明した時点で必ずDONEへ昇格させるため。
                close_col = listing_class.CLOSE_COL[cls]
                target_col = listing_class.TARGET_COL[cls]
                cur.execute(f"""
                    UPDATE mst.ebay_accounts
                    SET {close_col} = 'DONE'
                    WHERE account = ?
                      AND ({close_col} IS NULL OR {close_col} = 'LIMIT')
                      AND {listing_class.today_count_sql('?', cls)} >= ISNULL({target_col}, 0)
                """, (account_name, account_name))
            conn.commit()
        except ListingStateUnknownError:
            raise
        except Exception as e:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            if not (_is_deadlock_error(e) or _is_db_connection_error(e)):
                raise ListingStateUnknownError(
                    -1, f"出品成功(listing_id={listing_id})だがDB記録・残数減算に失敗: {e}") from e
            last_error = e
            print(f"[RECORD_LISTING_RETRY] acct={account_name} listing_id={listing_id} sku={vendor_item_id} "
                  f"→ DB への記録だけを再実行 err={e}", flush=True)
            continue
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

        log_listings_change("INSERT", account_name, listing_id, vendor_item_id)
        print(f"[LISTING_LEFT] acct={account_name} listing_id={listing_id} {left[0] if left else '?'}={left[1] if left else '?'}")
        return

    raise ListingStateUnknownError(
        1205 if _is_deadlock_error(last_error) else -1,
        f"出品成功(listing_id={listing_id})だがDB記録・残数減算が{len(RECORD_LISTING_RETRY_WAITS)}回とも失敗: {last_error}"
    )


def _truncate_for_db(s: str, limit: int) -> str:
    s = (s or "").strip()
    return s if len(s) <= limit else s[:max(0, limit-1)] + "…"

# ===== タイトルルール / 文字列補助 =====
# (pattern, replacement, category_id_ebay)。category_id_ebay が None のルールは全カテゴリー、
# 値があるルールはその eBay カテゴリーの出品だけに適用する（2026-12-02 列を追加。トレカ単品 183454 の Unopened 削除）。
TITLE_RULES: List[Tuple[str, str, Optional[str]]] = []

def load_title_rules(conn) -> List[Tuple[str, str, Optional[str]]]:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT rule_id, pattern, replacement, category_id_ebay
              FROM mst.title_replace_rules
             WHERE pattern IS NOT NULL AND LTRIM(RTRIM(pattern)) <> N''
             ORDER BY rule_id
        """)
        rows = cur.fetchall()
    rules: List[Tuple[str, str, Optional[str]]] = []
    for _id, pat, rep, cat in rows:
        pat = (pat or "").strip()
        rep = (rep or "")
        cat = (cat or "").strip() or None
        if pat:
            rules.append((pat, rep, cat))
    return rules

def clean_for_ebay(text: str) -> str:
    if not text:
        return ""
    s = text
    s = re.sub(r"https?://\S+", "", s)
    s = re.sub(r"\bwww\.\S+", "", s)
    s = re.sub(r"\b\S+@\S+\.\S+", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s

def _replace_literal_ignorecase(text: str, old: str, new: str) -> str:
    """
    old を大文字小文字を区別せずに文字どおり置換する。
    old の先頭・末尾が英数字のときは、その側が単語の途中に当たる箇所は置換しない
    （'Portefeuille Sara' → 'Portefeuille Sarah' が既に正しい 'Sarah' を 'Sarahh' にしないように）。
    """
    if not text or not old:
        return text or ""
    head = r"(?<![A-Za-z0-9])" if old[0].isalnum() else ""
    tail = r"(?![A-Za-z0-9])" if old[-1].isalnum() else ""
    pattern = re.compile(head + re.escape(old) + tail, flags=re.IGNORECASE)
    return pattern.sub(lambda _m: new, text)

def _tidy_after_word_removal(s: str) -> str:
    """語を消した後に残る区切りを整える（"A, , B" → "A, B"、先頭・末尾の , - / : と空の括弧を消す）。"""
    s = re.sub(r"\(\s*\)|\[\s*\]|【\s*】", " ", s)
    s = re.sub(r",\s*(?:,\s*)+", ", ", s)
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r"^(?:[,/:\-]\s*)+|(?:\s*[,/:\-])+$", "", s)
    return s.strip()

def apply_title_rules_literal_ci(title_en: str, rules, category_id_ebay: Optional[str] = None) -> str:
    """
    title_replace_rules を順に適用する。カテゴリー指定のあるルールは category_id_ebay が一致する時だけ。
    カテゴリー指定のルールで変わった時だけ、消した語の前後に残る区切りを整える（全カテゴリーのルールの結果は従来どおり）。
    """
    s = title_en or ""
    scoped_changed = False
    for pat, rep, cat in rules:
        if cat is None:
            s = _replace_literal_ignorecase(s, pat, rep)
        elif cat == (category_id_ebay or ""):
            t = _replace_literal_ignorecase(s, pat, rep)
            scoped_changed = scoped_changed or t != s
            s = t
    s = re.sub(r"\s+", " ", s).strip()
    return _tidy_after_word_removal(s) if scoped_changed else s

# eBay がタイトルで拒否する表現（25019 / 2026-11-03 調査で、成功した出品には1件も無かったもの）。
#  - "like new" 系（LP_KWS_LikeNew）: 新品の検索結果に出る表現として禁止。"Excellent" に置き換える
#  - ★・ハート・絵文字などの装飾記号（LP_SNB_CutsieCharacters）: 削除する
# ×・【】・°・℃・® など意味のある記号は残す。Ivory（色名）はここでは扱わない（heavy_check_detail の 6.9 で言い換える）。
_TITLE_LIKE_NEW_RE = re.compile(
    r"[\[\(\u3010]?\s*\b(?:like|almost|near(?:ly)?)[\s\-]*new\b\s*[\]\)\u3011]?",  # [ ( 【 で囲まれていれば囲みごと
    flags=re.IGNORECASE,
)
_TITLE_TIMES_LIKE_RE = re.compile("[\u2716\u2715]")  # ✖ ✕（「A ✖ B」のコラボ表記）→ x
_TITLE_DECORATIVE_RE = re.compile(
    "["
    "\u203c\u2049"            # ‼ ⁉
    "\u25a0-\u25ff"           # ●○◆◇■□◎ などの図形
    "\u2600-\u27bf"           # ☆★♥♦♪☺ ✨❤❣✴ などの記号・絵文字
    "\u2b00-\u2bff"           # ⭐⬜ など
    "\ufe0e\ufe0f\u200d\u20e3"  # 絵文字の異体字セレクタ・結合文字（目に見えない）
    "\U0001f000-\U0001faff"   # 絵文字
    "]"
)

def sanitize_title_policy_words(title: str) -> str:
    s = _TITLE_LIKE_NEW_RE.sub(" Excellent ", title or "")
    s = _TITLE_TIMES_LIKE_RE.sub(" x ", s)
    s = _TITLE_DECORATIVE_RE.sub(" ", s)
    s = re.sub(r"\bExcellent(?:\s+Excellent\b)+", "Excellent", s, flags=re.IGNORECASE)
    s = re.sub(r"\s+", " ", s).strip()
    return re.sub(r" ([,.;:!?])", r"\1", s)

def _pair_payload(payload, group, game=None):
    # 米国183455は中古3000。数量は1セット、カード枚数は2。単品用鑑定属性は送らない。
    payload["*ConditionID"] = "3000"
    payload["C:Game"] = game or card_games.GAME[group]
    payload["C:Number of Cards"] = "2"
    payload["*Quantity"] = 1
    payload.pop("conditionDescriptors", None)
    for key in ("C:Country of Origin", "C:Type", "C:Color", "department"):
        payload.pop(key, None)
    body = re.sub(r"\b(?:PSA\s*10|(?:set|lot) of (?:two|2)|(?:two|2)[ -]card(?:s)?(?: set| lot)?)\b",
                  " ", payload["*Title"], flags=re.I)
    payload["*Title"] = smart_truncate80("PSA 10 2-Card Lot " + " ".join(body.split()).strip(" -|,"))
    payload["*Description"] = "One lot of two PSA 10 graded cards.<br>" + payload["*Description"]


def _card_title_source(title, category):
    """鑑定枚数の宣伝文句は翻訳に渡さない。単品判定には元の原文を使う。"""
    if str(category) != "183454":
        return title
    cleaned = source_checks.POPULATION.sub("", title).strip()
    return cleaned or title


def _remove_card_population(en, jp, category):
    """保存済みの誤訳も、原文の枚数と一致する場合だけ補正する。"""
    if str(category) != "183454":
        return en
    for match in source_checks.POPULATION.finditer(jp or ""):
        count = re.search(r"\d+", unicodedata.normalize("NFKC", match.group())).group()
        en = re.sub(
            rf"(?<![\w/#.,-])(?:only\s+)?(?:pop(?:ulation)?[: ]+{count}(?![\w/.])"
            rf"|{count}\s+cards?\b(?:\s+(?:worldwide|in the world|in Japan))?)",
            " ", en, flags=re.I,
        )
    return " ".join(en.split())


def finalize_title_en(title_en: str, title_jp: str = "", category_id_ebay: Optional[str] = None) -> str:
    """
    出品に使う英語タイトルの最終整形。新しく翻訳したタイトルにも、DB に保存済みのタイトルにも適用する。
      0) 素材を表す Fake を Faux / Simulated にする（Fake Pearl → Faux Pearl。2026-11-08 偽物ポリシー対策）
         GUCCI の Marmont（マーモント・マンモート）の誤訳 Mammoth を Marmont にする（2026-12-03）
      1) eBay が拒否する表現・記号の除去（sanitize_title_policy_words。記号は空白に置き換えて単語がくっつかないようにする）
      2) mst.title_replace_rules（TITLE_RULES。main() の起動時に読み込む。category_id_ebay 指定のルールはそのカテゴリーだけ）
         腕時計・懐中時計（31387・3937）の Radio Clock → Radio-Controlled Watch・World Clock → World Time 等（2026-12-03）
      2.5) 腕時計・懐中時計: Pocket Watch の重複と単独の Clock（watch_check.fix_watch_title。2026-12-03）
      3) 80文字に収める
    """
    s = _remove_card_population(title_en or "", title_jp, category_id_ebay)
    s = fix_faux_material_en(s, title_jp)
    s = ivory_check.fix_marmont(s, title_jp)
    s = sanitize_title_policy_words(s)
    s = apply_title_rules_literal_ci(s, TITLE_RULES, category_id_ebay)
    s = watch_check.fix_watch_title(s, title_jp, category_id_ebay)
    return smart_truncate80(s)

def shipping_usd_from_jpy(jpy: int, usd_jpy_rate: float) -> str:
    usd = (Decimal(jpy) / Decimal(str(usd_jpy_rate))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{usd:.2f}"

def smart_truncate80(s: str) -> str:
    s = (s or "").strip()
    if len(s) <= 80:
        return s
    cut = s[:77]
    if " " in cut and not cut.endswith(" "):
        cut = cut[: cut.rfind(" ")]
    return cut.rstrip() + "..."

def fetch_existing_title_en(conn, vendor_name: str, vendor_item_id: str) -> Optional[str]:
    sql = """
        SELECT title_en
          FROM trx.vendor_item WITH (NOLOCK)
         WHERE vendor_name = ? AND vendor_item_id = ?
    """
    with conn.cursor() as cur:
        cur.execute(sql, (vendor_name, vendor_item_id))
        row = cur.fetchone()
        if not row:
            return None
        val = (row[0] or "").strip()
        return val or None

# ========= バッチコミット補助 =========
def _maybe_commit(conn, counter: int, batch: int) -> int:
    if counter >= batch:
        conn.commit()
        return 0
    return counter

def debug_render_sql(sql: str, params: list) -> str:
    def fmt(v):
        if v is None:
            return "NULL"
        if isinstance(v, str):
            return "N'" + v.replace("'", "''") + "'"
        return str(v)

    out = sql
    for p in params:
        out = out.replace("?", fmt(p), 1)
    return out

def _check_shipping_condition_values(region: Optional[str], days: Optional[str]) -> Tuple[bool, bool]:
    region = (region or "").strip()
    days   = (days or "").strip()

    if not region and not days:
        return False, False

    # bad_days = {"8〜14日で発送", "4〜7日で発送", "4~7日で発送","90日以内で発送"}
    bad_days = {"8〜14日で発送", "90日以内で発送"}

    if region == "海外":
        return True, True
    if days in bad_days:
        return True, True

    return False, True

def postprocess_common_title(jp_title: str, desc_jp: str, title_en: str) -> str:
    jp = jp_title or ""
    desc = desc_jp or ""
    t = title_en or ""

    if "未使用" not in jp and "新品" not in jp:
        t = re.sub(r"\bUnused\b", "Excellent", t, flags=re.IGNORECASE)

    if not any(k in jp or k in desc for k in ["ヴェルニ", "エナメル", "vernis"]):
        t = re.sub(r"\bVernis\b", "", t, flags=re.IGNORECASE)

    # Python・crocodile 等の素材名は、ここでは消さない（2026-11-04 まで一律に削除し、本物でも素材名を隠して出品していた）。
    # 本物の規制素材は 4.9 の素材判定で止め、柄・誤訳は adjust_title_materials で直す。
    t = re.sub(r"\s{2,}", " ", t).strip()
    return t

def postprocess_title(jp_title: str, desc_jp: str, title_en: str) -> str:
    title_en = postprocess_common_title(jp_title or "", desc_jp or "", title_en or "")
    return re.sub(r"\s+", " ", title_en or "").strip()

SQL_UPSERT_MST_SELLER = """
MERGE INTO mst.seller AS tgt
USING (VALUES (?, ?, ?, ?, ?)) AS src (vendor_name, seller_id, seller_name, rating_count, seller_id2)
ON (tgt.vendor_name = src.vendor_name AND tgt.seller_id = src.seller_id)
WHEN MATCHED THEN
    UPDATE SET
        seller_name = COALESCE(src.seller_name, tgt.seller_name),
        rating_count = COALESCE(src.rating_count, tgt.rating_count),
        seller_id2 = COALESCE(src.seller_id2, tgt.seller_id2),
        last_checked_at = CASE
                            WHEN src.rating_count IS NOT NULL THEN SYSDATETIME()
                            ELSE tgt.last_checked_at
                          END
-- ショップID正式行が既に存在する場合（統合処理 merge_numeric_seller_into_shop_row が
-- 既に完了している場合があるため）、その数字IDに対応する数字ID仮登録行を再作成しない
-- （furimawatch_1scrape.pyのSQL_UPSERT_MST_SELLER_FROM_TIMELINEと同じガード方針）。
WHEN NOT MATCHED
    AND NOT EXISTS (
        SELECT 1 FROM mst.seller s2
        WHERE s2.vendor_name = src.vendor_name
          AND s2.seller_id2 = src.seller_id
          AND s2.seller_id LIKE N'%[^0-9]%'
    )
THEN
    INSERT (vendor_name, seller_id, seller_name, rating_count, is_ng, last_checked_at, seller_id2)
    VALUES (src.vendor_name, src.seller_id, src.seller_name, src.rating_count, 0,
            CASE WHEN src.rating_count IS NOT NULL THEN SYSDATETIME() ELSE NULL END, src.seller_id2);
"""

def upsert_mst_seller_from_rec(conn, vendor_name: str, rec: dict) -> None:
    seller_id = (rec.get("seller_id") or "").strip()
    seller_name = (rec.get("seller_name") or "").strip() or None
    rating_count = rec.get("rating_count")
    # seller_id2: ラクマのみ使用（数字のユーザーID。取得できなければNone）。他vendorは常にNone。
    seller_id2 = (rec.get("seller_id2") or "").strip() or None
    with conn.cursor() as cur:
        cur.execute(SQL_UPSERT_MST_SELLER, (vendor_name, seller_id, seller_name, rating_count, seller_id2))


# ===================================================================
# ラクマ: 数字ID仮登録行 → ショップID正式行への統合
# （furimawatch_2rescrape.py の merge_numeric_seller_into_shop_row と同じロジック。
#   別アプリ・別DB接続のため実装は分かれているが、片方だけを変更すると挙動がずれるので
#   SQL・マージ方針を変更する際は必ず両方を同時に直す）。
# ===================================================================

# 削除は無条件には行わない。furimawatch_2rescrape.py側の同名フラグと合わせて
# 有効化すること（片方だけ有効化しても、もう片方のアプリ経由では削除されない）。
ENABLE_MST_SELLER_NUMERIC_DELETE = False

SELECT_MST_SELLER_FOR_MERGE_SQL = """
SELECT is_ng, is_furima_ng, seller_name, rating_count, last_checked_at
FROM mst.seller WHERE vendor_name = ? AND seller_id = ?
"""

SELECT_MST_SELLER_OTHER_SHOP_ROWS_SQL = """
SELECT seller_id FROM mst.seller WHERE vendor_name = ? AND seller_id2 = ? AND seller_id <> ?
"""

UPDATE_MST_SELLER_MERGE_SQL = """
UPDATE mst.seller
SET is_ng = ?, is_furima_ng = ?, seller_name = ?, rating_count = ?
WHERE vendor_name = ? AND seller_id = ?
"""

# WHEREが数字IDに一致する行を対象にするため、VPS複数台がほぼ同時に同じセラーを統合しても
# 2回目以降は対象0件になるだけで安全（UPDATE自体が原子的なので中途半端な付け替えは発生しない）。
UPDATE_VENDOR_ITEM_RELINK_NUMERIC_TO_SHOP_SQL = """
UPDATE trx.vendor_item
SET seller_id = ?
WHERE vendor_name = ? AND seller_id = ?
"""

# SELECTで参照0件を確認してからDELETEする2段階方式だと、確認後・削除前に別プロセスが
# 新たに参照を作る競合に弱いため、NOT EXISTSによる確認をDELETE文自体に含めて原子的に行う。
DELETE_MST_SELLER_NUMERIC_IF_UNREFERENCED_SQL = """
DELETE tgt
FROM mst.seller tgt
WHERE tgt.vendor_name = ? AND tgt.seller_id = ?
  AND NOT EXISTS (
      SELECT 1 FROM trx.vendor_item vi
      WHERE vi.vendor_name = tgt.vendor_name AND vi.seller_id = tgt.seller_id
  )
"""

# 数字ID仮登録行を「正式行としてINSERTし直してから統合する」のではなく、既存の仮登録行を
# 直接UPDATEしてショップID正式行へ昇格させる（主キーseller_idの値を数字ID→ショップIDへ
# 書き換えるだけ）。is_ng・is_furima_ngのカラムには一切触れないため、INSERT直後の
# is_ng=0窓（統合処理が追いつく前に一時的にNG情報が失われて見える状態）が発生しない。
# ショップID正式行が既に別途存在する場合はNOT EXISTSに該当せず0行のまま終わるため、
# 呼び出し元は既存の統合処理(merge_numeric_seller_into_shop_row)へフォールバックする。
# WHERE句が数字ID一致行1件だけを対象にするため、VPS複数台がほぼ同時に昇格を試みても
# 先に成功した1台以外は対象0件になるだけで安全（中途半端な昇格は発生しない）。
SQL_PROMOTE_NUMERIC_SELLER_TO_SHOP_SQL = """
UPDATE mst.seller
SET seller_id = ?,
    seller_id2 = ?,
    seller_name = COALESCE(?, seller_name),
    rating_count = COALESCE(?, rating_count),
    last_checked_at = CASE WHEN ? IS NOT NULL THEN SYSDATETIME() ELSE last_checked_at END
WHERE vendor_name = ? AND seller_id = ?
  AND NOT EXISTS (
      SELECT 1 FROM mst.seller s2 WHERE s2.vendor_name = ? AND s2.seller_id = ?
  )
"""


def promote_numeric_seller_to_shop_row(
    conn, vendor_name: str, shop_id: str, numeric_id: str,
    seller_name: Optional[str], rating_count,
) -> bool:
    """
    数字ID仮登録行(seller_id=numeric_id)を直接UPDATEし、seller_id=shop_id・
    seller_id2=numeric_idへ書き換えてショップID正式行へ昇格させる。
    is_ng・is_furima_ng・既存のseller_name/rating_count（新値がNoneの場合）は保持される。
    trx.vendor_itemの数字ID参照もショップIDへ付け替える。

    戻り値: 昇格できたか（Falseの場合、仮登録行が存在しないかショップID正式行が既に
           別途存在する。呼び出し元はmerge_numeric_seller_into_shop_row()へフォールバックすること）。
    """
    with conn.cursor() as cur:
        cur.execute(
            SQL_PROMOTE_NUMERIC_SELLER_TO_SHOP_SQL,
            (shop_id, numeric_id, seller_name, rating_count, rating_count,
             vendor_name, numeric_id, vendor_name, shop_id),
        )
        promoted = cur.rowcount == 1
        if promoted:
            cur.execute(UPDATE_VENDOR_ITEM_RELINK_NUMERIC_TO_SHOP_SQL, (shop_id, vendor_name, numeric_id))
    return promoted


def merge_numeric_seller_into_shop_row(conn, vendor_name: str, shop_id: str, numeric_id: Optional[str]) -> str:
    """
    ラクマの数字ID仮登録行(seller_id=numeric_id, seller_id2=NULL)を、直前に
    upsert_mst_seller_from_rec()でUPSERTしたショップID正式行(shop_id)へ統合する。

    - is_ng・is_furima_ngはそれぞれ独立にOR統合する（他方の値を混ぜない）。
    - seller_name・rating_countはlast_checked_atが新しい方の値を優先する。
    - 数字ID→ショップIDの対応が一意であることを確認してから統合する。複数のショップID行が
      同じseller_id2(数字ID)に対応付いている異常ケースは統合せず警告ログに記録して終える。
    - trx.vendor_itemの数字ID参照をショップIDへ付け替える。
    - 数字ID仮登録行の削除はENABLE_MST_SELLER_NUMERIC_DELETE有効化後のみ行う
      （現時点では常にFalseのため未到達。有効化はfurimawatch_2rescrape.py側と合わせて行うこと）。
    - mst.seller主キー(seller_id単独)に対するINSERTはこの関数では行わない（UPDATEのみ）ため、
      他vendor_nameとのINSERT衝突は発生しない。
    - 例外は呼び出し元へ伝播させない。失敗時は同一カーソルで明示ROLLBACKしてから数字ID仮登録行を
      そのまま残すため、次回同じセラーの出品処理で自動的に再試行される（冪等）。

    戻り値: "no_numeric_id"（対象外・数字ID未判明） / "no_numeric_row"（仮登録行なし＝
           未作成か既に統合・削除済み） / "ambiguous"（対応が一意でない、統合せず） /
           "merged"（統合成功、trx.vendor_itemの付け替えまで完了） /
           "merge_failed"（例外発生、警告ログ記録済み・再試行可）
    """
    if not numeric_id or not numeric_id.isdigit() or not shop_id or shop_id.isdigit():
        return "no_numeric_id"

    cur = conn.cursor()
    try:
        cur.execute(SELECT_MST_SELLER_OTHER_SHOP_ROWS_SQL, (vendor_name, numeric_id, shop_id))
        others = [r[0] for r in cur.fetchall()]
        if others:
            print(
                f"[WARN] mst.seller統合: seller_id2={numeric_id} が複数のショップID行に対応しています: "
                f"{shop_id} 以外に {others}",
                flush=True,
            )
            return "ambiguous"

        cur.execute(SELECT_MST_SELLER_FOR_MERGE_SQL, (vendor_name, numeric_id))
        numeric_row = cur.fetchone()
        if numeric_row is None:
            return "no_numeric_row"
        num_is_ng, num_is_furima_ng, num_name, num_rating, num_checked = numeric_row

        cur.execute(SELECT_MST_SELLER_FOR_MERGE_SQL, (vendor_name, shop_id))
        shop_row = cur.fetchone()
        if shop_row is None:
            # 直前のupsert_mst_seller_from_rec()で作成されているはずだが、万一無ければ
            # 統合対象がないため何もしない（次回のupsertで再度ここに来る＝再試行される）。
            return "no_numeric_row"
        shop_is_ng, shop_is_furima_ng, shop_name, shop_rating, shop_checked = shop_row

        merged_is_ng = 1 if (num_is_ng or shop_is_ng) else 0
        merged_is_furima_ng = 1 if (num_is_furima_ng or shop_is_furima_ng) else 0
        if num_checked is not None and (shop_checked is None or num_checked > shop_checked):
            merged_name = num_name or shop_name
            merged_rating = num_rating if num_rating is not None else shop_rating
        else:
            merged_name = shop_name or num_name
            merged_rating = shop_rating if shop_rating is not None else num_rating

        cur.execute(
            UPDATE_MST_SELLER_MERGE_SQL,
            (merged_is_ng, merged_is_furima_ng, merged_name, merged_rating, vendor_name, shop_id),
        )
        cur.execute(
            UPDATE_VENDOR_ITEM_RELINK_NUMERIC_TO_SHOP_SQL,
            (shop_id, vendor_name, numeric_id),
        )
        if ENABLE_MST_SELLER_NUMERIC_DELETE:
            cur.execute(
                DELETE_MST_SELLER_NUMERIC_IF_UNREFERENCED_SQL,
                (vendor_name, numeric_id),
            )
        conn.commit()
        return "merged"
    except Exception as e:
        try:
            cur.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
        except pyodbc.Error:
            pass
        print(
            f"[WARN] mst.seller統合処理に失敗（数字ID仮登録行は残置、次回再試行）: "
            f"numeric_id={numeric_id} shop_id={shop_id} error={e}",
            flush=True,
        )
        return "merge_failed"

# =========================
# セラー評価数・High Risk判定：設定値の一元管理
# mst.vendors / mst.category_groups / mst.presets_brand を唯一の設定元とする。
# dbo.fn_take_one_candidates 側も同じマスタを参照している（SQLとPythonの二重定義を解消）。
# =========================
def get_vendor_rating_thresholds(conn, vendor_name: str) -> tuple[int, int]:
    """(base_rating_threshold, high_risk_rating_threshold) をmst.vendorsから取得する。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT base_rating_threshold, high_risk_rating_threshold FROM mst.vendors WHERE vendor_name = ?",
            (vendor_name,),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"mst.vendorsにvendor_name={vendor_name!r}が存在しません（評価数閾値を取得できません）")
    return int(row[0]), int(row[1])

def is_category_group_high_risk(conn, category_group: Optional[str]) -> bool:
    """mst.category_groups.is_high_riskを参照する。"""
    if not category_group:
        return False
    with conn.cursor() as cur:
        cur.execute(
            "SELECT is_high_risk FROM mst.category_groups WHERE category_group = ?",
            (category_group,),
        )
        row = cur.fetchone()
    return bool(row and row[0])

def is_brand_high_risk(conn, default_brand_en: Optional[str]) -> bool:
    """mst.presets_brand.is_high_risk_brandをdefault_brand_en経由で参照する。
    同名default_brand_enが複数行あっても1件でもTRUEならHigh Risk扱いにする（MAXで合成）。"""
    if not default_brand_en:
        return False
    with conn.cursor() as cur:
        cur.execute(
            "SELECT MAX(CAST(is_high_risk_brand AS INT)) FROM mst.presets_brand WHERE default_brand_en = ?",
            (default_brand_en,),
        )
        row = cur.fetchone()
    return bool(row and row[0])

def _truncate_for_db2(s: str, max_len: int = 200) -> str:
    if s is None:
        return ""
    s = str(s).replace("\r\n", "\n")
    if len(s) <= max_len:
        return s
    return s[: max_len - 3] + "..."

def is_image_too_small_error(err_msg: str) -> bool:
    if not err_msg:
        return False

    return (
        "Picture Policy requirements" in err_msg
        and "500 pixels" in err_msg
    )


def has_color_touchup_or_repair(
    jp_title: str,
    jp_description: str,
) -> tuple[bool, str]:
    """
    日本語タイトル・説明から、
    補色・修復・リカラー・改変が示唆されているかを GPT で判定する。

    戻り値:
      (is_ng, reason)
        - is_ng: True なら GA 的にアウト
        - reason: NG と判断した理由（短文）。OK の場合は空文字。
    """
    text = ((jp_title or "") + "\n" + (jp_description or "")).strip()
    if not text:
        return False, ""

    client = get_openai_client()

    prompt = f"""
You are checking whether an item violates eBay Authenticity Guarantee (GA) rules.

Determine if the following Japanese description indicates:
- color touch-up
- recoloring
- repair
- restoration
- modification

Rules:
- If any of the above is indicated → NOT GA safe
- If explicitly states "no repair" / "no recolor" → GA safe
- If unclear → treat as GA safe

Return ONLY valid JSON.
Do not include explanations, markdown, or extra text.

Japanese text:
{text}

JSON format:
{{
  "ng": true or false,
  "reason": "short explanation"
}}
""".strip()

    resp = client.responses.create(
        model="gpt-4o-mini",
        input=prompt,
        temperature=0,
    )

    import json

    raw = (resp.output_text or "").strip()
    if not raw:
        # GPT が何も返さなかった → 判定不能＝GA OK 扱い
        return False, ""

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        # JSON 壊れ → 判定不能＝GA OK 扱い
        return False, ""

    is_ng = bool(data.get("ng"))
    reason = data.get("reason") or ""

    return is_ng, reason


def has_junk_or_defective_condition(
    jp_title: str,
    jp_description: str,
) -> tuple[bool, str]:
    """
    日本語タイトル・説明から、ジャンク品・動作未確認・現状品など
    正常使用できない可能性が高い商品かを GPT で判定する。
    デジカメカテゴリ専用。

    戻り値:
      (is_ng, reason)
        - is_ng: True なら出品除外
        - reason: NG と判断した理由（短文）。OK の場合は空文字。
    """
    text = ((jp_title or "") + "\n" + (jp_description or "")).strip()
    if not text:
        return False, ""

    client = get_openai_client()

    prompt = f"""
You are checking whether a used Japanese item listing describes a defective, junk, or non-functional product.

Determine if the following Japanese text indicates ANY of these conditions:
- Junk item (ジャンク品)
- Operation unconfirmed (動作未確認)
- Powers on only (通電のみ確認)
- As-is / current condition only (現状品, 現状渡し)
- For parts (部品取り)
- Requires repair (修理前提)
- No operation guarantee (動作保証なし)
- Broken or damaged functionality

Important rules:
- "ジャンクではありません" / "ジャンク品ではない" → NOT defective (safe to list)
- "動作確認済み" / "動作問題なし" / "動作良好" → NOT defective (safe to list)
- If the text only describes cosmetic flaws (scratches, dirt) but NOT functional issues → safe to list
- If unclear or ambiguous → treat as safe (return ng: false)

Return ONLY valid JSON. No explanation, no markdown.

Japanese text:
{text}

JSON format:
{{
  "ng": true or false,
  "reason": "short explanation"
}}
""".strip()

    resp = client.responses.create(
        model="gpt-4o-mini",
        input=prompt,
        temperature=0,
    )

    import json

    raw = (resp.output_text or "").strip()
    if not raw:
        return False, ""

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return False, ""

    is_ng = bool(data.get("ng"))
    reason = data.get("reason") or ""

    return is_ng, reason


# =========================
# heavy_check_detail / post_to_ebay（あなたが貼った版のまま）
# =========================
def release_vendor_item(conn, vendor_name, sku):
    """take_one で確保した候補を、出品状況を書かずに手放す（このワーカーが確保したものだけ）。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE trx.vendor_item
               SET processing_by = NULL,
                   processing_at = NULL
             WHERE vendor_name = ?
               AND vendor_item_id = ?
               AND processing_by = ?;
            """,
            (vendor_name, sku, get_processing_by()),
        )
    conn.commit()


_PRESET_CATEGORY_CACHE: Dict[str, Optional[int]] = {}


def preset_category_id(conn, preset) -> Optional[int]:
    """プリセットの仕入先のカテゴリーID（mst.presets_lookup.category_id）。スマートウォッチの識別に使う（2026-12-07）。"""
    key = preset or ""
    if key not in _PRESET_CATEGORY_CACHE:
        with conn.cursor() as cur:
            cur.execute("SELECT TOP 1 category_id FROM mst.presets_lookup WHERE preset = ?", key)
            r = cur.fetchone()
        _PRESET_CATEGORY_CACHE[key] = r[0] if r else None
    return _PRESET_CATEGORY_CACHE[key]


_DRAFTING_ACCESSORY = re.compile(
    r"(?:ドラフター|製図[機器板版台]|平行定規|ライナーボード|プランマスター|"
    r"ドラフコンポ(?:ジュニア)?|drafting\s*machine)"
    r"\s*(?:専?用\s*(?:の\s*)?)?"
    r"(?:スケール|替え?定規|ブラシ|テープ|(?:キャリング)?ケース|バッグ|カバー|マグネットプレート|"
    r"取扱説明書|説明書|(?:交換)?部品|アクセサリー|scale\b|case\b|manual\b)"
)
_DRAFTING_EQUIPMENT = re.compile(
    r"製図[機板版台棒]|製図(?:用)?アーム|ドラフティング\s*(?:マシ[ーン]+|ボード|テーブル)|"
    r"プラン\s*マスター|ドラフ\s*コンポ|ライナー\s*ボード|平行定規(?!用)|並行定規(?!用)|"
    r"\b(?:drafting\s+(?:machine|board|table|arm)|plan[\s-]*master|drafcompo|liner\s*board)\b|"
    r"(?<!サイド)ドラフター(?!\s*用(?!\s*(?:レール|アーム)))|"
    r"\bpm\s*[-−]?\s*1as\s*(?:ii|2)?\b"
)


def _drafting_shipping_risk(title: str) -> str | None:
    normalized = unicodedata.normalize("NFKC", title).lower()
    without_accessories = _DRAFTING_ACCESSORY.sub(" ", normalized)
    match = _DRAFTING_EQUIPMENT.search(without_accessories)
    return match.group() if match else None


def _precheck_ng(conn, rec, vendor_name, sku, preset, account, head, reason, code,
                 debug_unavailable_dump, writes_since_commit):
    """
    出品前の判定で出品しない（偽物疑い・他社モデル名・ブランド不一致・同一商品・登録済み。2026-12-02）。
    出品不可flg=1 にして候補から外し、trx.policy_event に「出品前除外」として残す（偽物関連は trx.listing_block にも控える）。
    記録は別の接続で vendor_item を読むので、先に commit してから記録する。
    """
    print(f"  └─ [NG] {head}: {reason[:200]}", flush=True)
    rec["listing_head"] = head
    rec["listing_detail"] = reason
    upsert_vendor_item(conn, rec)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE trx.vendor_item SET 出品不可flg = 1 WHERE vendor_name = ? AND vendor_item_id = ?",
            vendor_name, sku,
        )
    conn.commit()
    policy_event.record(
        policy_event.CATEGORY_PRECHECK, account or "(不明)", sku, code, reason,
        result=policy_event.RESULT_PRECHECK, vendor_name=vendor_name, judgement=policy_event.JUDGE_PRECHECK,
        rule_name=head, preset=preset, title_en=rec.get("title_en") or None, resolve=True,
    )
    return None, debug_unavailable_dump, 0, 1, 0


def _external_contact_hold(conn, rec, sku, reason, debug_unavailable_dump, writes_since_commit):
    """
    説明文の外部誘導の文に状態等の記載がある・除くと空になる商品は出品しない（2026-12-17）。
    出品状況=保留(外部誘導確認) にして記録するだけで、出品不可flg は立てない（手動で確認して直す）。
    """
    print(f"  └─ [HOLD] {external_contact.HOLD_HEAD} SKU={sku}: {reason[:200]}", flush=True)
    rec["listing_head"] = external_contact.HOLD_HEAD
    rec["listing_detail"] = reason
    upsert_vendor_item(conn, rec)
    writes_since_commit += 1
    writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
    return None, debug_unavailable_dump, writes_since_commit, 1, 0


# =====================================================================
# Yahoo!ショッピング（YS）: 商品ページの詳細（2026-12-07。川島×スカーフメンズ×turuya783 の試験）
# 公開の商品ページ（__NEXT_DATA__）を requests で1回読む（Yahoo! の API は使わない。アクセスは3秒以上あける）。
# 在庫取得（scrape_worker.run_fetch_active_yahoo_shopping）が保存した商品を、出品の直前に確かめる。
# 定期出品・単品出品とも同じSKU判定・納期判定を使用する。
# =====================================================================
YS_VENDOR_NAME = "Yahoo!ショッピング"
YS_STORE_BASE = "https://store.shopping.yahoo.co.jp"
YS_WEB_INTERVAL_SEC = 3.5     # 公開 Web へのアクセスは3秒以上あける
YS_LEAD_DAYS_MAX = ys.MAX_DAYS
YS_CONDITION_OK_MAX = 4       # 在庫取得と同じ 1〜4
# 商品ページの usedCondition → item_condition_id（scrape_worker.YS_PAGE_CONDITIONS と同じ）
YS_PAGE_CONDITIONS = {"BrandNew": 1, "NearMint": 2, "Excellent": 3, "VeryGood": 4, "Good": 5, "Normal": 6}
YS_CONDITION_TEXT = {
    "新品": 1, "未使用に近い": 2, "目立った傷や汚れなし": 3,
    "やや傷や汚れあり": 4, "傷や汚れあり": 5, "全体的に状態が悪い": 6,
}
# 商品固有のランクで対応を確認した表記だけを扱う。
YS_KINDAL_ITEM_RANKS = {"新古品・タグ付きや未使用に近いUSED品": 2}
YS_IMAGE_MIN_PX = 500
YS_MENS_GENRE_ID = 2495       # Yahoo!ショッピングのジャンル「メンズファッション」
# メンズ腕時計（1647）は メンズファッション の下ではなく 13457 > 2496 > 5192 > 1647（2026-12-17 の出品ログで実測）。
YS_MENS_WATCH_GENRE_ID = 1647
EBAY_WRISTWATCH_CATEGORY_ID = "31387"
_ys_last_access = 0.0


class YsPublishPaused(RuntimeError):
    """端末のアクセス休止で確保した候補を返す。"""


class YsItemUnavailableError(Exception):
    """YS の商品が買えない（売り切れ・販売終了・ストア休止等）。state は trx.vendor_item.status に書く値。"""

    def __init__(self, message: str, state: str):
        super().__init__(message)
        self.state = state


def ys_item_url(sku: str) -> str:
    """vendor_item_id（{ストアID}_{商品コード}）→ 商品ページの URL"""
    seller_id, code = sku.split("_", 1)
    return f"{YS_STORE_BASE}/{seller_id}/{code}.html"


def _ys_pause_path(day):
    return _PROJECT_ROOT / "logs" / f"ys_publish_489_{day.isoformat()}.flag"


def ys_pause_is_final() -> bool:
    """出品489は端末ごとに日本時間の当日限り。再起動しても維持する。"""
    return _ys_pause_path(ys.jst_today()).exists()


def ys_publish_paused():
    path = _ys_pause_path(ys.jst_today())
    _, retry_until = ys.access_pauses(path.parent / "ys_remaining_last_489.flag")
    return path.exists() or time.time() < retry_until


def _ys_get(url: str) -> requests.Response:
    global _ys_last_access
    wait = YS_WEB_INTERVAL_SEC - (time.time() - _ys_last_access)
    if wait > 0:
        time.sleep(wait)
    if ys_publish_paused():
        raise YsPublishPaused("YS 出品休止中")
    try:
        response = web_transport.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
        sm.observe(response.status_code, url, response.headers)
        if response.status_code == 489:
            ys.claim_flag(_ys_pause_path(ys.jst_today()))
            print(f"[YS 489] {socket.gethostname()} {url}", flush=True)
        ys.record_access_pause(_ys_pause_path(ys.jst_today()).parent / "ys_remaining_last_489.flag", response)
        return response
    finally:
        _ys_last_access = time.time()


def _ys_html_to_text(s: str) -> str:
    import html as _html
    s = re.sub(r"(?i)<br\s*/?>", "\n", s or "")
    s = re.sub(r"<[^>]+>", " ", s)
    lines = [re.sub(r"[ \t　]+", " ", ln).strip() for ln in _html.unescape(s).splitlines()]
    return "\n".join(ln for ln in lines if ln).strip()


def ys_product_information(item):
    """同じ商品レスポンス内の本文を優先順に読む。ストアの案内だけなら保留を続ける。"""
    primary = _ys_html_to_text(item.get("information") or "")
    if primary:
        return primary
    for field in ("caption", "freeSpace1", "freeSpace2", "freeSpaceSmartPhone"):
        raw = item.get(field)
        if not isinstance(raw, str) or not raw.strip():
            continue
        raw = re.sub(r"(?is)<!--.*?-->|<(script|style|iframe)\b[^>]*>.*?</\1\s*>", " ", raw)
        raw = re.sub(r"(?i)</(?:tr|p|li|div|h[1-6])\s*>", "<br>", raw)
        text = _ys_html_to_text(raw)
        text = re.split(r"■送料・発送・同梱について|■並行販売について|【問い合わせ先】", text, 1)[0]
        text = re.sub(r"(?i)https?://[^\s<>]+|[\w.+-]+@[\w.-]+\.\w+", " ", text)
        text = "\n".join(line for line in text.splitlines()
                         if not re.search(r"店舗並行販売|ご注文後.{0,12}在庫|ご注文をキャンセル|マイ・オークション|お気に入り登録|お問い合わせ先", line))
        if re.search(r"仕様|素材|型番|ブランド|商品名|状態|ランク|サイズ|付属|実寸|商品番号|品番|カラー|レザー|寸法|[0-9]\s*(?:cm|mm)|material|condition|measurements", text, re.I):
            return text.strip()
    return ""


def parse_detail_ys(sku: str, preset: str, vendor_name: str, today=None) -> Dict[str, Any]:
    """
    parse_detail_personal / parse_detail_rakuma と同じ形の rec dict を返す（YS 固有の値は ys_* に入れる）。
    買えない商品は YsItemUnavailableError。送料・納期・状態・ブランドの判定は ys_listing_ng_reason / ys_resolve_brand。
    """
    url = ys_item_url(sku)
    resp = _ys_get(url)
    if resp.status_code == 489:
        raise YsPublishPaused(f"YS 商品ページ HTTP 489: {url}")
    if resp.status_code == 404:
        raise YsItemUnavailableError(f"商品ページなし(404): {url}", state="削除")
    if resp.status_code >= 400:
        raise Exception(f"YS 商品ページ HTTP {resp.status_code}: {url}")
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resp.text, re.S)
    if not m:
        raise Exception(f"YS 商品ページに __NEXT_DATA__ がない: {url}")
    pp = (json.loads(m.group(1)).get("props") or {}).get("pageProps") or {}
    it = pp.get("item") or {}
    seller = pp.get("seller") or {}
    if not it or pp.get("error"):
        raise Exception(f"YS 商品ページを読めない error={pp.get('error')!r}: {url}")

    if not seller.get("isOpen") or seller.get("isSuspend") or seller.get("isClose"):
        raise YsItemUnavailableError(f"ストアが営業していない: {url}", state="判定不可")
    stock = it.get("stock") or {}
    qty = stock.get("quantity")
    if (not it.get("isOnSale") or it.get("isNormalPurchaseDisable") or not stock.get("isAvailable")
            or (qty is not None and int(qty) < 1)):
        raise YsItemUnavailableError(
            f"購入できない isOnSale={it.get('isOnSale')} isAvailable={stock.get('isAvailable')} quantity={qty}: {url}",
            state="売り切れ")

    # ページの width/height は実際の画像と違うことがある（/i/n/ は 600 と書かれて実際は 410px。2026-12-15）。
    # ページの値は従来の除外条件として絞り込みにだけ使い、使う画像は ys_images で /i/l/ を優先して
    # 実際に渡す URL の画像を取得し、実寸で決める（取れない・壊れた・小さい・代替画像は使わない）。
    candidates = []
    for im in ((it.get("images") or {}).get("displayItemImageList") or []):
        src = (im or {}).get("src") or ""
        try:
            w, h = int(im.get("width") or 0), int(im.get("height") or 0)
        except (TypeError, ValueError):
            w = h = 0
        if src.startswith("http") and w >= YS_IMAGE_MIN_PX and h >= YS_IMAGE_MIN_PX:
            candidates.append(src)
    images = select_ys_images(candidates, PIC_LIMIT)
    if not images:
        raise Exception("no valid images (all <500px or error)")

    delivery = it.get("delivery") or {}
    lead_days, shipping_days = ys.detail_days(it, today)
    print("[YS DELIVERY] " + json.dumps({"sku": sku, "days": lead_days,
          "message": delivery.get("messageText"), "parsed": shipping_days,
          "dates": [m.get("shortestDate") for m in delivery.get("methodList") or []]},
          ensure_ascii=False), flush=True)
    variant_reason = ys.variant_reason(it)
    postage = pp.get("postage") or {}
    genre_ids = [int(x.get("id")) for x in ((it.get("genreCategory") or {}).get("categoryPathsIgnoreShopping") or [])
                 if str(x.get("id") or "").isdigit()]
    info = ys_product_information(it)
    brand_field = re.search(r"(?:\[ブランド名\]|【ブランド(?:名)?】|(?:^|\n)ブランド(?:名)?[：:])[ \t]*([^\n\[【]+)", info)
    condition = YS_PAGE_CONDITIONS.get(it.get("usedCondition"))
    if condition is None:
        condition = YS_CONDITION_TEXT.get((it.get("usedConditionText") or "").strip())
    if condition is None and it.get("isUsed") is False:
        condition = 1
    if condition is None and seller.get("id") == "kindal":
        rank = re.search(r"^【ランク】「([^」]+)」$", info, re.MULTILINE)
        if rank:
            condition = YS_KINDAL_ITEM_RANKS.get(rank.group(1))
    return {
        "vendor_name": vendor_name,
        "title_jp": (it.get("name") or "").strip(),
        "title_en": "",
        "price": int(it["applicablePrice"]) if it.get("applicablePrice") is not None else None,
        # 出品日・更新日はページに無い（古い更新・低需要の判定対象外。ラクマ・ヤフオク由来と同じ）
        "vendor_created_at": None,
        "vendor_updated_at": None,
        "shipping_region": (seller.get("contactPref") or "").strip() or None,
        "shipping_days": shipping_days,
        "seller_id": (seller.get("id") or "").strip(),
        "seller_name": (seller.get("name") or "").strip() or None,
        "rating_count": int(seller.get("ratingCount") or 0),
        "num_likes": 0,
        "images": images,
        "preset": preset,
        "description": info,
        "description_en": "",
        "item_attributes": [],
        "item_condition_id": condition,
        "is_variant": bool(variant_reason),
        "ys_variant_reason": variant_reason,
        "ys_lt": ys.handling_days(lead_days),
        "variants": it.get("individualItemList") or [],
        # vendor_page は int 列（一覧のページ番号）なので URL を入れない（2026-12-07 の出品記録で 22018 になった）
        "vendor_page": None,
        # YS の判定用（DB には保存しない）
        "ys_used_condition": it.get("usedCondition"),
        "ys_stock_quantity": qty,
        "ys_shipping_type": delivery.get("shippingType"),
        "ys_back_order": bool(delivery.get("isBackOrder")),
        "ys_inventory_message": delivery.get("inventoryMessage") or "",
        "ys_lead_days": lead_days,
        "ys_postage_free": bool(postage.get("isPostageFree")) and int(postage.get("fee") or 0) == 0,
        "ys_postage": f"{postage.get('prefecture') or ''} {postage.get('fee')}円",
        "ys_genre_ids": genre_ids,
        "ys_registered_brand_id": str(it.get("brandId") or "") if not it.get("isNoRegisterBrand") else "",
        "ys_mens_item": goods.preset_leaf(preset) is not None and goods.mens_item(it),
        "ys_brand_names": [b for b in ((it.get("brandName") or "").strip(),
                                       (brand_field.group(1).strip() if brand_field else "")) if b],
        "ys_cancel_ratio": seller.get("cancelRatio"),
    }


def ys_listing_ng_reason(rec: Dict[str, Any], department: Optional[str], category_id_ebay=None) -> Optional[Tuple[str, str]]:
    """YS の出品前の確認（在庫取得と同じ基準）。出品しないなら (出品状況, 詳細)。"""
    cond = rec.get("item_condition_id")
    if cond is not None and cond > YS_CONDITION_OK_MAX:
        return "NG(商品状態)", f"usedCondition={rec.get('ys_used_condition')} → {cond}"
    if rec.get("ys_back_order") or rec.get("ys_shipping_type") != "InStock":
        return "配送条件NG", f"在庫品でない shippingType={rec.get('ys_shipping_type')} isBackOrder={rec.get('ys_back_order')}"
    if cond not in (2, 3, 4):
        return "保留(中古対象外)", f"usedCondition={rec.get('ys_used_condition')} → {cond}"
    if not rec.get("ys_postage_free"):
        return "配送条件NG", f"送料無料でない: {rec.get('ys_postage')}"
    days = rec.get("ys_lead_days")
    if days is None:
        return "保留(納期不明)", f"商品詳細: {rec.get('shipping_days') or '配送表示なし'}（到着日未確定）"
    if days > YS_LEAD_DAYS_MAX:
        return "配送条件NG", f"到着見込{days}日（{YS_LEAD_DAYS_MAX}日以内だけ）: {rec.get('shipping_days')}"
    if department == "Men":
        genres = rec.get("ys_genre_ids") or []
        mens_watch = str(category_id_ebay) == EBAY_WRISTWATCH_CATEGORY_ID and YS_MENS_WATCH_GENRE_ID in genres
        if YS_MENS_GENRE_ID not in genres and not mens_watch:
            return "NG(カテゴリー不一致)", f"メンズのプリセットとジャンルが一致しない: {rec.get('ys_genre_ids')}"
    return None


def ys_resolve_brand(conn, rec: Dict[str, Any]) -> Tuple[Optional[str], str]:
    """YSの商品自身のブランドを解決し、特定できない商品は Unbranded とする。"""
    aliases = brand_check.load_brand_aliases(conn)
    title = rec.get("title_jp") or ""
    description = rec.get("description") or ""

    def canonical(name):
        key = brand_check.norm(name).strip()
        # ページで確認した別表記。リスク判定にもマスターの英語名を渡す。
        key = {"CHRISTIAN DIOR": "DIOR", "FERRAGAMO": "SALVATORE FERRAGAMO"}.get(key, key)
        matches = [en for en, names in aliases.items()
                   if key == en or any(brand_check.norm(n).strip() == key for n in names)]
        if len(matches) == 1:
            return next(n for n in sorted(aliases[matches[0]]) if brand_check.norm(n).strip() == matches[0])
        return name

    empty_labels = {"", "-", "なし", "不明", "その他", "UNKNOWN", "N/A"}
    for name in rec.get("ys_brand_names") or []:
        key = brand_check.norm(name).strip()
        if key in {"ノーブランド", "NO BRAND", "UNBRANDED"}:
            return "Unbranded", "商品ページにノーブランドと明記"
        if key not in empty_labels:
            return canonical(name.strip()), "商品ページのブランド欄"

    # kindal の中古品説明は、先頭行が和名＋英名、その次が商品名。
    first = description.partition("\n")[0].strip()
    if rec.get("seller_id") == "kindal" and "【ランク】" in description:
        m = re.fullmatch(r"(?:[ァ-ヿー・　 ]+\s+)?([A-Za-z0-9][A-Za-z0-9 .&＆×()'-]{0,79})", first)
        if m and m[1] in title:
            return canonical(m[1]), "kindalの商品説明先頭と商品名が一致"

    hits = brand_check.all_brands_in(title, aliases)
    if len(hits) == 1:
        return canonical(next(iter(hits))), "商品名とブランドマスターが一致"
    try:
        inferred, _ = brand_check.ai_brand_of(title, description, "Unbranded")
    except Exception as exc:
        return None, f"商品説明のブランド判定失敗 {type(exc).__name__}"
    if inferred and brand_check.norm(inferred) not in {"UNBRANDED", "NO BRAND", "ノーブランド"}:
        # AI が補ったブランドを採用するのは元の記載に根拠がある場合だけ。
        if brand_check.norm(inferred) in brand_check.norm(title + "\n" + description):
            return canonical(inferred), "商品名・説明でブランド表記を確認"
    return "Unbranded", "商品ページ・商品名・説明からブランドを特定できず"


def blocked_listing_brand(conn, brand, rec):
    """全仕入先共通。英訳の化石等を拾わないよう、ブランド欄と仕入元の原題を使う。"""
    names = {brand_check.norm(x).strip() for x in [brand, *(rec.get("ys_brand_names") or [])] if x}
    title = brand_check.norm(rec.get("title_jp") or "")
    with conn.cursor() as cur:
        cur.execute("SELECT default_brand_en, brand_name_ja FROM mst.presets_brand WHERE is_publish_blocked=1")
        for en, ja in cur.fetchall():
            for alias in (en, ja):
                if not alias or not alias.strip():
                    continue
                if brand_check.norm(alias).strip() in names or (
                    not rec.get("is_collectibles") and re.search(brand_check._alias_re(alias), title)
                ):
                    return en or ja
    return None


def heavy_check_detail(
    conn,
    page,
    item_url,
    sku,
    preset,
    vendor_name,
    mode,
    default_brand_en,
    category_id_ebay,   # ★追加
    department,         # ★追加
    type_ebay,          # ★追加
    category_group,
    debug_unavailable_dump,
    writes_since_commit,
    low_jpy_target,   # ★追加
    high_jpy_target,   # ★追加
    driver,
    item_condition_id,   # ← これを追加
    account=None,        # 出品しようとしているアカウント（出品前除外の記録用。2026-12-02）
    fetch_method=None,
):
    """
    ✅ ここでは「詳細解析」「NG判定」「翻訳生成」まで。
    ✅ 画像URLの最終決定（NORMAL/CDN）は post_to_ebay 側でやる（重要）
    """

    # === STEP 1: Playwright (API) で最速生存確認 ===
    # 解析の途中で API から取れた値（seller_id）。画像不足などで解析失敗になっても、下の rec_fail で保存する。
    found: Dict[str, Any] = {}
    try:
        if fetch_method == sm.STOP:
            raise ValueError("取得停止中")
        # 商品確保時の方式を最後まで使用する。
        if vendor_name == "メルカリshops":
            # ★ ShopsもPlaywright化！
            rec = parse_detail_shops(page, item_url, preset, vendor_name, None if fetch_method == sm.PLAYWRIGHT else driver, found)
        elif vendor_name == "ラクマ":
            # HTTP GETのみ（Playwright/Selenium不使用）
            rec = parse_detail_rakuma(item_url, preset, vendor_name)
        elif vendor_name == yahoo.VENDOR_NAME:
            with web_transport.browser_transport(page) if fetch_method == sm.PLAYWRIGHT else nullcontext():
                rec = yahoo.parse_detail_yahoo(sku, preset, vendor_name)
        elif vendor_name == YS_VENDOR_NAME:
            # Yahoo!ショッピング: 公開の商品ページを HTTP GET 1回（Playwright/Selenium・Yahoo! API 不使用）
            with web_transport.browser_transport(page) if fetch_method == sm.PLAYWRIGHT else nullcontext():
                rec = parse_detail_ys(sku, preset, vendor_name)
        elif vendor_name == "メルカリ":
            # 通常メルカリ
            rec = parse_detail_personal(page, item_url, preset, vendor_name, found)
        else:
            # 未知の仕入先をメルカリの解析に流さない
            raise Exception(f"未対応の仕入先: {vendor_name}")

        if not isinstance(rec, dict):
            raise Exception(f"解析失敗（データが空です）: SKU={sku}")
        rec["vendor_item_id"] = sku
        if vendor_name not in ("ラクマ", yahoo.VENDOR_NAME, YS_VENDOR_NAME):
            # メルカリ系は検索一覧由来のitem_condition_idで上書き（既存仕様）。
            # ラクマは検索一覧からitem_condition_idを取得できないため、
            # 商品詳細ページ解析側(parse_detail_rakuma)が設定した値をそのまま使う。
            # Yahoo!フリマも商品詳細の値（検索時より新しい）を使う。
            rec["item_condition_id"] = item_condition_id

    except YsPublishPaused:
        release_vendor_item(conn, vendor_name, sku)
        return None, debug_unavailable_dump, writes_since_commit, 0, 0

    except (yahoo.YahooItemUnavailableError, YsItemUnavailableError) as e:
        mark_vendor_item_unavailable(conn, vendor_name, sku, e.state)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    except RakumaItemUnavailableError as e:
        status = e.state
        mark_vendor_item_unavailable(conn, vendor_name, sku, status)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    except MercariItemUnavailableError as e:
        status = e.state

        mark_vendor_item_unavailable(conn, vendor_name, sku, status)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)

        return None, debug_unavailable_dump, writes_since_commit, 1, 0



    except Exception as e:
        if isinstance(e, RakumaHttpError) and e.transient:
            # ラクマの 5xx・429、または障害中でアクセスしなかった（rakuma_outage が記録・判定する）。
            # 商品のせいではないので「解析失敗」にせず、候補を手放して後で取り直せるようにする。
            # 障害中は TAKE_ONE_SQL がラクマの候補を外すので、すぐに同じ商品を取り直すことはない。
            # 2026-11-15 はこの場合も解析失敗にしていたため、503 の 1,490 件を当日の候補から失った。
            # それ以外の RakumaHttpError（403 など）は従来どおり下の「解析失敗」。
            print(f"[RAKUMA] 一時的なエラーのため候補を戻します SKU={sku}: {str(e)[:200]}", flush=True)
            release_vendor_item(conn, vendor_name, sku)
            return None, debug_unavailable_dump, writes_since_commit, 0, 0

        # chromedriver だけが死んでいる（Playwright の driver は生きている）場合は、プロセスを終了せず
        # Selenium の driver を作り直して続ける。この商品は下の「解析失敗」として記録してから知らせる
        # （作り直した driver で同じ商品を取り直さない＝同じ商品で繰り返し失敗し続けることはない）。
        # 2026-11-02〜15 の mouse では、check_remaining_ebay.bat の taskkill /IM chromedriver.exe に
        # chromedriver を終了させられ、Renderer異常として exit 1 し、自動再起動しないため以後止まっていた
        # （bat は 2026-11-15 に修正。これは他の原因で chromedriver が消えた場合の安全策）。
        sm.failure(e)
        selenium_dead = (
            vendor_name == "メルカリshops"
            and is_selenium_driver_connection_refused(e)
            and not playwright_driver_is_dead()
        )
        if not selenium_dead and is_fatal_renderer_error(e):
            import traceback
            print("!!! [FATAL RENDERER ERROR] !!!", flush=True)
            print(f"Target URL: {item_url}", flush=True)
            print(f"Error Detail: {e}", flush=True)
            print(traceback.format_exc(), flush=True)
            print("[FATAL] renderer timeout detected → raising FatalRendererError", flush=True)
            raise FatalRendererError(str(e))

        rec_fail = {
            "vendor_name": vendor_name,
            "vendor_item_id": sku,

            "title_jp": None,
            "title_en": None,
            "description": None,
            "description_en": None,

            "price": None,
            "last_updated_str": None,
            "shipping_region": None,
            "shipping_days": None,
            # API から取れていればその値。取れていなければ None（upsert_vendor_item は COALESCE で既存の値を残す）
            "seller_id": found.get("seller_id"),

            "preset": preset,
            "vendor_page": None,
            "images": [],

            "listing_head": "解析失敗",
            "listing_detail": _truncate_for_db2(str(e), 200),
        }

        upsert_vendor_item(conn, rec_fail)
        writes_since_commit += 1
        if selenium_dead:
            conn.commit()
            raise SeleniumDriverDeadError(str(e))
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 0, 1

    # === バリエーション商品NG ===
    if rec.get("is_variant"):
        variants = rec.get("variants", [])
        rec["listing_head"] = "NG(バリエーション商品)"
        rec["listing_detail"] = f"variants={len(variants)}"
        if vendor_name == YS_VENDOR_NAME:
            reason = rec["ys_variant_reason"]
            rec["listing_detail"] += f" {reason}"
            if reason not in ("複数SKU", "別ページの選択肢あり"):
                rec["listing_head"] = "保留(SKU確認)"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === Yahoo!ショッピング: 在庫品・送料無料・納期・状態・メンズ区分・ブランド（2026-12-07） ===
    # 一覧だけでなく詳細でも中古を確認する。詳細不明時は一覧の状態に戻さない。
    if vendor_name == YS_VENDOR_NAME:
        print(f"[YS_CONDITION] sku={sku} candidate={item_condition_id} "
              f"detail={rec.get('ys_used_condition')!r} final={rec.get('item_condition_id')}", flush=True)
        if category_group == goods.GROUP or goods.preset_leaf(preset) is not None:
            default_brand_en, ys_ng = goods.check_detail(conn, preset, rec)
            if not ys_ng:
                # 共用ジャンルは check_detail で性別を確認済み。送料・在庫・状態等は従来どおり。
                ys_ng = ys_listing_ng_reason(rec, None, category_id_ebay)
                print(f"  └─ [YS] Brand={default_brand_en}（革小物の登録ブランドID照合）", flush=True)
        else:
            ys_ng = ys_listing_ng_reason(rec, department, category_id_ebay)
        if not ys_ng and category_group in ("デジカメ", "ビデオカメラ", "レンズ"):
            problem = source_checks.camera_problem(category_group, type_ebay, rec)
            if not problem and category_group == "レンズ":
                type_ebay, reason = yahoo.lens_type_from_title(rec.get("title_jp"))
                if not type_ebay:
                    problem = reason
            if problem:
                ys_ng = ("保留(カメラ種別)", problem)
        if not ys_ng and not default_brand_en:
            ys_brand, ys_why = ys_resolve_brand(conn, rec)
            if ys_brand:
                print(f"  └─ [YS] Brand={ys_brand}（{ys_why}）", flush=True)
                default_brand_en = ys_brand
            else:
                ys_ng = ("NG(ブランド不明)", ys_why)
        if ys_ng:
            print(f"  └─ [YS] {ys_ng[0]} {ys_ng[1]}", flush=True)
            rec["listing_head"], rec["listing_detail"] = ys_ng
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    def hold_for_authenticity(reason):
        print(f"[AUTH HOLD] {account} {sku} {reason}", flush=True)
        rec["listing_head"] = AUTH_HOLD
        rec["listing_detail"] = reason
        upsert_vendor_item(conn, rec)
        writes = _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes, 1, 0

    hold = authenticity_hold(account, category_group, default_brand_en, rec.get("title_jp"),
                             rec.get("description"), rec.get("title_en"))
    if hold:
        return hold_for_authenticity(hold)

    # A方式では商品詳細で初めてわかるブランドもある。DB照合エラーは出品に進めない。
    blocked = blocked_listing_brand(conn, default_brand_en, dict(rec, is_collectibles=category_group in card_listing_check.CARD_CATEGORY_GROUPS))
    if blocked:
        print(f"[BRAND BLOCK] sku={sku} brand={blocked}", flush=True)
        rec["listing_head"] = "保留(ブランド出品停止)"
        rec["listing_detail"] = blocked
        upsert_vendor_item(conn, rec)
        writes_since_commit = _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 出品できない商品として控えてある商品・その同じ商品（2026-12-02 apps/common/listing_block.py） ===
    # vendor_item の整理で出品不可flg が消えた SKU と、eBay が偽物関連で削除した商品を別の仕入先から出すのを止める。
    blk = listing_block.check(conn, vendor_name, sku, rec.get("title_jp") or "", rec.get("description") or "",
                              rec.get("images") or [])
    if blk and blk[0] == listing_block.CHECK_FAILED:
        # 照合できなかった（DB の障害等）。出品不可が確定したわけではないので、出品状況・出品不可flg は書かずに
        # 出品しない。確保した候補（processing_at）はそのまま残すので、当日は取り直さず、翌日 3:00 のロック解除の後に
        # もう一度照合する（2026-12-02 ユーザー指示。以前は止めずに出品していた）。
        print(f"  └─ [SKIP] {blk[1][:200]}（次回以降に再照合）", flush=True)
        return None, debug_unavailable_dump, writes_since_commit, 0, 0
    if blk:
        blk_head, blk_reason, blk_cf = blk
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account, blk_head, blk_reason,
                            "同一商品" if blk_reason.startswith("eBay の偽物") else "登録済み",
                            debug_unavailable_dump, writes_since_commit)

    # === 腕時計グループ: 腕時計以外の除外と懐中時計のカテゴリー（2026-12-03 apps/common/watch_check.py。全アカウント・全仕入先） ===
    # eBay は腕時計カテゴリーのタイトルの Clock を LP_KWS_ClockinWatches で拒否する。翻訳・英語の言い換えより前に、
    # 置時計・掛時計等、ペンダントウォッチ・指輪時計、時計本体を含まない部品・付属品を出品しない（出品前除外として記録）。
    # 懐中時計は仕入先で腕時計カテゴリーでも eBay 3937（Pocket Watches・Type=Pocket Watch）で出品する。
    if category_group == watch_check.WATCH_CATEGORY_GROUP:
        w_ng = watch_check.precheck(rec.get("title_jp"), rec.get("description"), rec.get("yahoo_category_id"))
        if w_ng:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, watch_check.NG_HEAD, w_ng[1], w_ng[0],
                                debug_unavailable_dump, writes_since_commit)
        pocket = watch_check.pocket_route(rec.get("title_jp"))
        if pocket and (str(category_id_ebay), type_ebay, department) != pocket:
            print(f"  └─ [POCKET] 懐中時計: {category_id_ebay}/{type_ebay}/{department} → {'/'.join(pocket)}", flush=True)
            category_id_ebay, type_ebay, department = pocket

    # === 腕時計グループ: 無線対応の腕時計の FCC ID（2026-12-17 apps/common/fcc_id.py。全アカウント） ===
    # 無線対応（スマートウォッチ・Bluetooth 等）と分かる腕時計は、商品名・説明文の型番を mst.fcc_id に完全一致で引き、
    # FCC ID が1つに決まる時だけ出品する（Item Specifics の「FCC ID」に入れる）。スマートウォッチは eBay Smart Watches
    # （178893）、それ以外は従来のカテゴリーのまま。決まらなければ「保留(FCC ID未確認)」にして出品しない
    # （出品不可flg は立てない。確保を外し、TAKE_ONE_SQL で再確認の期間まで候補から外す）。
    # マスターを照合できない（DB の障害等）時は保留も書かずに見送る（確保は残すので当日は取り直さない。fail closed）。
    # 機能フラグ FCC_AUTO_LOOKUP=1（dryrun は判定だけ）の時だけ（既定 OFF。OFF ならマスターに無い型番は保留で、
    # 通信・登録をしない）、マスターに無い型番は fcc_lookup.research で自動確認する（2026-12-18: 商品画像の現物の
    # FCC 表示で型番と FCC ID が同じ表示に明瞭に読め、商品の型番と一致する時だけ。Apple・Garmin の認証型番は
    # マスターに登録、それ以外はこの商品だけ。画像の読み取りは FCC_VISION=1 の時だけ）。
    smartwatch_specifics = None
    fcc_value = None
    if category_group == watch_check.WATCH_CATEGORY_GROUP:
        sw_why = watch_check.smartwatch_reason(vendor_name, preset_category_id(conn, preset),
                                               rec.get("yahoo_category_id"), rec.get("title_jp"))
        fr = fcc.resolve(conn, default_brand_en, rec.get("title_jp"), rec.get("description"), sw_why,
                         images=rec.get("images") or [],
                         researcher=fcc_lookup.research if fcc_lookup.enabled() else None)
        hold_why = None
        if fr.status == fcc.CHECK_FAILED:
            print(f"  └─ [SKIP] {fr.reason}（次回以降に再照合）", flush=True)
            return None, debug_unavailable_dump, writes_since_commit, 0, 0
        if fr.status == fcc.HOLD:
            hold_why = fr.reason
        elif fr.status == fcc.OK and sw_why:
            smartwatch_specifics, hold_why = fcc.smartwatch_specifics(default_brand_en, rec.get("title_jp"), fr)
        if hold_why:
            print(f"  └─ [FCC] {fcc.HOLD_HEAD}: {fr.wireless} / {hold_why}", flush=True)
            rec["listing_head"] = fcc.HOLD_HEAD
            rec["listing_detail"] = _truncate_for_db2(f"{fr.wireless} / {hold_why}", 200)
            upsert_vendor_item(conn, rec)
            conn.commit()
            release_vendor_item(conn, vendor_name, sku)
            return None, debug_unavailable_dump, 0, 1, 0
        if fr.status == fcc.OK:
            fcc_value = fr.fcc_id
            print(f"  └─ [FCC] {fr.wireless} → FCC ID={fr.fcc_id}（{fr.reason}）", flush=True)
            if smartwatch_specifics:
                print(f"  └─ [SMARTWATCH] → eBay {watch_check.SMARTWATCH_EBAY_CATEGORY_ID} "
                      f"Model={smartwatch_specifics['model']} Case Size={smartwatch_specifics['case_size']} "
                      f"Band={smartwatch_specifics['band_material']}", flush=True)
                category_id_ebay, type_ebay, department = watch_check.SMARTWATCH_EBAY_CATEGORY_ID, "", ""

    # === トレカ: 単品以外（BOX・パック・まとめ等）と、グレードを正しく渡せない鑑定品の NG（2026-11-24） ===
    # 183454（単品カード）への誤出品と、鑑定品を未鑑定の Condition で出すのを防ぐ。
    # 偽物疑いと同じく 出品不可flg=1 にして候補から外す（毎回の再判定をしない）。
    if category_group in card_listing_check.CARD_CATEGORY_GROUPS:
        card_attrs = rec.get("card_attributes") if vendor_name == "メルカリshops" else rec.get("item_attributes")
        card_ng = None
        if category_group in card_games.NEW:
            rec["card_game"] = card_games.new_game(category_group, dict(rec, preset=preset))
            if not rec["card_game"] or vendor_name not in (source_checks.R, source_checks.Y, source_checks.YS):
                card_ng = (source_checks.HOLD, "カードのゲーム不一致または特定不可")
        if not card_ng and str(category_id_ebay) == "183454" and source_checks.psa_pair(vendor_name, category_group, rec):
            category_id_ebay = source_checks.PAIR_CATEGORY
        elif str(category_id_ebay) == source_checks.PAIR_CATEGORY:
            card_ng = (source_checks.HOLD, "2枚セットの裏付け不足")
        elif not card_ng:
            if vendor_name in (source_checks.R, yahoo.VENDOR_NAME, YS_VENDOR_NAME):
                card_attrs, card_ng = source_checks.card_evidence(vendor_name, category_group, rec, CARD_GRADER_VALUE_IDS)
                rec["item_attributes"] = card_attrs
            card_ng = card_ng or card_listing_check.card_listing_ng(
                vendor_name, rec.get("title_jp"), card_attrs,
                parse_card_grade_text, CARD_GRADER_VALUE_IDS, CARD_GRADE_VALUE_IDS,
            )
        if card_ng:
            ng_head, ng_reason = card_ng
            print(f"  └─ [NG] {ng_head}: {ng_reason}", flush=True)
            rec["listing_head"] = ng_head
            rec["listing_detail"] = ng_reason
            upsert_vendor_item(conn, rec)
            if ng_head != source_checks.HOLD:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE trx.vendor_item SET 出品不可flg = 1 WHERE vendor_name = ? AND vendor_item_id = ?",
                        vendor_name, sku,
                    )
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === Yahoo!フリマ: カテゴリーグループごとの NG（腕時計以外・レンズ種別不明） ===
    # 検索時にタイトルで除外しているが、検索前から保存済みの商品と、説明文にだけ書かれている場合（腕時計）をここで止める。
    # 偽物疑いと同じく 出品不可flg=1 にして候補から外す（毎回の再判定をしない）。
    if vendor_name == yahoo.VENDOR_NAME:
        # 腕時計は上の watch_check で判定済み（2026-12-03 から全仕入先）
        ng_reason = (yahoo.listing_ng_reason_rec(rec, category_group)
                     if category_group != watch_check.WATCH_CATEGORY_GROUP else None)
        if ng_reason:
            ng_head = yahoo.LISTING_NG_HEADS[category_group]
            print(f"  └─ [NG] {ng_head}: {ng_reason}", flush=True)
            rec["listing_head"] = ng_head
            rec["listing_detail"] = ng_reason
            upsert_vendor_item(conn, rec)
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE trx.vendor_item SET 出品不可flg = 1 WHERE vendor_name = ? AND vendor_item_id = ?",
                    vendor_name, sku,
                )
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

        # Department: メンズ・レディースのカテゴリーでも、タイトルに性別が明記されていればそちらにする
        # スマートウォッチ（178893）は Department を入れない（2026-12-07）
        corrected = department if smartwatch_specifics else yahoo.department_from_title(rec.get("title_jp"), department)
        if corrected != department:
            print(f"  └─ [DEPT] {department} → {corrected}（タイトル）", flush=True)
            department = corrected

        # レンズ: Yahoo!フリマの交換レンズは単焦点／ズームが1カテゴリーなので、Type はタイトルから決める
        # （決められない商品は上の NG で止めている）
        if category_group == yahoo.LENS_CATEGORY_GROUP:
            type_ebay, lens_why = yahoo.lens_type_from_title(rec.get("title_jp"))
            print(f"  └─ [TYPE] {type_ebay}（{lens_why}）", flush=True)

    drafting_risk = _drafting_shipping_risk(rec.get("title_jp") or "")
    if drafting_risk:
        return _precheck_ng(
            conn, rec, vendor_name, sku, preset, account, "NG(大型製図用品)",
            f"高額送料の可能性がある製図用品: {drafting_risk}", "大型製図用品",
            debug_unavailable_dump, writes_since_commit,
        )

    # === ラクマ: 購入申請ありNG ===
    # class="item__icon request-required"（「すぐに購入可」。タグはspanのこともdivのこともある）
    # が存在しない場合、購入申請が必要な商品のためeBay出品処理へは進めない。
    if vendor_name == "ラクマ" and rec.get("purchase_request_required"):
        rec["listing_head"] = "NG(購入申請あり)"
        rec["listing_detail"] = "request-required element not found"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === ラクマ: 更新時期NG（.time_ago の文字列判定。メルカリのvendor_updated_at判定とは分離） ===
    # last_updated_str は parse_detail_rakuma() が同じ詳細GETレスポンスから既に取得済みの値を
    # そのまま使う（追加のHTTP GETは発生しない）。1ヶ月前まではOK、2ヶ月前以上・年単位はNG。
    # 古いと判定した時点でseller処理(upsert_mst_seller_from_rec等)を省略するため、
    # あえてseller関連チェックより前に置く。seller_idはtrx.vendor_itemへ記録されるが
    # mst.sellerへは登録されない状態のままになる。この状態自体は問題ではなく、
    # 対応するfn_take_one_candidates側（seller_id有り+mst.seller無しをブロックしない）
    # の修正とセットで、後日この商品が価格変更等で復活した際に
    # 改めてheavy_check_detailへ到達し、そこでseller情報を取得・登録できる設計とする。
    if vendor_name == "ラクマ":
        stale = is_rakuma_update_too_old(rec.get("last_updated_str"))
        if stale is None and rec.get("last_updated_str") is not None:
            print(f"[WARN] ラクマ time_ago 未知形式: sku={sku} text={rec.get('last_updated_str')!r} url={item_url}", flush=True)
        elif stale is None:
            print(f"[WARN] ラクマ time_ago 取得不可: sku={sku} url={item_url}", flush=True)
        elif stale:
            rec["listing_head"] = "NG(古い更新)"
            rec["listing_detail"] = rec.get("last_updated_str") or ""
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 必須項目チェック ===
    if not (rec.get("description") or "").strip():
        rec["listing_head"] = "説明文なし"
        rec["listing_detail"] = "メルカリ商品説明が空"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    seller_id = (rec.get("seller_id") or "").strip()
    if not seller_id:
        rec["listing_head"] = "解析失敗"
        rec["listing_detail"] = "seller_idが空"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 0, 1

    # ラクマでショップIDと数字IDの両方が判明した場合、まず既存の数字ID仮登録行を
    # 直接UPDATEしてショップID正式行へ昇格させることを試みる（is_ng等が失われる窓を作らない）。
    # 昇格できた場合はupsert_mst_seller_from_rec()の無条件UPSERT（新規INSERT時にis_ng=0で
    # 作られてしまう）を呼ばずに済ませる。
    promoted = False
    if vendor_name == "ラクマ":
        numeric_id = (rec.get("seller_id2") or "").strip() or None
        if numeric_id and numeric_id.isdigit() and not seller_id.isdigit() and numeric_id != seller_id:
            promoted = promote_numeric_seller_to_shop_row(
                conn, vendor_name, seller_id, numeric_id,
                (rec.get("seller_name") or "").strip() or None, rec.get("rating_count"),
            )
    else:
        numeric_id = None

    if promoted:
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
    else:
        # ラクマ・メルカリ共通: seller_idがtrx.vendor_itemに既にあっても、mst.seller側に
        # 実データがあるとは限らない（古い更新でここへ来ていなかった等）。
        # upsert_mst_seller_from_rec()は無条件のupsertのため、既存有無に関わらず
        # 都度呼んで問題ない（キャッシュを壊さず最新化するだけ）。
        upsert_mst_seller_from_rec(conn, vendor_name, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)

        # 昇格できなかった場合（仮登録行が無い/ショップID正式行が既に存在する等）は、
        # 既存の統合処理へフォールバックする
        # （merge_numeric_seller_into_shop_row()が内部でcommit済みのためカウンタをリセット）。
        if vendor_name == "ラクマ" and numeric_id:
            merge_numeric_seller_into_shop_row(conn, vendor_name, seller_id, numeric_id)
            writes_since_commit = 0

    # === 1) 価格条件NG (最新価格でのレンジチェック) ===
    # スクレイピングした最新価格が、アカウントの担当レンジ外になっていないか確認
    current_cost = rec.get("price")
    if current_cost is None or current_cost < low_jpy_target or current_cost > high_jpy_target:
        rec["listing_head"] = "計算価格が範囲外"
        rec["listing_detail"] = f"最新価格:{current_cost} (Range:{low_jpy_target}-{high_jpy_target})"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0


    # === 2) 配送条件NG ===
    is_ng_page, has_info_page = _check_shipping_condition_values(
        rec.get("shipping_region"),
        rec.get("shipping_days"),
    )
    if has_info_page and is_ng_page:
        rec["listing_head"] = "配送条件NG"
        rec["listing_detail"] = "shipping_region/shipping_days(実ページ)判定"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 3) 古い更新（NG） ===
    vendor_updated_at = rec.get("vendor_updated_at")

    if vendor_updated_at is not None:
        target_dt = vendor_updated_at.replace(tzinfo=None) 
        days_old = (datetime.now() - target_dt).days
        if target_dt < datetime.now() - timedelta(days=40):
            rec["listing_head"] = "古い更新"
            rec["listing_detail"] = f"{days_old}日前"
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 3.5) 低需要NG（30日経過 & いいね<=1） ===
    vendor_created_at = rec.get("vendor_created_at")
    num_likes = rec.get("num_likes", 0)

    if vendor_created_at is not None:
        target_dt = vendor_created_at.replace(tzinfo=None)
        if target_dt < datetime.now() - timedelta(days=30) and num_likes <= 1:
            rec["listing_head"] = "低需要NG"
            rec["listing_detail"] = f"created_at={vendor_created_at}, likes={num_likes}"

            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)

            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 4.5) セラー判定 ===
    # 通常評価数閾値・High Risk評価数閾値は mst.vendors を唯一の設定元とする。
    rating_count = rec.get("rating_count")
    base_rating_threshold, high_risk_rating_threshold = get_vendor_rating_thresholds(conn, vendor_name)
    threshold = base_rating_threshold

    if rating_count is None:
        rec["listing_head"] = "解析失敗"
        rec["listing_detail"] = "rating_countが取得できない"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 0, 1

    with conn.cursor() as cur:
        cur.execute(
            "SELECT is_ng, allow_new_items FROM mst.seller WHERE vendor_name = ? AND seller_id = ?",
            (vendor_name, seller_id),
        )
        row = cur.fetchone()
    allow_new_items = row[1] if row else 0

    if row and row[0] == 1:
        rec["listing_head"] = "NG(セラーNG)"
        rec["listing_detail"] = "mst.seller.is_ng = 1"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    if rating_count < threshold:
        rec["listing_head"] = "NG(セラー評価)"
        rec["listing_detail"] = f"rating_count={rating_count} < threshold={threshold}"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 4.6) 新品フィルタ ===

    # ① condition未取得 → NG
    item_condition_id = rec.get("item_condition_id")

    if item_condition_id is None:
        rec["listing_head"] = "NG(状態未取得)"
        rec["listing_detail"] = "item_condition_id is NULL"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    from apps.common import small_shoulder
    bag_fields = None
    def hold_shoulder(reason):
        rec["listing_head"] = "保留(小型バッグ確認)"
        rec["listing_detail"] = reason
        upsert_vendor_item(conn, rec)
        return None, debug_unavailable_dump, _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT), 1, 0
    mens_bag = category_group == small_shoulder.MEN_GROUP
    if category_group in small_shoulder.BAGS or str(category_id_ebay) in ("169291", "52357"):
        bag_fields, reason = small_shoulder.check(rec.get("title_jp"), rec.get("description"), men=mens_bag)
        if (mode != "DDP_BAG" or not default_brand_en or not bag_fields
                or small_shoulder.BAGS.get(category_group) != (str(category_id_ebay), department)
                or (mens_bag and account != "川島")):
            return hold_shoulder(reason or "設定不足")
    if ((mens_bag or (account == "谷川③" and category_group in ("財布", small_shoulder.GROUP)))
            and item_condition_id not in (2, 3, 4)):
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account,
                            "NG(中古対象外)", str(item_condition_id), "中古",
                            debug_unavailable_dump, writes_since_commit)

    # === 4.6) 高リスク商品フィルタ ===
    # 高リスク商品 → 信頼セラーのみ
    # 新品ルール（ペン/製図用品は除外）は既存仕様のまま維持。
    # High Riskカテゴリー／ブランドの判定基準は
    # mst.category_groups.is_high_risk / mst.presets_brand.is_high_risk_brand を唯一の設定元とする
    # （dbo.fn_take_one_candidates側も同じマスタを参照）。
    is_high_risk = False

    # 新品
    if item_condition_id == 1 and category_group != "ペン" and category_group != "製図用品":
        is_high_risk = True

    # High Riskカテゴリー（DBマスタ参照。腕時計もこれによりHigh Risk対象になる）
    if is_category_group_high_risk(conn, category_group):
        is_high_risk = True

    # High Riskブランドの中古品（DBマスタ参照）
    if (
        item_condition_id != 1
        and is_brand_high_risk(conn, default_brand_en)
    ):
        is_high_risk = True

    if is_high_risk:

        print(
            "[HIGH_RISK_CHECK]",
            f"seller_id={seller_id}",
            f"rating_count={rating_count}",
            f"type={type(rating_count)}",
            f"allow_new_items={allow_new_items}",
            f"default_brand_en={default_brand_en}",
            f"item_condition_id={item_condition_id}",
        )



        allow_high_risk = False

        # DB許可済み
        if allow_new_items == 1:
            allow_high_risk = True

        # 高評価セラー（閾値は mst.vendors.high_risk_rating_threshold を参照）
        if rating_count >= high_risk_rating_threshold:
            allow_high_risk = True

        if not allow_high_risk:
            rec["listing_head"] = "NG(高リスク商品制限)"
            rec["listing_detail"] = (
                f"allow_new_items != 1 and rating_count={rating_count} < {high_risk_rating_threshold}"
            )

            upsert_vendor_item(conn, rec)

            writes_since_commit += 1
            writes_since_commit = _maybe_commit(
                conn,
                writes_since_commit,
                BATCH_COMMIT
            )

            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 4.9) 危険素材・規制素材判定（全カテゴリー。2026-11-04 apps/publish/material_check.py） ===
    # 一次: 日本語タイトル・説明文・素材欄のキーワードを前後の語で判定。疑わしい商品だけ二次: 写真と説明文をAIで確認。
    # NG(本物) → NG(危険素材)、判断不能・AIエラー・記載の矛盾 → 保留(素材確認)。どちらも候補から外れる。
    # 結果は trx.material_check に保存し、同じ文面なら再判定しない。
    jp_title = (rec.get("title_jp") or "").strip()
    desc_jp = (rec.get("description") or "").strip()

    material_result = check_material_with_cache(
        conn, vendor_name, sku, jp_title, desc_jp,
        rec.get("item_attributes"), rec.get("images") or [],
        item_condition_id=rec.get("item_condition_id"),
    )
    material_label_keys = material_labels(material_result)  # 出品可の本物の動物素材（英語タイトル・説明文に明記する）
    if material_result.result != "OK" or material_result.stage:
        print(
            f"  └─ [MATERIAL] {material_result.result} stage={material_result.stage}"
            f"{' (前回の判定)' if material_result.cached else ''} {material_result.reason[:150]}",
            flush=True,
        )
    if material_result.result == "NG" and "象牙" in material_result.materials:
        # 象牙（本物・象牙モチーフ/調/風・模造象牙。2026-12-03）は出品不可flg=1 にし、出品前除外として trx.policy_event に残す
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(危険素材)", material_result.reason,
                            "象牙", debug_unavailable_dump, writes_since_commit)
    if material_result.result in ("NG", "HOLD"):
        rec["listing_head"] = "NG(危険素材)" if material_result.result == "NG" else "保留(素材確認)"
        rec["listing_detail"] = material_result.reason
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 4.95) eBay 外への誘導（2026-12-17 apps/common/external_contact.py。全アカウント・全仕入先・初回/再出品） ===
    # 英訳に渡す日本語の説明文から、SNS のアカウント・URL・フォロー等の案内・インスタライブ等での紹介・電話/店頭など
    # eBay の外での連絡の案内の文だけを除く（rec["description"] は元のまま保存する）。英語の説明文も 6.7) で同じく除く。
    # 消す文に状態・欠陥・サイズ等の記載がある・消すと説明文が空になる → 保留(外部誘導確認)（出品不可flg は立てない）。
    ext_jp = external_contact.review_text(desc_jp)
    if ext_jp.hold_reason:
        return _external_contact_hold(conn, rec, sku, ext_jp.hold_reason, debug_unavailable_dump, writes_since_commit)
    if ext_jp.removed:
        print(f"  └─ [EXTERNAL] 説明文(日本語)から外部誘導の文を除外 {len(ext_jp.removed)}件: "
              f"{' / '.join(ext_jp.removed)[:200]}", flush=True)
    desc_jp_for_en = ext_jp.text

    # === 5) ジャンク品・動作未確認判定（デジカメ・腕時計） ===
    if category_group in ("デジカメ", "腕時計", "ビデオカメラ","レンズ"):
        is_junk, junk_reason = has_junk_or_defective_condition(
            jp_title=jp_title,
            jp_description=desc_jp,
        )
        if is_junk:
            print(f"  └─ [NG] ジャンク疑い判定により却下: {junk_reason}")
            rec["listing_head"] = "NG(ジャンク疑い)"
            rec["listing_detail"] = junk_reason or "Junk / defective / no operation guarantee"
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0


    # =========================
    # GA 補色・修復チェック
    # =========================
    cost_jpy = rec["price"]
    if mode == "DDP_BAG":
        band, fee = small_shoulder.shipping_band(rec.get("title_jp"), rec.get("description"))
        if not bag_fields or fee is None:
            return hold_shoulder("バッグ設定/寸法対象外")
        start_price_usd = compute_start_price_usd(cost_jpy, mode, bag_shipping_jpy=fee)
        print(f"[BAG] account={account} SKU={sku} size={band} shipping_jpy={fee}")
    else:
        start_price_usd = compute_start_price_usd(cost_jpy, mode)
    if not start_price_usd:
        # print(f"  └─ [NG] compute_start_price_usd が None を返しました")
        return None, debug_unavailable_dump, writes_since_commit, 1, 0
    price_decimal = Decimal(start_price_usd)
    if ((mens_bag and not (100 <= price_decimal <= 400)) or
            (account == "谷川③" and category_group in ("財布", small_shoulder.GROUP) and not (300 <= price_decimal <= 600))):
        rec["listing_head"] = "計算価格が範囲外"
        rec["listing_detail"] = str(price_decimal)
        upsert_vendor_item(conn, rec)
        return None, debug_unavailable_dump, _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT), 1, 0
    # print(f"  └─ [INFO] 出品計算価格: {price_decimal} USD")

    # 実際にGA対象か？
    is_ga_actual = (
        mode == "GA"
        and price_decimal >= Decimal("500.00")
    )

    if is_ga_actual:

        is_ng, reason = has_color_touchup_or_repair(
            jp_title=jp_title,
            jp_description=desc_jp,
        )

        if is_ng:
            print(f"  └─ [NG] GA補色/修復判定により却下: {reason}")
            rec["listing_head"] = "NG(GA補色)"
            rec["listing_detail"] = reason or "Color touch-up / repair indicated"

            upsert_vendor_item(conn, rec)

            writes_since_commit += 1
            writes_since_commit = _maybe_commit(
                conn, writes_since_commit, BATCH_COMMIT
            )

            return None, debug_unavailable_dump, writes_since_commit, 1, 0   

    # === 5.8) ノベルティ・非売品（2026-12-02 apps/publish/novelty_check.py。全アカウント・全仕入先） ===
    # ブランド公式の物・付属品だけがノベルティの物も出品しない。出品不可flg=1 にして、出品前除外として記録する
    # （eBay の違反ではないので trx.listing_block には入れない）。
    nov_reason = novelty_reason(jp_title, desc_jp, category_group)
    if nov_reason:
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(ノベルティ)", nov_reason,
                            "ノベルティ", debug_unavailable_dump, writes_since_commit)

    # === 5.9) 日本語の商品名: 他社モデル名（腕時計）・ブランド不一致（2026-12-02 apps/publish/brand_check.py） ===
    # 翻訳の前に止める（翻訳の費用をかけない）。英語タイトルは翻訳の後（6.1）で同じ判定をする。
    # Item Specifics の Brand はプリセットのブランド（default_brand_en）なので、商品名が別のブランドなら出品しない。
    brand_check_on = bool(default_brand_en) and category_group not in card_listing_check.CARD_CATEGORY_GROUPS
    if brand_check_on:
        model_ng = brand_check.other_model_reason(jp_title, default_brand_en, category_group, "日本語の商品名")
        if model_ng:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(偽物疑い)", model_ng,
                                "他社モデル名", debug_unavailable_dump, writes_since_commit)
        brand_aliases = brand_check.load_brand_aliases(conn)
        brand_ng = brand_check.brand_mismatch_reason(jp_title, default_brand_en, brand_aliases, "日本語の商品名")
        # 2026-12-04: 商品名にも説明文にもプリセットのブランドが無い時だけ、AI で商品自体のブランドを確かめる
        # （Item Specifics の Brand = プリセットのブランドなので、別メーカーの商品をそのまま出品しない）。
        if not brand_ng and brand_check.needs_ai_brand_check(jp_title, desc_jp, default_brand_en, brand_aliases):
            try:
                brand_ng = brand_check.ai_brand_mismatch_reason(jp_title, desc_jp, default_brand_en, brand_aliases)
            except Exception as e:
                # 判定できないまま出品しない。出品不可にはせず、翻訳空返しと同じく今回は見送る
                # （processing_at が残るので当日は再取得されず、翌日 3:00 のロック解除で再判定される）。
                print(f"  └─ [BRAND] AIのブランド判定に失敗 → 今回は出品せず次回に再判定: "
                      f"{type(e).__name__}: {str(e)[:200]}", flush=True)
                rec["listing_head"] = "保留(ブランド判定失敗)"
                rec["listing_detail"] = f"{type(e).__name__}: {str(e)[:500]}"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                return None, debug_unavailable_dump, writes_since_commit, 0, 1
        if brand_ng:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(ブランド不一致)", brand_ng,
                                "ブランド不一致", debug_unavailable_dump, writes_since_commit)

    # === 6) 翻訳/整形（OKルート） ===
    is_watch = category_group == watch_check.WATCH_CATEGORY_GROUP
    existing_en = None if category_id_ebay == source_checks.PAIR_CATEGORY else fetch_existing_title_en(conn, vendor_name, sku)
    if existing_en:
        # 腕時計: 保存済みの英語タイトルに Desk/Table/Wall/Alarm Clock 等があれば、言い換え（finalize_title_en）の前に止める
        clk = watch_check.clock_reason_en(existing_en) if is_watch else None
        if clk:
            rec["title_en"] = existing_en
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, watch_check.NG_HEAD,
                                f"置時計・掛時計等: {clk}", watch_check.CODE_CLOCK, debug_unavailable_dump,
                                writes_since_commit)
        # 保存済みのタイトルにも置換ルールと禁止表現の除去を出品時に適用する（結果は upsert で DB にも残る）
        rec["title_en"] = clean_for_ebay(ensure_title_labels(
            finalize_title_en(adjust_title_materials(existing_en, material_result), jp_title, category_id_ebay),
            material_label_keys))
    else:
        expected_brand_en = default_brand_en
        title_en_raw = translate_to_english(
            _card_title_source(rec.get("title_jp") or "", category_id_ebay),
            rec.get("description") or "",
            expected_brand_en=expected_brand_en,
            category_group=category_group,
        ) or ""

        if not title_en_raw.strip():
            rec["listing_head"] = "翻訳空返し"
            rec["listing_detail"] = ""
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 0, 1

        title_en_post = postprocess_title(rec.get("title_jp") or "", rec.get("description") or "", title_en_raw)
        clk = watch_check.clock_reason_en(title_en_post) if is_watch else None
        if clk:   # 腕時計: 翻訳に Desk/Table/Wall/Alarm Clock 等があれば、言い換えの前に止める
            rec["title_en"] = title_en_post
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, watch_check.NG_HEAD,
                                f"置時計・掛時計等: {clk}", watch_check.CODE_CLOCK, debug_unavailable_dump,
                                writes_since_commit)
        title_en = finalize_title_en(adjust_title_materials(title_en_post, material_result), jp_title, category_id_ebay)
        rec["title_en"] = clean_for_ebay(ensure_title_labels(title_en, material_label_keys))

    # === 6.1) 偽ブランド品の疑い（2026-11-08 apps/publish/counterfeit_check.py） ===
    # 出品者が真贋を保証しない記載・FAKE/NOT・素材の言い換え後も英語タイトルに残る fake/replica 等。
    # 語を消して出品はしない（規制の回避になるため）。出品不可flg=1 にして候補から外す。
    # 2026-12-02: 出品前除外として trx.policy_event に残し、別の仕入先の同じ商品も止める（trx.listing_block）。
    cf_reason = counterfeit_reason(jp_title, desc_jp, rec.get("title_en") or "")
    if cf_reason:
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(偽物疑い)", cf_reason,
                            "偽物疑い", debug_unavailable_dump, writes_since_commit)

    # === 6.2) 英語タイトル: 他社モデル名（腕時計）・ブランド不一致（2026-12-02） ===
    # 保存済みの英語タイトル（2026-05 にロエベの財布の保存済みタイトルが "CHANEL ..." になっていた）と、
    # 翻訳がプリセットのブランドと違うブランドを書いた場合を止める。Brand（Item Specifics）= default_brand_en。
    if brand_check_on:
        title_en_now = rec.get("title_en") or ""
        model_ng = brand_check.other_model_reason(title_en_now, default_brand_en, category_group, "英語タイトル")
        if model_ng:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(偽物疑い)", model_ng,
                                "他社モデル名", debug_unavailable_dump, writes_since_commit)
        brand_ng = brand_check.brand_mismatch_reason(
            title_en_now, default_brand_en, brand_check.load_brand_aliases(conn), "英語タイトル")
        if brand_ng:
            # 日本語の商品名は合っている（5.9 を通った）のに英語タイトルだけ違う = 誤訳・保存済みタイトルの誤り。
            # 1回だけ翻訳し直す（モンテグラッパ → "Montblanc"、ロエベ → 保存済みの "CHANEL ..." 等）。それでも違えば出品しない。
            print(f"  └─ [BRAND] {brand_ng} → 翻訳し直す: {title_en_now[:80]}", flush=True)
            retry_raw = translate_to_english(_card_title_source(jp_title, category_id_ebay), rec.get("description") or "",
                                             expected_brand_en=default_brand_en, category_group=category_group) or ""
            if retry_raw.strip():
                retry_en = clean_for_ebay(ensure_title_labels(
                    finalize_title_en(adjust_title_materials(postprocess_title(jp_title, rec.get("description") or "",
                                                                               retry_raw), material_result),
                                      jp_title, category_id_ebay),
                    material_label_keys))
                retry_ng = (brand_check.other_model_reason(retry_en, default_brand_en, category_group, "英語タイトル")
                            or brand_check.brand_mismatch_reason(
                                retry_en, default_brand_en, brand_check.load_brand_aliases(conn), "英語タイトル")
                            or counterfeit_reason(jp_title, desc_jp, retry_en))
                if not retry_ng:
                    print(f"  └─ [BRAND] 翻訳し直したタイトル: {retry_en[:80]}", flush=True)
                    rec["title_en"] = retry_en
                    brand_ng = None
                else:
                    brand_ng = f"{brand_ng}（翻訳し直しても: {retry_ng}）"
        if brand_ng:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(ブランド不一致)", brand_ng,
                                "ブランド不一致", debug_unavailable_dump, writes_since_commit)

    # 新規翻訳・再翻訳で初めて社外品等が判明する場合も同じ判定。
    hold = authenticity_hold(account, category_group, default_brand_en, rec.get("title_jp"),
                             rec.get("description"), rec.get("title_en"))
    if hold:
        return hold_for_authenticity(hold)

    # カメラモデル取得 (デジカメのみ)
    camera_models = None
    if category_group in ("デジカメ", "ビデオカメラ","レンズ"):
        camera_models = extract_camera_model(
            rec.get("title_jp") or "",
            rec.get("description") or "",
        )
        _mjp = (camera_models or {}).get("model_jp", "")
        _mus = (camera_models or {}).get("model_us", "")
        if _mjp and _mus and _mjp != _mus:
            print("######################################################################")
            print("# 🌎 CAMERA MODEL CANDIDATE")
            print(f"# SKU       : {sku}")
            print(f"# JP MODEL  : {_mjp}")
            print(f"# US MODEL  : {_mus}")
            print("######################################################################")

    # レンズ（ズーム）カテゴリ専用: eBay Item Specifics(AI)取得＋不足時Skip
    # category_id_ebay == "3323"(ズーム)のみ対象。単焦点(3223)は対象外。
    lens_specifics = None
    if category_id_ebay == "3323":
        lens_specifics = extract_lens_item_specifics(
            rec.get("title_jp") or "",
            rec.get("description") or "",
            default_brand_en or "",
        )
        missing_keys = [
            k for k in ("Maximum Aperture", "Focal Length", "Mount")
            if not lens_specifics.get(k)
        ]
        if missing_keys:
            print(f"🚫 レンズItem Specifics不足のためSkip: SKU={sku} missing={missing_keys}")
            rec["listing_head"] = "NG(レンズ情報不足)"
            rec["listing_detail"] = f"missing={','.join(missing_keys)}"
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

        # Focus TypeはAIを使わずMountからルールベースで決定
        lens_specifics["Focus Type"] = determine_lens_focus_type(lens_specifics.get("Mount"))

    _model_jp_desc = (camera_models or {}).get("model_jp", "")
    _model_us_desc = (camera_models or {}).get("model_us", "")

    desc_jp = desc_jp_for_en   # 4.95) で外部誘導の文を除いた日本語の説明文
    desc_en = ""
    if desc_jp:
        try:
            expected_brand_en = default_brand_en
            desc_en_raw = generate_ebay_description(
                rec.get("title_en") or "",
                desc_jp,
                expected_brand_en=expected_brand_en,
                model_jp=_model_jp_desc,
                model_us=_model_us_desc,
                category_group=category_group,
            )
            desc_en = fix_faux_material_en(clean_for_ebay(desc_en_raw))  # 説明文の Fake Pearl 等も Faux に
            desc_en = ivory_check.fix_marmont(desc_en, jp_title, desc_jp)  # GG Mammoth → GG Marmont（誤訳）
        except Exception as e:
            print(f"[WARN] description_gen_failed SKU={sku}: {e}")

    if category_group == card_games.WS:
        # 箔押しサインを直筆と記載しない。画像や原文だけで直筆の保証はできない。
        if re.search(r"直筆|手書きサイン", (rec.get("title_jp") or "") + "\n" + desc_jp):
            rec["listing_head"] = source_checks.HOLD
            rec["listing_detail"] = "直筆サインの確認が必要"
            upsert_vendor_item(conn, rec)
            return None, debug_unavailable_dump, _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT), 1, 0
        rec["title_en"] = smart_truncate80(card_games.stamped(rec.get("title_en") or ""))
        desc_en = card_games.stamped(desc_en)

    if category_id_ebay == source_checks.PAIR_CATEGORY:
        english = (rec.get("title_en") or "") + "\n" + desc_en
        if re.search(r"\b(?:single card|only one card|one card only|ungraded|PSA\s*[1-9](?!\d)|"
                     r"(?:1|[3-9]|\d{2,})[ -]cards?|(?:lot|set) of (?:1|[3-9]|\d{2,}))\b", english, re.I):
            rec["listing_head"] = source_checks.HOLD
            rec["listing_detail"] = "2枚セットと英訳が不一致"
            upsert_vendor_item(conn, rec)
            writes_since_commit = _maybe_commit(conn, writes_since_commit + 1, BATCH_COMMIT)
            return None, debug_unavailable_dump, writes_since_commit, 1, 0

    # === 6.7) 英語の説明文の eBay 外への誘導（2026-12-17 external_contact。<br> と HTML のタグは残して文だけ除く） ===
    if desc_en:
        ext_en = external_contact.review_text(desc_en, english=True)
        if ext_en.hold_reason:
            return _external_contact_hold(conn, rec, sku, ext_en.hold_reason, debug_unavailable_dump,
                                          writes_since_commit)
        if ext_en.removed:
            print(f"  └─ [EXTERNAL] 説明文(英語)から外部誘導の文を除外 {len(ext_en.removed)}件: "
                  f"{' / '.join(ext_en.removed)[:200]}", flush=True)
            desc_en = ext_en.text

    if not desc_en:
        desc_en = (
            f"{rec.get('title_en') or ''}\n\n"
            "Please contact us via eBay messages for details.\n"
            "Ships from Japan with tracking."
        )
    if material_label_keys:
        # 動物素材の種と毛皮の原産国（eBay 動物製品ポリシー・米国の毛皮製品表示法）
        desc_en = desc_en.rstrip() + "\n\n" + description_material_note(material_label_keys)

    # === 6.8) 腕時計: 英語の Clock（2026-12-03 apps/common/watch_check.py） ===
    # 英語タイトル・説明文に Desk/Table/Wall/Alarm Clock 等があれば、言い換えの前に止める。通った商品だけ説明文の
    # Radio-controlled clock・World clock・Railway clock 等を直す（タイトルは finalize_title_en の title_replace_rules と
    # watch_check.fix_watch_title で直してある）。
    if is_watch:
        clk = watch_check.clock_reason_en(rec.get("title_en") or "", desc_en)
        if clk:
            return _precheck_ng(conn, rec, vendor_name, sku, preset, account, watch_check.NG_HEAD,
                                f"置時計・掛時計等: {clk}", watch_check.CODE_CLOCK, debug_unavailable_dump,
                                writes_since_commit)
        desc_en = watch_check.fix_watch_description(desc_en, category_id_ebay)

    # === 6.9) 象牙（2026-12-03 apps/publish/ivory_check.py。全アカウント・全仕入先・全カテゴリー） ===
    # 日本語の象牙は 4.9 で止めてある。ここでは翻訳後の英語タイトル・説明文の規制素材の表現（Carved Ivory・Mammoth Ivory・
    # Walrus Tusk・Ivory Netsuke 等）を、言い換えの前に判定して出品しない。通った商品だけ色の Ivory を Cream に言い換える
    # （eBay は色の Ivory でも PI_APW_Ivory_ItemSpecifics_Block_102014 で拒否する）。言い換えで象牙が出品可能になることはない。
    iv_reason = ivory_check.english_material_reason(rec.get("title_en") or "", desc_en)
    if iv_reason:
        return _precheck_ng(conn, rec, vendor_name, sku, preset, account, "NG(危険素材)", iv_reason,
                            "象牙(英語)", debug_unavailable_dump, writes_since_commit)
    title_color = ivory_check.replace_ivory_color(rec.get("title_en") or "")
    if title_color != (rec.get("title_en") or ""):
        print(f"  └─ [IVORY] 色の Ivory を言い換え: {title_color[:80]}", flush=True)
        rec["title_en"] = smart_truncate80(title_color)
    desc_en = ivory_check.replace_ivory_color(desc_en)
    rec["description_en"] = desc_en
    heavy = {
        "bag_fields": bag_fields,
        "vendor_name": vendor_name,
        "sku": sku,
        "rec": rec,
        "start_price_usd": start_price_usd,
        "category_id_ebay": category_id_ebay,
        "default_brand_en": default_brand_en,
        "department": department,
        "type_ebay": type_ebay,
        "category_group": category_group,
        "camera_models": camera_models,
        "lens_specifics": lens_specifics,
        "smartwatch_specifics": smartwatch_specifics,   # スマートウォッチ（178893）の必須項目と FCC ID
        "fcc_id": fcc_value,                            # 2026-12-17 無線対応の腕時計の FCC ID（mst.fcc_id）
        "fcc_required": category_group == watch_check.WATCH_CATEGORY_GROUP and (
            fcc_value is not None or smartwatch_specifics is not None),
    }

    return heavy, debug_unavailable_dump, writes_since_commit, 0, 0

def build_pic_urls(
    *,
    rec: dict,
    sku: str,
    image_mode: str,              # "NORMAL" or "CDN"
    r2,
    r2_bucket: str,
    r2_public_base: str,
    cdn_cache: dict,              # {sku: [cdn_url,...]}
) -> list:
    """
    PicURL用のURLリストを作る。
    - NORMAL: mercariの画像URLをそのまま返す
    - CDN   : R2へuploadしてCDN URLを返す（SKU単位でキャッシュ）

    URLの ?以降（メルカリの ?<更新時刻> 等）は外さない。画像サイズの確認（500px未満の除外）は ?付きURLで
    行っているため、同じURLを渡さないと確認した画像とeBayが受け取る画像が一致しない。
    メルカリは写真を差し替えてもファイル名が同じで ? の値だけが変わり、画像サーバーが10年キャッシュするため、
    ?なしURLでは差し替え前の古い画像が返ることがある（2026-10-26 川島 237145561379 で464pxの古い画像が
    eBayに渡り、以後の価格更新が 25002 画像500px未満で永久に失敗した）。
    ?付きURLの出品は 2026-11-04 に谷川③・川島で実出品して確認済み（画像サイズも元画像と一致）。

    縦横とも500pxに足りず拡大して使う写真（rec["upscale_images"]、listing_images.select_listing_images）は、
    NORMAL・CDN のどちらでも、拡大した画像を R2 に置いてその URL を渡す（元の小さい画像は渡さない）。
    置いた URL は rec["upscaled_urls"] に残し、同じ商品の出品をやり直すときは置き直さない。
    """
    src_urls = []
    for u in (rec.get("images") or []):
        if isinstance(u, str) and u.strip().startswith("http"):
            clean = u.strip().split("#")[0]
            src_urls.append(clean)
        if len(src_urls) >= PIC_LIMIT:
            break

    upscale = {u.strip().split("#")[0] for u in (rec.get("upscale_images") or {})}
    upscaled = rec.setdefault("upscaled_urls", {})

    def _upscaled_url(idx: int, u: str) -> str:
        if u not in upscaled:
            upscaled[u] = upload_upscaled_image(r2, r2_bucket, r2_public_base, u, f"{sku}/upscaled_{idx+1}.jpg")
        return upscaled[u]

    if image_mode == "NORMAL":
        return [_upscaled_url(idx, u) if u in upscale else u for idx, u in enumerate(src_urls)]

    # CDN mode
    if sku in cdn_cache:
        return cdn_cache[sku]

    if not r2_bucket or not r2_public_base:
            print(f"[ERROR] CDN設定不足: Bucket={r2_bucket}, Base={r2_public_base}")
            return src_urls  # 設定が不完全ならメルカリの直URLを返して出品を試みる


    cdn_urls = []
    for idx, u in enumerate(src_urls):
        if u in upscale:
            cdn_urls.append(_upscaled_url(idx, u))
            continue
        key = f"{sku}/{idx+1}.jpg"
        cdn_url = upload_image_to_r2(r2, r2_bucket, r2_public_base, u, key)
        cdn_urls.append(cdn_url)

    cdn_cache[sku] = cdn_urls
    return cdn_urls

# アカウント単位の制限を示す文言（25019 の parameters に入る）。2026-11-03 の BUZZ で実測。
# 25019 は商品ごとの違反（"like new" の語・象牙・特殊文字など）とアカウント制限で同じ message になるため、
# これらを含む 25019 は商品の問題ではないとして ポリシーNG（恒久的に候補から除外）にしない。
# アカウントの新規出品制限は、制限名・日数を問わず ebay_api で AccountListingBlockedError になり、ここには来ない（2026-12-04）。
ACCOUNT_RESTRICTION_MARKERS = ("restricted your ability to list", "Tutorial_Block")


def classify_ebay_error(e: ApiHandledError):
    """
    eBay の出品失敗を、商品自体の問題で今後も出品できない「ポリシーNG」かどうかに分類する。
      - 25019（商品の内容がeBayのポリシーに違反）: ポリシーNG。ただしアカウント制限の文言を含むものは除く
      - "cannot contain javascript"（説明文に禁止文字列。25002で返る）: ポリシーNG（従来どおり）
    それ以外は None（呼び出し側で「出品失敗」）。
    以前は message に "Cannot revise listing" を含むだけで判定していたため、
    アカウント制限の 25019 も商品ごとにポリシーNGにしていた（2026-11-03 BUZZ の 2,729件）。
    """
    msg = e.message or ""
    if e.code == 25019:
        texts = [msg, *e.details]
        if any(m in t for t in texts for m in ACCOUNT_RESTRICTION_MARKERS):
            return None
        return "ポリシーNG"
    if "cannot contain javascript" in msg.lower():
        return "ポリシーNG"
    return None


def format_ebay_error_detail(e: ApiHandledError) -> str:
    """出品状況詳細に保存する内容。「コード: メッセージ」に eBay の説明文（parameters）があれば続ける。"""
    return " / ".join([str(e), *e.details])


def record_policy_event(acct, vendor_name, sku, e: ApiHandledError, policy, *, preset=None, title_en=None) -> None:
    """
    ポリシー関連の出品失敗（25019・説明文の javascript）を trx.policy_event に残す（2026-12-01。月単位の分析用）。
    ポリシーNG は商品が候補から外れて再試行されないため、記録と同時に解決にする（後で出品不可が外れて
    再び失敗した場合は新しい1件になる）。アカウント制限の 25019 は候補に戻して再試行されるため未解決のまま残し、
    その後そのアカウントで出品できた時に毎晩の付け替えで解決にする。記録に失敗しても出品処理は止めない。
    """
    is_js = "cannot contain javascript" in (e.message or "").lower()
    if e.code != 25019 and not is_js:
        return
    detail = format_ebay_error_detail(e)
    code = "javascript" if is_js and e.code != 25019 else str(e.code)
    policy_event.record(
        policy_event.CATEGORY_PUBLISH, acct, sku, code, detail,
        result=policy_event.RESULT_POLICY_NG if policy else policy_event.RESULT_PUBLISH_FAILED,
        vendor_name=vendor_name, preset=preset, title_en=title_en, resolve=bool(policy),
    )

def extract_camera_model(title_jp: str, description_jp: str) -> dict:
    """
    デジタルカメラの商品名・説明から日本型番と国際型番を返す。
    Returns: {"model_jp": "...", "model_us": "..."}
    """
    try:
        import json as _json
        client = get_openai_client()

        prompt = f"""
あなたは中古カメラの専門家です。

商品タイトルと商品説明から、eBay Item Specific の Model を抽出してください。

以下の2つを返してください：
- model_jp: 日本市場での型番（例: IXY 130, EOS Kiss X7）
- model_us: US/国際市場での対応型番（例: PowerShot ELPH 140 IS, EOS Rebel SL1）

ルール:
- ブランド名は含めない
- 色は含めない
- レンズキット等の販売形態は含めない
- 付属品は含めない
- 日本型番と国際型番が同じ場合（例: PowerShot SX710 HS）は両方に同じ値を入れる
- 国際型番が不明な場合は model_jp と同じ値を入れる
- 回答はJSON形式のみ（説明文不要）

商品タイトル:
{title_jp}

商品説明:
{description_jp}

JSON形式で回答:
{{"model_jp": "...", "model_us": "..."}}
"""

        response = client.responses.create(
            model="gpt-4o-mini",
            input=prompt,
            temperature=0
        )

        raw = (response.output_text or "").strip()
        raw = re.sub(r"^```json\s*", "", raw)
        raw = re.sub(r"\s*```$", "", raw)
        data = _json.loads(raw)
        model_jp = (data.get("model_jp") or "").strip()
        model_us = (data.get("model_us") or "").strip()
        return {"model_jp": model_jp, "model_us": model_us or model_jp}

    except Exception as e:
        print(f"extract_camera_model failed: {e}")
        return {"model_jp": "", "model_us": ""}

LENS_ITEM_SPECIFICS_KEYS = [
    "Maximum Aperture",
    "Focal Length",
    "Mount",
    "Focus Type",
]

def extract_lens_item_specifics(title: str, description: str, brand: str) -> dict:
    """
    【レンズカテゴリ専用】title/description/brand から eBay Item Specifics候補をAIで推測する。
    - XML生成へは未接続（呼び出し元は別途実装する）。
    - キー名は将来そのままXMLへ渡せるよう eBay Item Specifics の名称に合わせている。
    """
    try:
        import json as _json
        client = get_openai_client()

        prompt = f"""
あなたは中古カメラレンズの専門家です。

以下の商品タイトル・商品説明・ブランド名から、eBay Item Specifics の値を推測してください。

出力は必ず次のJSON形式のみで返してください（説明文・コードブロック不要）:
{{"Maximum Aperture": "", "Focal Length": "", "Mount": "", "Focus Type": ""}}

各項目の意味と回答形式:

- Maximum Aperture（開放F値）
  例: f/1.4, f/2.8, f/3.5-5.6

- Focal Length（焦点距離）
  例: 50mm, 24-70mm

- Mount（マウント規格）
  例: Canon EF, Canon RF, Nikon F, Nikon Z, Sony E, Sony A, Micro Four Thirds, Leica M

- Focus Type（フォーカス方式。以下のいずれかのみを返す）
  Auto
  Manual
  Auto & Manual

判定ルール:
- 商品タイトルの情報を最優先で使うこと
- 商品説明はタイトルの情報を補完する目的でのみ使うこと
- ブランドや型番から一般的に明らかな仕様（例: 型番から判明するマウントや開放F値）のみ推測してよい
- 曖昧な推測や憶測はせず、判断できない項目は null を返すこと
- JSON以外は一切出力しないこと

商品タイトル:
{title}

商品説明:
{description}

ブランド:
{brand}
"""

        response = client.responses.create(
            model="gpt-4o-mini",
            input=prompt,
            temperature=0
        )

        raw = (response.output_text or "").strip()
        raw = re.sub(r"^```json\s*", "", raw)
        raw = re.sub(r"\s*```$", "", raw)
        data = _json.loads(raw)

        return {key: (data.get(key) or None) for key in LENS_ITEM_SPECIFICS_KEYS}

    except Exception as e:
        print(f"extract_lens_item_specifics failed: {e}")
        return {key: None for key in LENS_ITEM_SPECIFICS_KEYS}

# レガシーな完全マニュアルフォーカス専用マウント（AF機構が存在しない）
_MANUAL_FOCUS_MOUNT_KEYWORDS = (
    "fd",            # Canon FD / New FD
    "leica m",       # Leica M（レンジファインダー）
    "m42",           # M42スクリューマウント
    "exakta",
    "t-mount", "t mount",
    "bronica",       # Zenza Bronica（中判）
    "contax/yashica", "c/y mount",
)

def determine_lens_focus_type(mount: str) -> str:
    """
    Mount名からFocus TypeをAIを使わずルールベースで決定する。
    レガシーな完全マニュアルマウントのみ"Manual"、それ以外は"Auto"とする。
    """
    m = (mount or "").lower()
    if any(kw in m for kw in _MANUAL_FOCUS_MOUNT_KEYWORDS):
        return "Manual"
    return "Auto"

def mark_listing_state_unknown(conn, rec: dict, acct: str, sku: str, err: Exception, is_collectibles=None) -> None:
    """
    publishOffer が一時的エラーで、eBay側で出品されたかを確認できなかった商品。
    出品失敗にすると再度出品候補になり、二重出品の恐れがあるため、出品不可にして通知する（要手動確認）。
    UNPUBLISHED出品の作り直しで再公開できなかった商品（OrphanRepublishPendingError）は、
    出品不可にせず保留（UNPUBLISHED再公開待ち）にする（mark_orphan_republish_pending）。
    """
    if isinstance(err, OrphanRepublishPendingError):
        mark_orphan_republish_pending(conn, rec, acct, sku, err, is_collectibles)
        return
    print(f"⚠️ 出品確認不可: acct={acct} SKU={sku} reason={err}")
    # メールは DB を使わないので先に送る（DB に書けない障害中でも、手で確認できるように内容を全部書く）
    send_mail(
        f"【要確認】eBay出品状態を確認できず {acct} {sku}",
        "publishOffer が一時的エラーを返したか、eBayへの出品後に DB へ記録できず、eBay側の出品と DB が一致していない"
        "可能性があります。\n"
        "二重出品を防ぐため出品不可(出品不可flg=1)にしています。eBayの出品状況を確認してください。\n\n"
        f"account: {acct}\nsku: {sku}\nvendor: {rec.get('vendor_name')}\n"
        f"collectibles: {is_collectibles}\nerror: {err}\n",
    )
    rec["listing_head"] = "出品確認不可"
    rec["listing_detail"] = str(err)
    try:
        upsert_vendor_item(conn, rec)
        with conn.cursor() as cur:
            cur.execute("UPDATE trx.vendor_item SET 出品不可flg = 1 WHERE vendor_item_id = ?", sku)
        conn.commit()
        return
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[STATE_UNKNOWN] 出品不可の記録に失敗 acct={acct} SKU={sku} err={e!r} → 新しい接続で再試行", flush=True)
    detail = str(err)
    for wait in RECORD_LISTING_RETRY_WAITS:
        if wait:
            time.sleep(wait)
        if _set_listing_state_unknown_flag(sku, detail):
            return
    # DB に書けないまま（翌日 3:00 の処理中フラグの解除で候補に戻る恐れ）→ この PC に残し、次回の起動時に出品不可にする
    _append_state_unknown_pending(acct, sku, detail)


# 出品確認不可を DB に記録できなかった商品（publish_ebay の起動時に出品不可にする。1行1件の JSON）
STATE_UNKNOWN_PENDING_PATH = _PROJECT_ROOT / "logs" / "listing_state_unknown_pending.jsonl"


def _set_listing_state_unknown_flag(sku: str, detail: str) -> bool:
    conn = None
    try:
        conn = get_sql_server_connection()
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trx.vendor_item
                   SET 出品不可flg = 1, [出品状況] = N'出品確認不可', [出品状況詳細] = ?
                 WHERE vendor_item_id = ?
            """, (detail[:4000], sku))
        conn.commit()
        print(f"[STATE_UNKNOWN] 出品不可にしました SKU={sku}", flush=True)
        return True
    except Exception as e:
        print(f"[STATE_UNKNOWN] 出品不可の記録に失敗 SKU={sku} err={e!r}", flush=True)
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _append_state_unknown_pending(acct: str, sku: str, detail: str) -> None:
    line = json.dumps({"at": datetime.now().isoformat(timespec="seconds"), "account": acct, "sku": sku,
                       "detail": detail[:4000]}, ensure_ascii=False)
    try:
        STATE_UNKNOWN_PENDING_PATH.parent.mkdir(parents=True, exist_ok=True)
        with STATE_UNKNOWN_PENDING_PATH.open("a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(f"[STATE_UNKNOWN] DB に書けないため {STATE_UNKNOWN_PENDING_PATH} に残しました SKU={sku}", flush=True)
    except OSError as e:
        print(f"[STATE_UNKNOWN] 記録ファイルにも書けません SKU={sku} err={e!r} {line}", flush=True)
        send_mail(f"【要確認】出品不可にできませんでした {acct} {sku}",
                  "DB にも記録ファイルにも書けませんでした。翌日の出品で再出品される恐れがあるため、"
                  f"手で出品不可にしてください。\n\n{line}\n")


def apply_state_unknown_pending() -> None:
    """起動時に、前回 DB に書けなかった出品確認不可の商品を出品不可にする（書けた行だけファイルから消す）。"""
    if not STATE_UNKNOWN_PENDING_PATH.exists():
        return
    try:
        lines = [l for l in STATE_UNKNOWN_PENDING_PATH.read_text(encoding="utf-8").splitlines() if l.strip()]
    except OSError as e:
        print(f"[STATE_UNKNOWN] 記録ファイルを読めません err={e!r}", flush=True)
        return
    left = []
    for l in lines:
        try:
            r = json.loads(l)
        except ValueError:
            print(f"[STATE_UNKNOWN] 読めない行を飛ばします: {l[:200]}", flush=True)
            continue
        if not _set_listing_state_unknown_flag(r["sku"], r.get("detail") or ""):
            left.append(l)
    if left:
        STATE_UNKNOWN_PENDING_PATH.write_text("\n".join(left) + "\n", encoding="utf-8")
    else:
        STATE_UNKNOWN_PENDING_PATH.unlink()


# ===== UNPUBLISHED出品の再公開待ち（保留）と再処理 =====
# offer と結び付いていない出品を終了した後に再公開できなかった商品は、eBayに出品が無い状態。
# trx.unpublished_recovery に保留として残し、一時的な失敗なら後から再公開する。
# 再処理は出品処理の中（各アカウントのループ）と、出品時間外も含めて10分ごとに動く
# inventory_monitor（mouse のタスク）の両方から行う（取り出しは UPDLOCK・READPAST で1か所だけ）。
# 保留中は他の商品として候補に出ないよう 出品不可flg=1 にし、再公開できた時に 0 に戻す。
#   status: pending（再処理待ち）/ running（処理中）/ done（出品済み）/
#           gave_up（再試行の上限に達した）/ stopped（人の確認が必要）
# gave_up / stopped は status='pending', attempts=0, next_at=SYSDATETIME() に戻せば再処理される。
# 一時的な失敗の個別メールは送らない。保留が多い・複数アカウント・長期未復旧の時だけ inventory_monitor がまとめて通知する。
ORPHAN_RETRY_BACKOFF_MIN = [30, 120, 360]     # 1〜3回目の失敗後の待ち時間。以後は ORPHAN_RETRY_DAILY_MIN ごと
ORPHAN_RETRY_DAILY_MIN = 1440
ORPHAN_RETRY_MAX_DAYS = 14                    # 保留にしてからこの日数を過ぎても再公開できなければ gave_up
ORPHAN_RECREATE_AFTER_DAYS = 2                # 同じ offer でこの日数 再公開できなければ offer を作り直す（25001以外の失敗）
# 同じ offer の再公開が 25001(http500) でこの回数続いたら、日数を待たずに offer を作り直す（次の再処理は最短の間隔）。
# 11/06〜09 貴文: 同じ offer は 25001 が5回続き、作り直した offer は1回で公開できた。
ORPHAN_RECREATE_AFTER_25001 = 3
ORPHAN_RETRY_CHECK_INTERVAL_SEC = 300         # 出品処理の中で保留を確認する間隔
ORPHAN_RETRY_STALE_MIN = 30                   # running のまま止まった行を回収するまでの時間
ORPHAN_PENDING_HEAD = "UNPUBLISHED再公開待ち"
_orphan_retry_checked_at: Dict[str, float] = {}


def _notify_orphan_pending(subject: str, row: dict, detail: str) -> None:
    send_mail(
        f"【要確認】{subject} {row['account']} {row['vendor_item_id']}",
        "publishOffer がエラーでも出品されていた（offer が UNPUBLISHED）ため元の出品を終了して作り直しましたが、\n"
        "再公開できていません（eBayに出品はありません）。\n\n"
        f"account: {row['account']}\nsku: {row['vendor_item_id']}\noffer_id: {row['offer_id']}\n"
        f"元の出品番号: {row['orphan_listing_id']}\n試行回数: {row.get('attempts')}\n状況: {detail}\n\n"
        "再処理するには trx.unpublished_recovery の行を status='pending', attempts=0, next_at=SYSDATETIME() に戻してください。\n"
        "ログ: logs/unpublished_recovery.log\n",
    )


def mark_orphan_republish_pending(conn, rec: dict, acct: str, sku: str, err, is_collectibles=None) -> None:
    status = "pending" if err.retryable else "stopped"
    streak = 1 if getattr(err, "publish_code", None) == 25001 else 0
    print(f"⏸ UNPUBLISHED再公開待ち: acct={acct} SKU={sku} status={status} reason={err}")
    rec["listing_head"] = ORPHAN_PENDING_HEAD
    rec["listing_detail"] = str(err)
    rec["processing_by"] = None
    rec["processing_at"] = None
    upsert_vendor_item(conn, rec)
    with conn.cursor() as cur:
        cur.execute("UPDATE trx.vendor_item SET 出品不可flg = 1 WHERE vendor_item_id = ?", sku)
        cur.execute("""
            MERGE trx.unpublished_recovery WITH (HOLDLOCK) AS T
            USING (SELECT ? AS account, ? AS vendor_item_id) AS S
               ON T.account = S.account AND T.vendor_item_id = S.vendor_item_id
            WHEN MATCHED THEN UPDATE SET
                vendor_name = ?, offer_id = ?, orphan_listing_id = ?, since_utc = ?, is_collectibles = ?,
                status = ?, attempts = 0, next_at = DATEADD(MINUTE, ?, SYSDATETIME()), last_error = ?,
                new_listing_id = NULL, offer_payload = NULL, offer_recreated_utc = NULL, offer_fail_streak = ?,
                updated_at = SYSDATETIME()
            WHEN NOT MATCHED THEN INSERT
                (account, vendor_item_id, vendor_name, offer_id, orphan_listing_id, since_utc, is_collectibles,
                 status, attempts, next_at, last_error, offer_fail_streak)
                VALUES (S.account, S.vendor_item_id, ?, ?, ?, ?, ?, ?, 0, DATEADD(MINUTE, ?, SYSDATETIME()), ?, ?);
        """, (acct, sku,
              rec.get("vendor_name"), err.offer_id, err.orphan_id, err.since_utc, is_collectibles,
              status, ORPHAN_RETRY_BACKOFF_MIN[0], str(err)[:1000], streak,
              rec.get("vendor_name"), err.offer_id, err.orphan_id, err.since_utc, is_collectibles,
              status, ORPHAN_RETRY_BACKOFF_MIN[0], str(err)[:1000], streak))
    conn.commit()
    _orphan_log(f"[ORPHAN_RECOVERY][PENDING] account={acct} sku={sku} status={status} 25001連続={streak} reason={err}")
    if status == "stopped":
        _notify_orphan_pending("UNPUBLISHED出品の再公開を中止",
                               {"account": acct, "vendor_item_id": sku, "offer_id": err.offer_id,
                                "orphan_listing_id": err.orphan_id, "attempts": 0}, str(err))


def _claim_orphan_retry(conn, acct: str) -> Optional[dict]:
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE TOP (1) trx.unpublished_recovery WITH (UPDLOCK, READPAST)
               SET status = 'running', updated_at = SYSDATETIME()
            OUTPUT inserted.account, inserted.vendor_item_id, inserted.vendor_name, inserted.offer_id,
                   inserted.orphan_listing_id, inserted.since_utc, inserted.is_collectibles, inserted.attempts,
                   inserted.offer_payload, inserted.offer_recreated_utc, inserted.offer_fail_streak
             WHERE account = ?
               AND ((status = 'pending' AND next_at <= SYSDATETIME())
                    OR (status = 'running' AND updated_at < DATEADD(MINUTE, ?, SYSDATETIME())))
        """, (acct, -ORPHAN_RETRY_STALE_MIN))
        row = cur.fetchone()
        cols = [c[0] for c in cur.description] if row else []
    conn.commit()
    return dict(zip(cols, row)) if row else None


def _finish_orphan_retry(conn, row: dict, status: str, *, error=None, new_listing_id=None, next_min=None,
                         new_offer_id=None, fail_streak=0) -> None:
    """
    new_offer_id: offer を作り直した場合の新しい offer。offer_id を置き換え、作り直した時刻を記録する。
    fail_streak: 今の offer で再公開が 25001 で続けて失敗した回数。
    """
    if new_offer_id is not None and str(new_offer_id) == str(row["offer_id"]):
        new_offer_id = None
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE trx.unpublished_recovery
               SET status = ?, attempts = attempts + 1, last_error = ?, new_listing_id = ?,
                   next_at = CASE WHEN ? IS NULL THEN next_at ELSE DATEADD(MINUTE, ?, SYSDATETIME()) END,
                   offer_id = CASE WHEN ? IS NULL THEN offer_id ELSE ? END,
                   offer_recreated_utc = CASE WHEN ? IS NULL THEN offer_recreated_utc ELSE SYSUTCDATETIME() END,
                   offer_payload = CASE WHEN ? IS NULL THEN offer_payload ELSE NULL END,
                   offer_fail_streak = ?,
                   updated_at = SYSDATETIME()
             WHERE account = ? AND vendor_item_id = ?
        """, (status, (error or "")[:1000] or None, new_listing_id, next_min, next_min,
              new_offer_id, new_offer_id, new_offer_id, new_offer_id, fail_streak,
              row["account"], row["vendor_item_id"]))
    conn.commit()


def _next_fail_streak(row: dict, res: dict) -> int:
    """今回の結果を反映した、今の offer での 25001 連続失敗の回数（offer を作り直したら新しい offer で数え直す）。"""
    offer_changed = res.get("offer_id") is not None and str(res["offer_id"]) != str(row["offer_id"])
    base = 0 if offer_changed else (row.get("offer_fail_streak") or 0)
    code = res.get("code")
    if code == 25001:
        return base + 1
    if code is None:      # 再公開まで進まなかった・通信エラー（25001 の連続は途切れない）
        return base
    return 0


def _orphan_recreate_payload(conn, row: dict) -> Optional[dict]:
    """
    同じ offer で 25001 が ORPHAN_RECREATE_AFTER_25001 回続いた、または ORPHAN_RECREATE_AFTER_DAYS 日以上
    再公開できていなければ、作り直しに使う offer の内容を返す。
    初めて作り直す時は getOffer の内容を DB に保存してから返す（削除の後に作成が失敗しても次回に作り直せるように）。
    保存済みの内容がある（作り直しの途中で止まった）時は、条件に関係なく作り直しを続ける（元の offer は削除済みの場合がある）。
    作り直しの時期でない・offer の内容を取れない場合は None（従来どおり同じ offer を再公開する）。
    """
    if row.get("offer_payload"):
        return json.loads(row["offer_payload"])
    since = row.get("offer_recreated_utc") or row["since_utc"]
    by_days = since is not None and datetime.utcnow() - since >= timedelta(days=ORPHAN_RECREATE_AFTER_DAYS)
    by_25001 = (row.get("offer_fail_streak") or 0) >= ORPHAN_RECREATE_AFTER_25001
    if not (by_days or by_25001):
        return None
    _orphan_log(f"[ORPHAN_RECOVERY][RECREATE_DUE] account={row['account']} sku={row['vendor_item_id']} "
                f"offer_id={row['offer_id']} 25001連続={row.get('offer_fail_streak') or 0} "
                f"理由={'25001が続いた' if by_25001 else f'{ORPHAN_RECREATE_AFTER_DAYS}日以上 再公開できない'}")
    payload = get_orphan_offer_payload(row["account"], row["offer_id"])
    if payload is None:
        _orphan_log(f"[ORPHAN_RECOVERY][RECREATE] account={row['account']} sku={row['vendor_item_id']} "
                    f"offer_id={row['offer_id']} offer の内容を取得できないため、同じ offer で再公開する")
        return None
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE trx.unpublished_recovery SET offer_payload = ?, updated_at = SYSDATETIME()
             WHERE account = ? AND vendor_item_id = ?
        """, (json.dumps(payload, ensure_ascii=False), row["account"], row["vendor_item_id"]))
    conn.commit()
    return payload


def retry_pending_orphan_republishes(conn, acct: str) -> None:
    """
    このアカウントの保留（UNPUBLISHED再公開待ち）のうち、再処理の時刻が来たものを再公開する。
    出品処理の中で ORPHAN_RETRY_CHECK_INTERVAL_SEC ごとに呼ぶ。失敗しても通常の出品処理は止めない。
    """
    now = time.time()
    if now - _orphan_retry_checked_at.get(acct, 0) < ORPHAN_RETRY_CHECK_INTERVAL_SEC:
        return
    _orphan_retry_checked_at[acct] = now
    try:
        while True:
            row = _claim_orphan_retry(conn, acct)
            if not row:
                return
            _retry_one_orphan(conn, row)
    except Exception as e:
        print(f"[ORPHAN_RECOVERY] 保留の再処理でエラー（通常の出品は続ける）: account={acct} err={e!r}", flush=True)
        try:
            conn.rollback()
        except Exception:
            pass


def _retry_one_orphan(conn, row: dict) -> None:
    acct, sku = row["account"], row["vendor_item_id"]
    with conn.cursor() as cur:
        cur.execute("""SELECT p.default_brand_en, v.title_jp, p.category_group, v.description, v.title_en, v.image_url1 FROM trx.vendor_item v
            LEFT JOIN mst.presets_lookup p ON p.preset=v.preset AND p.vendor_name=v.vendor_name
            WHERE v.vendor_name=? AND v.vendor_item_id=?""", row["vendor_name"], sku)
        item = cur.fetchone()
    if not item or blocked_listing_brand(conn, item[0], {"title_jp": item[1], "is_collectibles": row.get("is_collectibles")}):
        _finish_orphan_retry(conn, row, "stopped", error="出品停止ブランドまたは商品未確認")
        return
    if (authenticity_hold(acct, item[2], item[0], item[1], item[3], item[4])
            or listing_block.check(conn, row["vendor_name"], sku, item[1] or "", item[3] or "",
                                   [item[5]] if item[5] else [])):
        _finish_orphan_retry(conn, row, "stopped", error="真贋確認または再出品防止の対象")
        return
    res = retry_orphan_republish(acct, sku, row["offer_id"], row["orphan_listing_id"], row["since_utc"],
                                 recreate_payload=_orphan_recreate_payload(conn, row))
    new_offer_id = res.get("offer_id")
    attempts = row["attempts"] + 1
    streak = _next_fail_streak(row, res)
    if res["result"] == "listed":
        listing_id = res["listing_id"]
        record_ebay_listing(listing_id, acct, sku, row["vendor_name"], res.get("price"), row["is_collectibles"])
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trx.vendor_item SET 出品不可flg = 0, [出品状況] = N'出品', [出品状況詳細] = NULL
                 WHERE vendor_item_id = ? AND [出品状況] = ?
            """, (sku, ORPHAN_PENDING_HEAD))
        conn.commit()
        _finish_orphan_retry(conn, row, "done", error=res.get("warn"), new_listing_id=listing_id,
                             new_offer_id=new_offer_id)
        _orphan_log(f"[ORPHAN_RECOVERY][RETRY_DONE] account={acct} sku={sku} listing_id={listing_id} "
                    f"attempts={attempts} offer_id={new_offer_id or row['offer_id']}")
        if res.get("warn"):
            _notify_orphan_pending("UNPUBLISHED出品の再公開（要確認）", dict(row, attempts=attempts), res["warn"])
        return
    in_period = row["since_utc"] is None or datetime.utcnow() - row["since_utc"] < timedelta(days=ORPHAN_RETRY_MAX_DAYS)
    if res["result"] == "retry" and in_period:
        wait = (ORPHAN_RETRY_BACKOFF_MIN[attempts - 1] if attempts <= len(ORPHAN_RETRY_BACKOFF_MIN)
                else ORPHAN_RETRY_DAILY_MIN)
        if streak >= ORPHAN_RECREATE_AFTER_25001:
            wait = ORPHAN_RETRY_BACKOFF_MIN[0]   # 次回は offer を作り直すので、長く待たない
        _finish_orphan_retry(conn, row, "pending", error=res["error"], next_min=wait, new_offer_id=new_offer_id,
                             fail_streak=streak)
        _orphan_log(f"[ORPHAN_RECOVERY][RETRY_LATER] account={acct} sku={sku} attempts={attempts} "
                    f"next={wait}分後 offer_id={new_offer_id or row['offer_id']} 25001連続={streak}"
                    f"{' → 次回 offer を作り直す' if streak >= ORPHAN_RECREATE_AFTER_25001 else ''} error={res['error']}")
        return
    status = "gave_up" if res["result"] == "retry" else "stopped"
    _finish_orphan_retry(conn, row, status, error=res["error"], new_offer_id=new_offer_id, fail_streak=streak)
    _orphan_log(f"[ORPHAN_RECOVERY][{status.upper()}] account={acct} sku={sku} attempts={attempts} error={res['error']}")
    # gave_up（一時的な失敗が続いた）は個別に通知せず、inventory_monitor の集約通知に出す
    if status == "stopped":
        _notify_orphan_pending("UNPUBLISHED出品の再公開を中止", dict(row, attempts=attempts), res["error"])


def post_to_ebay(
    *,
    conn,
    p,
    acct: str,
    heavy: dict,
    acct_targets,
    acct_success,
    acct_policies_map,
    total_listings,
    MAX_LISTINGS,
    stop_all,
    writes_since_commit,
    BATCH_COMMIT,
    # ★ state machine inputs/outputs
    image_mode: str,                # "NORMAL" or "CDN"
    image_error_count: int,
    cdn_mode_until,                 # datetime|None
    r2,
    r2_bucket: str,
    r2_public_base: str,
    cdn_cache: dict,
    now_dt: datetime,
    preset,
    is_collectibles=None,
):
    """
    - PicURLはここで組み立てる（NORMAL/CDNの分岐は main state に従う）
    - 画像500px未満系エラーが3回出たらCDNに切替
    - そのSKUはCDNで1回だけretry
    - CDNは20分で解除（解除判定はmain側でやる）
    """
    vendor_name = heavy["vendor_name"]
    sku = heavy["sku"]
    rec = heavy["rec"]
    start_price_usd = heavy["start_price_usd"]
    category_id_ebay = heavy["category_id_ebay"]
    default_brand_en = heavy["default_brand_en"]
    department = heavy["department"]
    type_ebay = heavy["type_ebay"]
    category_group = heavy["category_group"]

    fail_other_delta = 0

    # acct_targets とは役割を分離する専用フラグ。
    # 「eBayのListingLimitErrorが実際に発生したか」だけを表す。
    # acct_targets は残り投稿件数のカウントダウン専用とし、LIMIT判定には使わない。
    listing_limit_hit = False

    _camera_models = heavy.get("camera_models")
    _lens_specifics = heavy.get("lens_specifics")
    _smartwatch = heavy.get("smartwatch_specifics")
    _fcc_id = fcc.normalize_fcc_id(heavy.get("fcc_id"))

    def _attempt_post(use_mode: str, model_name: str = None) -> str:
        if str(category_id_ebay) == watch_check.SMARTWATCH_EBAY_CATEGORY_ID and not (
                _smartwatch and fcc.normalize_fcc_id(_smartwatch.get("fcc_id"))):
            # FCC ID 無しで 178893 に出品しない（eBay を呼ばずに「出品失敗(未分類)」として記録される）
            raise ValueError(f"178893 に FCC ID が無い（出品しない）: acct={acct} SKU={sku}")
        if heavy.get("fcc_required") and not _fcc_id:
            # 無線対応の腕時計で FCC ID が無い・書式の誤り（2026-12-17）。eBay を呼ばない
            raise ValueError(f"無線対応の腕時計に FCC ID が無い（出品しない）: acct={acct} SKU={sku}")
        policies = acct_policies_map[acct]
        if vendor_name == YS_VENDOR_NAME:
            # 共通の辞書を書き換えると、次の他仕入先にもLT10が適用されてしまう。
            lt = rec.get("ys_lt")
            policy = ys.policy_id(policies, lt)
            policies = dict(policies, fulfillment_policy_id=policy)
            print(f"[YS LT] account={acct} sku={sku} days={rec['ys_lead_days']} LT={lt} policy={policy}")
        pic_urls = build_pic_urls(
            rec=rec,
            sku=sku,
            image_mode=use_mode,
            r2=r2,
            r2_bucket=r2_bucket,
            r2_public_base=r2_public_base,
            cdn_cache=cdn_cache,
        )

        payload = {
            "CustomLabel": sku,
            "*Title": rec["title_en"],
            "*StartPrice": start_price_usd,
            "*Quantity": 1,
            "PicURL": "|".join(pic_urls),
            "*Description": rec.get("description_en") or "",
            "category_id": category_id_ebay,
            "C:Brand": default_brand_en,
            "department": department,
            "C:Color": "Multicolor",
            "C:Type": type_ebay,
            "C:Country of Origin": "France",
        }
        
        # [修正ポイント] payload["itemSpecifics"] を作らず、直接 payload に C: 形式で入れる
        if category_group == "ペン":
            payload["C:Ink Color"] = ["Black"]
            payload["C:Material"] = "Steel"

        if str(category_id_ebay) in ("169291", "52357"):
            if not heavy.get("bag_fields"):
                raise ValueError("小型バッグの属性未確認")
            payload.update(heavy["bag_fields"])
            payload.pop("C:Country of Origin", None)
        if category_group in ("アクセサリー", "アクセサリーメンズ"):
            payload["C:Style"] = type_ebay

        if category_group in ("デジカメ", "ビデオカメラ","レンズ") and model_name:
            payload["C:Model"] = model_name

        # 無線対応の腕時計（2026-12-17）: mst.fcc_id で決まった FCC ID を Item Specifics「FCC ID」に入れる
        # （eBay の FCC ID の専用項目。説明文への記載では代えない）
        if _fcc_id:
            payload["C:FCC ID"] = _fcc_id

        # スマートウォッチ（178893）: FCC ID・型番と 178893 の必須項目。
        # Type・Department・Color（腕時計の値）は入れない
        if _smartwatch and str(category_id_ebay) == watch_check.SMARTWATCH_EBAY_CATEGORY_ID:
            payload["C:Type"] = ""
            payload["department"] = ""
            payload["C:Color"] = ""
            payload["C:Model"] = _smartwatch["model"]
            payload["C:FCC ID"] = fcc.normalize_fcc_id(_smartwatch["fcc_id"])
            payload["C:Case Size"] = _smartwatch["case_size"]
            payload["C:Band Material"] = _smartwatch["band_material"]
            payload["C:Compatible Operating System"] = list(_smartwatch["compatible_os"])

        if category_id_ebay == "3323" and _lens_specifics:
            payload["C:Maximum Aperture"] = _lens_specifics["Maximum Aperture"]
            payload["C:Focal Length"] = _lens_specifics["Focal Length"]
            payload["C:Mount"] = _lens_specifics["Mount"]
            payload["C:Focus Type"] = _lens_specifics["Focus Type"]

        if category_group in card_games.NEW:
            payload.pop("C:Country of Origin", None)
        if category_id_ebay == source_checks.PAIR_CATEGORY:
            _pair_payload(payload, category_group, rec.get("card_game"))
        elif category_group in card_listing_check.CARD_CATEGORY_GROUPS:
            condition_id, condition_descriptors = build_card_condition_fields(rec.get("item_attributes"))
            payload["*ConditionID"] = condition_id
            payload["conditionDescriptors"] = condition_descriptors
            if any(d["name"] == "27501" and d["values"] == ["2750123"] for d in condition_descriptors):
                # Other だけでは鑑定機関が伝わらないため、タイトルにも等級を明示。
                payload["*Title"] = ars_listing_title(payload["*Title"], rec["item_attributes"])

            if category_group in card_games.NEW:
                payload["C:Game"] = rec["card_game"]
            else:
                payload["C:Game"] = "Yu-Gi-Oh!" if category_group == "遊戯王カード" else "Pokémon TCG"

            print(f"[INFO] C:Game={payload['C:Game']!r} (category_group={category_group!r})")

        return post_one_item(payload, acct, policies)

    # 1回目（現モード）
    _model_jp = (_camera_models or {}).get("model_jp") or None
    _model_us = (_camera_models or {}).get("model_us") or None

    try:
        item_id_ebay = _attempt_post(image_mode, model_name=_model_jp)

        if item_id_ebay:
            print(f"✅ 出品成功: acct={acct} SKU={sku} listing_id={item_id_ebay}")
            # trx.listings 登録・残数減算・close_reason(DONE) は record_ebay_listing 内で1トランザクション
            record_ebay_listing(item_id_ebay, acct, sku, vendor_name, start_price_usd, is_collectibles, rec.get("ys_lt"))

            conn.commit()

            rec["processing_by"] = None
            rec["processing_at"] = None

            rec["listing_head"] = "出品"
            rec["listing_detail"] = ""
            upsert_vendor_item(conn, rec)
            writes_since_commit += 1
            writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)

            acct_success[acct] += 1
            if acct_targets[acct] is not None:
                acct_targets[acct] -= 1

            total_listings += 1
            if total_listings >= MAX_LISTINGS:
                # [publish_ebay 全体の終了①] 全アカウント合計の出品数が上限(MAX_LISTINGS)に到達。
                # stop_all=True は内側・外側どちらの while ループも同時に止める
                # ＝このアカウントだけでなくプロセス全体を終了させる合図。
                # 現状 MAX_LISTINGS = 10**9 のため、実運用では事実上到達しない。
                stop_all = True

            return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                    fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

        # listing_id未返却
        rec["listing_head"] = "出品失敗"
        rec["listing_detail"] = "listing_id未返却"
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        fail_other_delta += 1

        return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

    except ListingLimitError as e:
        print(f"🚫 出品停止(ListingLimit): acct={acct} SKU={sku} reason={e}")

        rec["listing_head"] = "出品停止(ListingLimit)"
        rec["listing_detail"] = str(e)

        # ★ ロック解除（ここが追加）
        rec["processing_by"] = None
        rec["processing_at"] = None

        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, 1)

        fail_other_delta += 1

        # eBay APIが実際にListingLimitErrorを返した唯一の箇所。
        # ここでだけ listing_limit_hit=True にする（acct_targetsはもう触らない）。
        # acct_targets は「残り投稿件数」の表示専用として、実際の値のまま残す。
        listing_limit_hit = True

        return (
            acct_targets,
            acct_success,
            total_listings,
            stop_all,
            writes_since_commit,
            fail_other_delta,
            image_mode,
            image_error_count,
            cdn_mode_until,
            listing_limit_hit,
        )

    except AccountListingBlockedError as e:
        # アカウント単位の新規出品制限（25019。制限名・日数を問わない）。商品の問題ではないため、
        # ListingLimit と同じくロックを外して商品を候補に戻し、呼び出し元（main）へ伝えて当日の処理を終える。
        print(f"⛔ 出品制限(アカウント): acct={acct} SKU={sku} errorId={e.code} block={e.block_name} detail={e.detail}")

        rec["listing_head"] = "出品停止(出品制限)"
        rec["listing_detail"] = str(e)
        policy_event.record(
            policy_event.CATEGORY_PUBLISH, acct, sku, str(e.code), format_ebay_error_detail(e),
            result=policy_event.RESULT_ACCOUNT_BLOCKED, vendor_name=vendor_name,
            judgement=policy_event.JUDGE_ACCOUNT, rule_name=e.block_name,
            preset=preset, title_en=rec.get("title_en"),
        )
        rec["processing_by"] = None
        rec["processing_at"] = None

        upsert_vendor_item(conn, rec)
        conn.commit()
        raise

    except ListingStateUnknownError as e:
        mark_listing_state_unknown(conn, rec, acct, sku, e, is_collectibles)
        fail_other_delta += 1
        return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

    except ApiHandledError as e:
        err_msg = str(e) or ""
        print(f"❌ 出品失敗(API): acct={acct} SKU={sku} reason={err_msg}")

        # ── 25604: Product not found → model_us でリトライ ────────
        if e.code == 25604 and _model_us and _model_us != _model_jp:
            print("######################################################################")
            print("# 🚨 CAMERA RETRY 25604 🚨")
            print(f"# SKU       : {sku}")
            print(f"# JP MODEL  : {_model_jp}")
            print(f"# US MODEL  : {_model_us}")
            print("######################################################################")
            try:
                item_id_ebay = _attempt_post(image_mode, model_name=_model_us)
                if item_id_ebay:
                    print(f"✅ 出品成功(model_us retry): acct={acct} SKU={sku} listing_id={item_id_ebay}")
                    record_ebay_listing(item_id_ebay, acct, sku, vendor_name, start_price_usd, is_collectibles, rec.get("ys_lt"))
                    conn.commit()
                    rec["processing_by"] = None
                    rec["processing_at"] = None
                    rec["listing_head"] = "出品"
                    rec["listing_detail"] = ""
                    upsert_vendor_item(conn, rec)
                    writes_since_commit += 1
                    writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                    acct_success[acct] += 1
                    if acct_targets[acct] is not None:
                        acct_targets[acct] -= 1
                    total_listings += 1
                    if total_listings >= MAX_LISTINGS:
                        stop_all = True
                    return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                            fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)
                rec["listing_head"] = "出品失敗"
                rec["listing_detail"] = "model_us retry: listing_id未返却"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                fail_other_delta += 1
                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)
            except ListingStateUnknownError as e2:
                mark_listing_state_unknown(conn, rec, acct, sku, e2, is_collectibles)
                fail_other_delta += 1
                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)
            except ApiHandledError as e2:
                print(f"[25604 retry] 失敗: errorId={e2.code} {e2.message}")
                rec["listing_head"] = "出品失敗"
                rec["listing_detail"] = f"25604→model_us retry failed: {e2.message}"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                fail_other_delta += 1
                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)
            except Exception as e2:
                print(f"[25604 retry] 例外: {e2}")
                rec["listing_head"] = "出品失敗"
                rec["listing_detail"] = f"25604→model_us retry exception: {e2}"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                fail_other_delta += 1
                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

        # ★ 画像エラーを数える（NORMAL時のみ）
        switched_now = False
        if image_mode == "NORMAL" and is_image_too_small_error(err_msg):
            image_error_count += 1
            print(f"[IMG_ERR] count={image_error_count}/3 sku={sku}")

            if image_error_count >= 3:
                image_mode = "CDN"
                cdn_mode_until = now_dt + timedelta(minutes=20)
                switched_now = True
                print(f"[IMG_ERR] SWITCH -> CDN until {cdn_mode_until}")

        # ★ 3回到達したSKUは、その場でCDN retry（1回だけ）
        if switched_now:
            try:
                print(f"[IMG_ERR] retry with CDN: sku={sku}")
                item_id_ebay = _attempt_post("CDN", model_name=_model_jp)
                if item_id_ebay:
                    print(f"✅ 出品成功(CDN retry): acct={acct} SKU={sku} listing_id={item_id_ebay}")
                    # 以前はこの経路だけ残数を減算していなかった
                    record_ebay_listing(item_id_ebay, acct, sku, vendor_name, start_price_usd, is_collectibles, rec.get("ys_lt"))

                    rec["processing_by"] = None
                    rec["processing_at"] = None

                    rec["listing_head"] = "出品"
                    rec["listing_detail"] = ""
                    upsert_vendor_item(conn, rec)
                    writes_since_commit += 1
                    writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)

                    acct_success[acct] += 1
                    if acct_targets[acct] is not None:
                        acct_targets[acct] -= 1

                    total_listings += 1
                    if total_listings >= MAX_LISTINGS:
                        stop_all = True

                    return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                            fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

                # retryでもlisting_id未返却
                rec["listing_head"] = "出品失敗"
                rec["listing_detail"] = "CDN retry: listing_id未返却"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                fail_other_delta += 1

                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

            except ListingStateUnknownError as e2:
                mark_listing_state_unknown(conn, rec, acct, sku, e2, is_collectibles)
                fail_other_delta += 1
                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)
            except Exception as e2:
                print(f"[IMG_ERR] CDN retry failed: {e2}")
                rec["listing_head"] = "出品失敗"
                rec["listing_detail"] = f"CDN retry failed: {e2}"
                upsert_vendor_item(conn, rec)
                writes_since_commit += 1
                writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
                fail_other_delta += 1

                return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                        fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

        # ★ 通常のAPI失敗確定
        # 出品状況詳細にはエラーコード・メッセージと eBay の説明文を残す（ポリシーNGも理由が後から分かるように）
        policy = classify_ebay_error(e)
        rec["listing_head"] = policy or "出品失敗"
        rec["listing_detail"] = format_ebay_error_detail(e)
        if e.details:
            print(f"   └ 詳細: {' / '.join(e.details)}")
        record_policy_event(acct, vendor_name, sku, e, policy, preset=preset, title_en=rec.get("title_en"))

        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        fail_other_delta += 1

        return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)

    except Exception as e:
        print(f"❌ 出品失敗(未分類): acct={acct} SKU={sku} reason={e}")
        rec["listing_head"] = "出品失敗(未分類)"
        rec["listing_detail"] = str(e)
        upsert_vendor_item(conn, rec)
        writes_since_commit += 1
        writes_since_commit = _maybe_commit(conn, writes_since_commit, BATCH_COMMIT)
        fail_other_delta += 1

        return (acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                fail_other_delta, image_mode, image_error_count, cdn_mode_until, listing_limit_hit)


def get_processing_by():
    return os.environ.get("WORKER_NAME", socket.gethostname())

def upload_image_to_r2(r2, bucket, public_base, image_url, key):
    import requests
    from botocore.exceptions import ClientError

    # 1. パスの正規化（スラッシュの重複を防止）
    # keyの先頭に / があるとバケット直下に空の名前のフォルダができる原因になるため除去
    clean_key = key.lstrip('/')
    # public_baseの末尾の / を除去
    base_url = public_base.rstrip('/')

    print(f"[R2 UPLOAD START] Target: {image_url} -> Key: {clean_key}")

    try:
        # 2. 画像のダウンロード
        res = requests.get(image_url, timeout=30)
        res.raise_for_status()

        # 3. R2へのアップロード
        # ACLはR2では基本的に不要（バケットポリシーで公開設定にするのが一般的）
        r2.put_object(
            Bucket=bucket,
            Key=clean_key,
            Body=res.content,
            ContentType="image/jpeg",
        )
        
        # 4. 返却URLの組み立て（必ず スラッシュ1つで結合）
        final_url = f"{base_url}/{clean_key}"
        print(f"[R2 SUCCESS] Public URL: {final_url}")
        return final_url

    except requests.exceptions.RequestException as e:
        print(f"[R2 ERROR] Failed to download image: {e}")
        return image_url  # 失敗時はオリジナルのURLを返してフォールバック
    except ClientError as e:
        print(f"[R2 ERROR] Boto3 Upload Failed: {e}")
        return image_url
    except Exception as e:
        print(f"[R2 ERROR] Unknown error: {e}")
        return image_url

@dataclass
class Account:
    account: str
    preset_group: str
    post_target: Optional[int]                 # 非Collectibles の当日の目標
    post_target_collectibles: Optional[int] = None  # Collectibles の当日の目標


# mst.execute_pcs の割り当て・解放を全workerで1件ずつ順番に行わせるため、各トランザクションの
# 最初に execute_pcs 全体（9行）の排他ロックを取り、commitまで保持する。
# これが無いと、他workerが確定前の割り当てを読めず、MAX_PARALLEL_PC を超えて同じアカウントを
# 割り当てることがある（RCSI では常に確定済みの値を読むため起こりやすくなる。READCOMMITTEDLOCK
# だけでは防げないことを一時DBの同時実行テストで確認済み）。解放側も同じ順（execute_pcs →
# ebay_accounts）でロックを取らないと、RCSI OFF では割り当てとの間でデッドロックが多発する。
SQL_LOCK_EXECUTE_PCS = """
SET NOCOUNT ON;
DECLARE @lock_execute_pcs INT;
SELECT @lock_execute_pcs = COUNT(*) FROM mst.execute_pcs WITH (TABLOCKX, HOLDLOCK);
"""


def fetch_next_account_and_lock(conn, current_pc, prefer=None, avoid=()):
    """
    並行数が少ないアカウントから優先的に、かつアカウント順に1つ確保する。
    対象は、Collectibles／非Collectibles のどちらかの区分が、終了理由なし（NULL）かつ当日の出品数が目標未満のアカウント。
    2026-12-16 prefer: {アカウント: 順位}（小さいほど先。指定の無いアカウントは 1）。YS を処理できる端末が、
    YS の候補のあるアカウントを 0 にして先に取る。順位が同じなら従来どおり（稼働中の台数 → アカウント名）。
    avoid: この端末が取り直さないアカウント（区分に YS しか残っておらず、当日 YS を出品できないため解放した担当）。
    どちらも省略時は従来と同じ。8台の上限・未達の条件・ロックの順番は変えない。
    """
    prefer_json = json.dumps([[a, int(t)] for a, t in (prefer or {}).items()], ensure_ascii=False)
    avoid_json = json.dumps(list(avoid or ()), ensure_ascii=False)
    sql = SQL_LOCK_EXECUTE_PCS + f"""
    UPDATE TOP (1) mst.execute_pcs
    SET account = Target.account
    OUTPUT inserted.account, Target.preset_group, Target.post_target, Target.post_target_collectibles
    FROM mst.execute_pcs AS P
    OUTER APPLY (
        SELECT TOP 1
            A.account, A.preset_group, A.post_target, A.post_target_collectibles
        FROM mst.ebay_accounts A
        LEFT JOIN (
            -- この PC 自身の行は数えない（このUPDATEで上書きする行。異常終了〔os._exit〕で前回のアカウントが
            -- 残っていると、自分を1台として数えて MAX_PARALLEL_PC に達し「割当なし」で終了していた。2026-11-21 39.209）
            SELECT account, COUNT(*) as active_workers
            FROM mst.execute_pcs
            WHERE account IS NOT NULL
              AND execute_pc <> ?
            GROUP BY account
        ) W ON A.account = W.account
        LEFT JOIN OPENJSON(?) WITH (account NVARCHAR(100) '$[0]', tier INT '$[1]') PF
            ON PF.account COLLATE DATABASE_DEFAULT = A.account
        WHERE A.is_excluded = 0
          AND (
                (A.close_reason IS NULL
                 AND {listing_class.today_count_sql('A.account', listing_class.NON_COLLECTIBLES)} < ISNULL(A.post_target, 0))
             OR (A.close_reason_collectibles IS NULL
                 AND {listing_class.today_count_sql('A.account', listing_class.COLLECTIBLES)} < ISNULL(A.post_target_collectibles, 0))
          )
          AND ISNULL(W.active_workers, 0) < ?  -- MAX_PARALLEL_PC
          AND NOT EXISTS (SELECT 1 FROM OPENJSON(?) WITH (account NVARCHAR(100) '$') AV
                           WHERE AV.account COLLATE DATABASE_DEFAULT = A.account)
        ORDER BY
            ISNULL(PF.tier, 1) ASC,          -- 0. 端末ごとの順位（YS を処理できる端末は YS の候補のあるアカウント。2026-12-16）
            ISNULL(W.active_workers, 0) ASC, -- 1. 稼働中のWorkerが少ないアカウントを優先(分散)
            A.account ASC                    -- 2. アカウント名順(順繰り)
    ) AS Target
    WHERE P.execute_pc = ? AND P.is_active = 1;
    """
    with conn.cursor() as cur:
        cur.execute(sql, (current_pc, prefer_json, MAX_PARALLEL_PC, avoid_json, current_pc))
        row = cur.fetchone()
        conn.commit()
        # OUTER APPLY化により、候補が無い場合も1行返るが account 等は NULL になる
        # （このUPDATE自体でexecute_pcs.accountがNULLへ確実にクリアされる）。
        if row and row[0]:
            return Account(account=row[0].strip(), preset_group=row[1].strip(), post_target=row[2],
                           post_target_collectibles=row[3])
    return None

def release_pc_and_close_account(conn, current_pc, account_name=None, close_reason=None, close_detail=None):
    """
    PCの占有を解除する。close_reasonがある場合は、アカウントの未終了の区分（Collectibles／非Collectibles）を当日終了とする。
    LIMIT（eBayの出品上限）・BLOCKED（新規出品制限）はアカウント全体の制限なので両区分に書く。
      LIMIT  : 終了理由が NULL か LIMIT の区分だけ。区分の当日の出品数が目標に達していれば LIMIT ではなく DONE。
      BLOCKED: 両区分（DONE・EMPTY の区分も BLOCKED にする）。close_detail（エラー内容）も記録する。
               close_detail=None なら記録済みの内容を残す（他workerが検知済みで止まっただけの場合）。
      その他 : 終了理由が NULL の区分だけ。
    区分ごとの DONE・EMPTY は出品ループの中で listing_class.set_class_close が書く。
    """
    with conn.cursor() as cur:
        # 割り当て（fetch_next_account_and_lock）と同じ順でロックを取る（SQL_LOCK_EXECUTE_PCS参照）
        cur.execute(SQL_LOCK_EXECUTE_PCS)

        # 1. アカウントの区分の終了理由 (Limit検知・新規出品制限)
        if account_name and close_reason:
            if close_reason == "LIMIT":
                # LIMITを書き込む瞬間に、区分の当日COUNTを再確認してから決める。
                # target到達済みならLIMITではなくDONEを確定する
                # （Python側でclose_reason="LIMIT"と判断した時点と、
                # 実際にDBへ書き込む時点との間に他workerの投稿が確定する
                # 可能性があるため、書き込み文自身で最新のCOUNTを見て判定する）。
                for cls in listing_class.CLASSES:
                    col = listing_class.CLOSE_COL[cls]
                    cur.execute(f"""
                        UPDATE mst.ebay_accounts
                        SET {col} = CASE
                                WHEN {listing_class.today_count_sql('?', cls)} >= ISNULL({listing_class.TARGET_COL[cls]}, 0)
                                THEN 'DONE'
                                ELSE 'LIMIT'
                            END
                        WHERE account = ?
                          AND ({col} IS NULL OR {col} = 'LIMIT')
                    """, (account_name, account_name))
            elif close_reason == "BLOCKED":
                cur.execute("""
                    UPDATE mst.ebay_accounts
                    SET close_reason = 'BLOCKED',
                        close_reason_collectibles = 'BLOCKED',
                        close_detail = COALESCE(?, close_detail)
                    WHERE account = ?
                """, (close_detail, account_name))
            else:
                for cls in listing_class.CLASSES:
                    col = listing_class.CLOSE_COL[cls]
                    cur.execute(f"UPDATE mst.ebay_accounts SET {col} = ? WHERE account = ? AND {col} IS NULL",
                                (close_reason, account_name))

        # 2. PCの占有解除 (account を NULL に戻す)
        cur.execute("""
            UPDATE mst.execute_pcs
            SET account = NULL
            WHERE execute_pc = ?
        """, (current_pc,))

        conn.commit()


SQL_SELECT_HAS_LIMIT_ACCOUNT = """
SELECT TOP 1 account
FROM mst.ebay_accounts
WHERE close_reason = 'LIMIT' OR close_reason_collectibles = 'LIMIT'
"""


def has_limit_accounts(conn):
    """
    close_reason／close_reason_collectibles のどちらかが 'LIMIT' のアカウントが1件でも残っているか確認する。

    LIMITは「終了」ではなく「一時停止」。publish_manager.py が出品枠を確保して
    close_reason をクリアすれば再び取得できるようになるため、
    今すぐ処理できるアカウントが無くても、LIMIT中のアカウントが残っている間は
    publish_ebay を終了せず待機する（呼び出し側で判定に使う）。
    """

    with conn.cursor() as cur:
        cur.execute(SQL_SELECT_HAS_LIMIT_ACCOUNT)
        row = cur.fetchone()

    return row is not None


@dataclass
class PublishState:
    debug_unavailable_dump: dict
    writes_since_commit: int
    acct_targets: dict
    acct_success: dict
    acct_policies_map: dict
    total_listings: int
    stop_all: bool
    image_mode: str
    image_error_count: int
    cdn_mode_until: object
    cdn_cache: dict

# take_one_vendor_item() で1回に読み込む候補の上限件数。
# 同一preset_groupを並行処理するworkerはこの候補を同じ順に見て、他workerが確保中の行を
# READPASTで飛ばして次の行を取る。worker数（MAX_PARALLEL_PC）より十分大きければよい。
TAKE_ONE_CANDIDATE_LIMIT = 50

# SQL Serverのデッドロック（1205）のSQLSTATE
DEADLOCK_SQLSTATE = "40001"

# 旧実装は「UPDATE TOP(1) v ... FROM vendor_item v WITH (UPDLOCK, READPAST) JOIN fn_take_one_candidates()」
# だったが、実行プラン上 TOP(1) の直下に UPDATE...FROM 結合用の Hash Match(Aggregate, ANY) が入り、
# 候補グループの全行を UPDLOCK で読み切ってから1件を選んでいた（UPDLOCK はcommitまで保持）。
# そのため同じグループを同時に取りに来た別workerは READPAST で全行を飛ばして0行となり、
# 候補が残っているのに EMPTY を書いていた（2026-09-30 03:17/03:51/03:57 に実測）。
# 同じ理由でworker間のデッドロック(40001)も多発し、プロセスが落ちていた。
#
# 現実装は2段階に分ける:
#   ① 候補の確定: 候補集合を @all へ読むだけ（ロックヒント無しの READ COMMITTED）。
#      DBはRCSIなので他workerの未commit行は確保前の版（processing_at IS NULL）で見え、待たずに候補に入る。
#      そのため @cand が0件 = 本当に候補が無い。
#      候補集合は fn_take_one_candidates_for_account と同じ条件（base関数。新規出品しない仕入先は delete_flag=1 で除外済み）で
#      1回だけ評価し、最小優先度の先頭N件（仕入先での出品日時が新しい順。2026-11-15 まではキー順）は @all から取る。TVFを直接 TOP(N) で読むと
#      行目標のせいで vendor_item をキー順に全件近く読み、Allowed も2回評価していた（2026-10-29 実測で
#      1回15〜23秒。@all 経由は2〜8秒で、候補50件は全アカウントで一致）。
#   ② 1件の確保: @cand を順に Nested Loops で vendor_item の主キーへ当て、UPDLOCK/READPAST で
#      最初に確保できた1行だけを更新する（途中に集約を挟まないよう結合順・方式・索引を固定）。
#      ①の後に他workerが確保済みにした行は processing_at IS NULL の再確認で除外する。
# 最後に @cand の件数と確保した1行を返す（確保できなかった場合は候補件数だけの行）。
# 候補がラクマだけでラクマの障害中のとき、取り直すまでの秒数
RAKUMA_PAUSED_WAIT_SEC = 60

# 定時処理・残候補確認・単品出品で同じ管理用プリセットを除外。
_YS_GROUPS_SQL = ", ".join("N'" + g.replace("'", "''") + "'" for g in ys.BRAND_SOURCES)
_YS_CURRENT_PRESET_SQL = f"""pl.is_active = 1 AND (
    (pl.category_group IN ({_YS_GROUPS_SQL})
     AND pl.brand_id > 0 AND pl.brand_id <> 38074 AND NULLIF(pl.default_brand_en,N'') IS NOT NULL)
    OR (pl.category_group NOT IN ({_YS_GROUPS_SQL})
        AND (ISNULL(pl.brand_id,0) = 0 OR ISNULL(pl.default_brand_en,N'') = N''))
)"""

TAKE_ONE_SQL = r"""
SET NOCOUNT ON;

-- 出品するアカウント（trx.listings.account）。初回出品・再出品の判定に使う（2026-11-19）
DECLARE @account NVARCHAR(100) = ?;
DECLARE @started datetime2 = SYSDATETIME(), @loaded datetime2, @filtered datetime2,
        @held datetime2, @sorted datetime2, @claimed datetime2;
-- 専用巡回はこの候補取得の開始時に一度だけ判定。通常の障害待ちとは区別する。
DECLARE @skip_r BIT = CASE WHEN {TEMP_RAKUMA} THEN 1 ELSE 0 END;

DECLARE @cand TABLE (
    -- 処理する順番（1 = 最初）。② はこの主キーの順に読むので、並べ替えを挟まずに先頭から確保できる。
    ord              INT           NOT NULL PRIMARY KEY,
    vendor_name      NVARCHAR(100) NOT NULL,
    vendor_item_id   NVARCHAR(200) NOT NULL,
    preset           NVARCHAR(200) NULL,
    mode             NVARCHAR(50)  NULL,
    default_brand_en NVARCHAR(200) NULL,
    category_id_ebay NVARCHAR(50)  NULL,
    department       NVARCHAR(50)  NULL,
    type_ebay        NVARCHAR(200) NULL,
    category_group   NVARCHAR(100) NULL,
    low_jpy_target   INT           NULL,
    high_jpy_target  INT           NULL,
    is_ok_logic      BIT           NULL,
    is_collectibles  BIT           NULL,
    UNIQUE (vendor_name, vendor_item_id)
);
DECLARE @all TABLE (
    vendor_name      NVARCHAR(100) NOT NULL,
    vendor_item_id   NVARCHAR(200) NOT NULL,
    preset           NVARCHAR(200) NULL,
    mode             NVARCHAR(50)  NULL,
    default_brand_en NVARCHAR(200) NULL,
    category_id_ebay NVARCHAR(50)  NULL,
    department       NVARCHAR(50)  NULL,
    type_ebay        NVARCHAR(200) NULL,
    category_group   NVARCHAR(100) NULL,
    low_jpy_target   INT           NULL,
    high_jpy_target  INT           NULL,
    is_ok_logic      BIT           NULL,
    is_collectibles  BIT           NULL,
    prio             INT           NULL
);
DECLARE @pick TABLE (vendor_name NVARCHAR(100) NOT NULL, vendor_item_id NVARCHAR(200) NOT NULL);

-- ① 候補の確定（ロックヒント無し）。
-- fn_take_one_candidates_for_account の Allowed と同じ条件の候補集合（のうち指定の区分）を1回だけ読む。
INSERT INTO @all
SELECT
    t.vendor_name, t.vendor_item_id, t.preset, t.mode, t.default_brand_en, t.category_id_ebay,
    t.department, t.type_ebay, t.category_group, t.low_jpy_target, t.high_jpy_target,
    t.is_ok_logic, t.is_collectibles,
    t.publish_priority
FROM dbo.fn_take_one_candidates_base(?) t
-- 区分（Collectibles=1／非Collectibles=0）。区分ごとに目標・終了理由を持つので、指定の区分の候補だけを読む（2026-11-17）
WHERE ISNULL(CAST(t.is_collectibles AS int), 0) = ?
  AND (@skip_r = 0 OR t.vendor_name <> N'ラクマ')
  AND (t.vendor_name <> N'Yahoo!ショッピング' OR LEN(t.vendor_item_id) <= {YS_MAX_SKU_LENGTH})
  AND (t.vendor_name <> N'Yahoo!ショッピング' OR t.item_condition_id BETWEEN 2 AND 4)
  AND NOT EXISTS (
      SELECT 1 FROM #ys_publish_attempted y
       WHERE t.vendor_name = N'Yahoo!ショッピング' AND y.vendor_item_id = t.vendor_item_id
  )
OPTION (MAXDOP 1, RECOMPILE);

SET @loaded = SYSDATETIME();
-- YSは現行の検索方式だけを使用。旧presetは在庫管理専用。
DELETE a FROM @all a
WHERE a.vendor_name = N'Yahoo!ショッピング'
  AND NOT EXISTS (
      SELECT 1 FROM mst.presets_lookup pl
      WHERE pl.preset = a.preset AND pl.vendor_name = a.vendor_name
        AND {YS_CURRENT_PRESET}
  );

-- ①' ラクマの障害中（apps/adapters/rakuma_outage.py。5xx は全台、429 はこの台）はラクマの候補を外す。
-- 外した件数を返し、候補がラクマだけだった場合に「在庫枯渇(EMPTY)」と区別する。
DECLARE @skip_ys BIT = 0;
-- 停止理由も取得方式と同一のSQL文で読む。手動停止・無効設定は待機しない。
DECLARE @methods TABLE(source_name nvarchar(100), method_id int, blocked bit);
INSERT @methods
SELECT cfg.source_name,cfg.method_id,CASE WHEN cfg.method_id=0 AND EXISTS (
    SELECT 1 FROM trx.fetch_health h
    WHERE h.control_key=CONCAT('fetch.',vd.vendor_code,'.heavy_check_detail') AND h.blocked=1
) AND NOT EXISTS (
    SELECT 1 FROM mst.control c
    WHERE c.param_key=CONCAT('run.fetch.',vd.vendor_code,'.heavy_check_detail') AND c.param_value=0
) THEN 1 ELSE 0 END
FROM {DETAIL_METHODS} AS cfg LEFT JOIN mst.vendors vd ON vd.vendor_name=cfg.source_name;
DELETE a FROM @all a WHERE NOT EXISTS (
 SELECT 1 FROM @methods m WHERE m.source_name=a.vendor_name AND (m.method_id<>0 OR m.blocked=1));
DECLARE @ys_paused INT = 0;
IF @skip_ys = 1
BEGIN
    DELETE FROM @all WHERE vendor_name = N'Yahoo!ショッピング';
    SET @ys_paused = @@ROWCOUNT;
END
DECLARE @rakuma_paused INT = 0;
DECLARE @r_blocked bit=0;
IF @skip_r = 0 AND {PAUSED_EXISTS}
BEGIN
    DELETE FROM @all WHERE vendor_name = N'ラクマ';
    SET @rakuma_paused = @@ROWCOUNT;
    SET @r_blocked=1;
END

-- ①'' 無線対応の腕時計の FCC ID（2026-12-17 apps/common/fcc_id.py。全アカウント）。
-- 「保留(FCC ID未確認)」の商品は、最後の確認（last_checked_at）から @fcc_days 日の間は候補にしない（保留の商品で
-- 候補が詰まらない）。ただし最後の確認の後に mst.fcc_id に登録（checked_at）があれば、すぐ候補に戻して再確認する。
-- 外した結果候補が0件なら、その区分は在庫枯渇（EMPTY）と同じ扱い。
-- 2026-12-07〜12-16 は谷川④ だけで、スマートウォッチのプリセットごと外していた（マスターで出品できる商品があるので外さない）。
DECLARE @fcc_head NVARCHAR(100) = ?;
DECLARE @fcc_days INT = ?;
DECLARE @fcc_master_at DATETIME2 = ISNULL((SELECT MAX(checked_at) FROM mst.fcc_id), '19000101');

SET @filtered = SYSDATETIME();
-- カメラ・トレカ・FCC・小型バッグの保留を1回の照合で除く。
-- 再確認待ちを同じ処理で取り直さない。仕入先が情報を更新した場合は再判定。
DELETE a FROM @all a
JOIN trx.vendor_item v ON v.vendor_name=a.vendor_name AND v.vendor_item_id=a.vendor_item_id
WHERE (@account=N'BUZZ' AND (a.default_brand_en=N'CHANEL' OR a.preset LIKE N'シャネル%'))
   OR (@account=N'川島' AND a.category_group=N'アクセサリーメンズ')
   OR (@account IN (N'BUZZ',N'川島') AND v.出品状況=N'保留(真贋確認)')
   OR (v.出品状況 = N'保留(カメラ種別)'
       AND v.last_checked_at >= DATEADD(DAY,-7,SYSDATETIME())
       AND (v.vendor_updated_at IS NULL OR v.vendor_updated_at <= v.last_checked_at))
   OR (v.出品状況 = N'保留(トレカ確認)'
       AND (v.vendor_updated_at IS NULL OR v.vendor_updated_at <= COALESCE(v.last_ng_at,v.last_checked_at))
       AND (
           -- 一覧だけでは説明文の編集を検知できないため、詳細判定から7日で再確認。
           (v.last_ng_at > DATEADD(DAY,-7,SYSDATETIME())
            AND (v.price IS NULL OR CHARINDEX(N'|判定時価格=',v.出品状況詳細) IS NULL
                 OR CHARINDEX(N'|判定時価格=',v.出品状況詳細) = 0
                 OR v.出品状況詳細 LIKE CONCAT(N'%|判定時価格=',v.price)))
           -- 旧保留は判定日時がない。期限切れはそのまま、一覧で更新され続けるものは7日に分散。
           OR (v.last_ng_at IS NULL AND v.last_checked_at >= DATEADD(DAY,-7,SYSDATETIME())
               AND ABS(CONVERT(bigint,CHECKSUM(v.vendor_name,v.vendor_item_id))) % 7
                   <> DATEDIFF(DAY,'20000101',SYSDATETIME()) % 7)
       ))
   OR (v.[出品状況] = @fcc_head
       AND v.last_checked_at >= DATEADD(DAY, -@fcc_days, SYSDATETIME())
       AND v.last_checked_at >= @fcc_master_at)
   OR (@account IN (N'谷川③', N'川島')
       AND a.category_group IN (N'小型ショルダー',N'小型ショルダーメンズ')
       AND v.出品状況=N'保留(小型バッグ確認)'
       AND v.last_checked_at > DATEADD(day,-7,GETDATE()));

-- 小物カテゴリーを含む既存の財布グループから財布だけを選ぶ。
IF @account = N'谷川③'
BEGIN
    DELETE FROM @all WHERE category_group=N'財布' AND preset NOT LIKE N'%財布%';
END;

-- 仕入先の優先度は全端末で mst.vendors.publish_priority をそのまま使用する。
DECLARE @blocked_sources nvarchar(max)=(
    SELECT b.source_name AS src FROM @methods b WHERE b.blocked=1 AND EXISTS (SELECT 1 FROM @all a WHERE a.vendor_name=b.source_name)
    FOR JSON PATH
);
IF EXISTS (SELECT 1 FROM @methods WHERE blocked=1)
    DELETE a FROM @all a JOIN @methods m ON a.vendor_name=m.source_name WHERE m.blocked=1;
SET @held = SYSDATETIME();
DECLARE @ys_left INT = (SELECT COUNT(DISTINCT vendor_item_id) FROM @all WHERE vendor_name = N'Yahoo!ショッピング');
DECLARE @other_left INT = (SELECT COUNT(*) FROM (SELECT DISTINCT vendor_name, vendor_item_id FROM @all
                                                 WHERE vendor_name <> N'Yahoo!ショッピング') o);

-- 最小優先度の候補を、仕入先での出品日時が新しい順に先頭N件。base関数は同一商品を複数行返し得るため1商品1行に絞る。
-- 出品日時は vendor_created_at。ラクマ・Yahoo!フリマは検索結果に出品日時が無く NULL なので、
-- この仕組みで最初に取り込んだ日時（created_at）で代える。同じ日時は仕入先・商品IDの順。
-- 2026-11-15 までは商品IDの順で、古い（仕入先で削除済みの多い）商品から確認していた。
-- 貴文の非Collectiblesのみ、仕入先よりスカーフ系を優先する。
-- 障害・保留除外後に判定し、担当切替用の全候補数とYS_PROBE_SQLには影響させない。
IF @account = N'貴文' AND EXISTS (
    SELECT 1 FROM @all
    WHERE ISNULL(is_collectibles, 0) = 0
      AND category_group IN (N'スカーフ', N'スカーフメンズ')
      AND prio IS NOT NULL
)
    DELETE FROM @all WHERE category_group NOT IN (N'スカーフ', N'スカーフメンズ')
                        OR category_group IS NULL;

-- 日次の成功数で配分。失敗・候補枯渇時は利用可能なカテゴリーへ。
DECLARE @next_group nvarchar(100);
DECLARE @weights TABLE (cg nvarchar(100) PRIMARY KEY, wt int, done int DEFAULT 0);
INSERT INTO @weights(cg,wt)
SELECT r.category_group, MAX(r.publish_weight)
FROM mst.presets_price_ranges r
JOIN mst.ebay_accounts ac ON ac.preset_group=r.preset_group
WHERE ac.account=@account AND r.delete_flag=0 AND r.publish_weight>0
GROUP BY r.category_group;
IF (SELECT COUNT(*) FROM @weights)>1 AND EXISTS
    (SELECT 1 FROM @all a JOIN @weights w ON a.category_group=w.cg WHERE a.prio IS NOT NULL)
BEGIN
    UPDATE w SET done=d.n FROM @weights w JOIN (
        SELECT pl.category_group, COUNT(DISTINCT hist.listing_id) n
        FROM trx.listings hist
        JOIN trx.vendor_item vi ON vi.vendor_name=hist.vendor_name AND vi.vendor_item_id=hist.vendor_item_id
        JOIN mst.presets_lookup pl ON pl.preset=vi.preset AND pl.vendor_name=vi.vendor_name
        WHERE hist.account=@account AND hist.start_time>=CONVERT(date,GETDATE())
        GROUP BY pl.category_group
    ) d ON w.cg=d.category_group;
    SELECT TOP(1) @next_group=cg FROM @weights w
    WHERE EXISTS (SELECT 1 FROM @all a WHERE a.category_group=w.cg AND a.prio IS NOT NULL)
    ORDER BY (done+0.5)/wt, cg;
    -- @next_group で絞り込む。全候補からの大量DELETEは不要。
END;

-- 残った候補の中で mst.vendors.publish_priority の順（YS → R → Y → MS → M）。
-- 2026-11-19 同じ優先度の中は、初回出品（このアカウントで trx.listings に行が無い商品）を先にし、初回出品は新しい順、
-- 再出品（行がある商品。終了済みを含む。trx.listings は eBay の出品番号が返った出品だけを記録するので、出品失敗だけの商品は初回扱い）は
-- フリマ側のいいね数（vendor_item.num_likes。NULL は0）の多い順。同じいいね数は新しい順。初回と再出品の比率の調整はしない。
-- 判定は最小優先度の候補だけに IX_listings_vendor_item（vendor_name, vendor_item_id。account を含む）の Seek で行う。
DECLARE @min_prio INT = (SELECT MIN(prio) FROM @all WHERE @next_group IS NULL OR category_group=@next_group);

-- 前回の優先条件が変わったら、確保せず全件で選び直す。
DECLARE @expected nvarchar(max)=NULL;
DECLARE @policy nvarchar(max)=(
    SELECT @r_blocked AS blocked, @next_group AS cg, @min_prio AS prio,
      (SELECT source_name,method_id FROM @methods ORDER BY source_name FOR JSON PATH) AS methods,
      (SELECT vendor_name,publish_priority FROM mst.vendors ORDER BY vendor_name FOR JSON PATH) AS vendors,
      (SELECT r.category_group,r.vendor_code,r.low_jpy_target,r.high_jpy_target,r.publish_weight
       FROM mst.presets_price_ranges r JOIN mst.ebay_accounts ac ON ac.preset_group=r.preset_group
       WHERE ac.account=@account AND r.delete_flag=0 ORDER BY r.category_group,r.vendor_code FOR JSON PATH) AS ranges
    FOR JSON PATH, WITHOUT_ARRAY_WRAPPER
);
-- 日次配分で別グループの番になった場合、手元の候補だけではその在庫が分からない。
IF @expected IS NOT NULL AND (@policy<>@expected OR
    (@next_group IS NOT NULL AND @next_group<>(SELECT TOP(1) cg FROM @weights ORDER BY (done+0.5)/wt,cg)))
    SET @min_prio=NULL;

INSERT INTO @cand
SELECT TOP (?)
    ROW_NUMBER() OVER (ORDER BY t.is_relist, t.relist_likes DESC, t.sort_at DESC, t.vendor_name, t.vendor_item_id),
    t.vendor_name, t.vendor_item_id, t.preset, t.mode, t.default_brand_en, t.category_id_ebay,
    t.department, t.type_ebay, t.category_group, t.low_jpy_target, t.high_jpy_target,
    t.is_ok_logic, t.is_collectibles
FROM (
    SELECT u.*,
           CASE WHEN u.is_relist = 1 THEN u.num_likes ELSE 0 END AS relist_likes
    FROM (
        SELECT a.*,
               COALESCE(v.vendor_created_at, v.created_at) AS sort_at,
               ISNULL(v.num_likes, 0) AS num_likes,
               CASE WHEN EXISTS (
                   SELECT 1 FROM trx.listings l
                   WHERE l.vendor_name    = a.vendor_name
                     AND l.vendor_item_id = a.vendor_item_id
                     AND l.account        = @account
               ) THEN 1 ELSE 0 END AS is_relist,
               ROW_NUMBER() OVER (PARTITION BY a.vendor_name, a.vendor_item_id ORDER BY (SELECT NULL)) AS rn
        FROM @all a
        INNER JOIN trx.vendor_item v
            ON  v.vendor_name    = a.vendor_name
            AND v.vendor_item_id = a.vendor_item_id
        WHERE a.prio = @min_prio AND (@next_group IS NULL OR a.category_group=@next_group)
    ) u
    WHERE u.rn = 1
) t
ORDER BY t.is_relist, t.relist_likes DESC, t.sort_at DESC, t.vendor_name, t.vendor_item_id
OPTION (MAXDOP 1);

DECLARE @cand_count INT = @@ROWCOUNT;
SET @sorted = SYSDATETIME();

-- ② 1件だけ確保する。
WITH x AS (
    SELECT TOP (1) v.vendor_name, v.vendor_item_id, v.processing_by, v.processing_at
    FROM @cand c
    -- INDEX(1), FORCESEEK: クラスタ化主キーをSeekさせる。非クラスタ化インデックス経由だと
    -- READPASTはその索引の読み取りにしか効かず、更新時の主キー行ロックで他workerを待ってしまう。
    INNER JOIN trx.vendor_item v WITH (UPDLOCK, READPAST, ROWLOCK, INDEX(1), FORCESEEK)
        ON  v.vendor_name    = c.vendor_name
        AND v.vendor_item_id = c.vendor_item_id
    WHERE v.processing_at IS NULL
    ORDER BY c.ord
)
UPDATE x
SET processing_by = ?,
    processing_at = SYSDATETIME()
OUTPUT inserted.vendor_name, inserted.vendor_item_id INTO @pick
OPTION (FORCE ORDER, LOOP JOIN, MAXDOP 1);
SET @claimed = SYSDATETIME();

INSERT INTO #ys_publish_attempted (vendor_item_id)
SELECT vendor_item_id FROM @pick WHERE vendor_name = N'Yahoo!ショッピング';

SELECT
    @cand_count AS cand_count,
    @blocked_sources AS blocked_sources,
    DATEDIFF(ms,@started,@loaded) AS load_ms,
    DATEDIFF(ms,@loaded,@filtered) AS vendor_ms,
    DATEDIFF(ms,@filtered,@held) AS hold_ms,
    DATEDIFF(ms,@held,@sorted) AS rank_ms,
    DATEDIFF(ms,@sorted,@claimed) AS claim_ms,
    @skip_r AS lane_active,
    CASE WHEN r.ord < @cand_count THEN
        (SELECT JSON_QUERY(@policy) AS policy,
           (SELECT c.vendor_name AS src, c.vendor_item_id AS sku, c.preset AS preset FROM @cand c
            WHERE c.ord > r.ord ORDER BY c.ord FOR JSON PATH) AS items
         FOR JSON PATH, WITHOUT_ARRAY_WRAPPER) END AS next_keys,
    @rakuma_paused AS rakuma_paused_count,
    @ys_paused AS ys_paused_count,
    @ys_left AS ys_left_count,
    @other_left AS other_left_count,
    r.vendor_item_id, r.vendor_name, r.price, r.shipping_region, r.shipping_days,
    r.preset, r.mode, r.default_brand_en, r.category_id_ebay, r.department, r.type_ebay,
    r.category_group, r.low_jpy_target, r.high_jpy_target, r.item_condition_id,
    r.is_ok_logic, r.is_collectibles,
    (SELECT method_id FROM @methods WHERE source_name=r.vendor_name) AS fetch_method
FROM (VALUES (1)) AS d(k)
LEFT JOIN (
    SELECT c.ord, v.vendor_item_id, v.vendor_name, v.price, v.shipping_region, v.shipping_days,
           c.preset, c.mode, c.default_brand_en, c.category_id_ebay, c.department, c.type_ebay,
           c.category_group, c.low_jpy_target, c.high_jpy_target, v.item_condition_id,
           c.is_ok_logic, c.is_collectibles
    FROM @pick p
    INNER JOIN trx.vendor_item v
        ON v.vendor_name = p.vendor_name AND v.vendor_item_id = p.vendor_item_id
    INNER JOIN @cand c
        ON c.vendor_name = p.vendor_name AND c.vendor_item_id = p.vendor_item_id
) AS r ON 1 = 1;
"""
# 障害中の判定は在庫管理と同じ条件（? = このワーカーの名前）。
TAKE_ONE_SQL = TAKE_ONE_SQL.replace("{DETAIL_METHODS}", sm.sql(sm.DETAIL))
TAKE_ONE_SQL = TAKE_ONE_SQL.replace("{YS_CURRENT_PRESET}", _YS_CURRENT_PRESET_SQL)
TAKE_ONE_SQL = TAKE_ONE_SQL.replace("{YS_MAX_SKU_LENGTH}", str(ys.MAX_SKU_LENGTH))
TAKE_ONE_SQL = TAKE_ONE_SQL.replace("{TEMP_RAKUMA}", lane.ENABLED).replace("{PAUSED_EXISTS}", rakuma_outage.PAUSED_EXISTS_SQL.strip())


def fcc_take_params(account_name=None):
    """TAKE_ONE_SQL の ①'' の引数 (@fcc_head, @fcc_days)。全アカウント同じ（2026-12-17。account_name は使わない）。"""
    return fcc.HOLD_HEAD, fcc.RECHECK_DAYS


# 候補が区分の中でラクマだけで、ラクマの障害中のため外した（枯渇ではない）ことを表す take_one_vendor_item の戻り値
# 一時停止した候補のみ残る場合、全PC共通の EMPTY を書かずに別区分を処理する。
TAKE_ONE_NO_YS_SQL = TAKE_ONE_SQL.replace("DECLARE @skip_ys BIT = 0;", "DECLARE @skip_ys BIT = 1;")
# 直近の候補のうち、未使用のキーだけをワーカー内で短時間保持する。
# 担当、区分、YS停止状態ごとに分け、ヒットしても期限は延長しない。
SHORTLIST_SECONDS = 60
_shortlists = {}


# 同一presetに完了ジョブが1件でも存在し、確認日がその開始以降なら条件を満たす。
# 初回再利用時に最古のジョブIDを求め、次回からはその行だけを再検証する。
# 削除・変更・未取得があれば候補を確保せず全件検索へ戻る。
_YS_JOB_FILTER = """
j.job_id > 8365949 AND j.job_kind='fetch_active_ebay' AND j.status='done'
AND j.locked_at IS NOT NULL AND JSON_VALUE(j.job_payload,'$.ys_search')='category'
"""
_YS_PROOF_SQL = f"""
DECLARE @wanted TABLE(preset nvarchar(200) PRIMARY KEY);
INSERT @wanted SELECT DISTINCT preset FROM OPENJSON(@batch,'$.items')
WITH(src nvarchar(100),preset nvarchar(200)) WHERE src=N'Yahoo!ショッピング' AND preset IS NOT NULL;
DECLARE @proof TABLE(preset nvarchar(200) PRIMARY KEY, job_id bigint, first_locked_at datetime2(0));
IF JSON_QUERY(@batch,'$.proof') IS NULL
BEGIN
    INSERT @proof
    SELECT preset, job_id, locked_at FROM (
        SELECT w.preset, j.job_id, j.locked_at,
            ROW_NUMBER() OVER (PARTITION BY w.preset ORDER BY j.locked_at,j.job_id) AS rn
        FROM trx.scrape_job j JOIN @wanted w ON w.preset=JSON_VALUE(j.job_payload,'$.preset')
        WHERE {_YS_JOB_FILTER}
    ) AS t WHERE rn=1 OPTION(MAXDOP 1);
END
ELSE
BEGIN
    INSERT @proof
    SELECT w.preset,j.job_id,j.locked_at FROM OPENJSON(@batch,'$.proof')
    WITH(preset nvarchar(200),job_id bigint,first_locked_at datetime2(0)) p
    JOIN @wanted w ON w.preset=p.preset
    JOIN trx.scrape_job j WITH(FORCESEEK) ON j.job_id=p.job_id
    WHERE {_YS_JOB_FILTER} AND JSON_VALUE(j.job_payload,'$.preset')=p.preset
      AND CONVERT(datetime2(0),j.locked_at)=p.first_locked_at;
END;
IF (SELECT COUNT(*) FROM @proof)<>(SELECT COUNT(*) FROM @wanted)
    DELETE FROM @keys;
"""


def _shortlist_sql(base, lane_active):
    # 検証済みのCTEのみ。TOP(1)は複合主キーでの1商品検索を先に行わせる。
    source = "FROM trx.vendor_item v"
    if base == TAKE_ONE_NO_YS_SQL or base.count(source) != 1:
        return None
    keys = """
DECLARE @batch_started datetime2=SYSDATETIME();
DECLARE @batch nvarchar(max)=?;
DECLARE @keys TABLE(src nvarchar(100), sku nvarchar(200), PRIMARY KEY(src,sku));
INSERT @keys SELECT src,sku FROM OPENJSON(@batch,'$.items')
WITH(src nvarchar(100) '$.src', sku nvarchar(200) '$.sku');
"""
    base = base.replace("@started datetime2 = SYSDATETIME()", "@started datetime2 = @batch_started")
    if "LEFT JOIN @proof ys" in base:
        keys += _YS_PROOF_SQL
        base = base.replace("JSON_QUERY(@policy) AS policy,",
                            "JSON_QUERY(@policy) AS policy, (SELECT * FROM @proof FOR JSON PATH) AS proof,")
    subset = """
FROM (
    SELECT item.* FROM @keys k
    CROSS APPLY (
        SELECT TOP (1) vi.* FROM trx.vendor_item vi WITH (INDEX(1), FORCESEEK)
        WHERE vi.vendor_name=k.src AND vi.vendor_item_id=k.sku
    ) item
    WHERE @skip_r = """ + str(int(bool(lane_active))) + """
) v"""
    base = base.replace("@expected nvarchar(max)=NULL", "@expected nvarchar(max)=ISNULL(JSON_QUERY(@batch,'$.policy'),N'')")
    return base.replace("SET NOCOUNT ON;", "SET NOCOUNT ON;" + keys, 1).replace(source, subset, 1)


# 読み取った関数定義は検証済みの版だけ使う。マスター条件の変更・権限不足時は従来SQLへ戻す。
def _paused_candidate_sql(cur):
    return _inline_candidate_sql(cur, exclude_ys=True)


def _inline_candidate_sql(cur, *, exclude_ys):
    base = TAKE_ONE_NO_YS_SQL if exclude_ys else TAKE_ONE_SQL
    from hashlib import sha256

    cur.execute("""SELECT OBJECT_DEFINITION(OBJECT_ID('dbo.fn_publish_candidate_rows')),
                          OBJECT_DEFINITION(OBJECT_ID('dbo.fn_take_one_candidates_base'))""")
    body, wrapper = cur.fetchone()
    if (not body or not wrapper
            or sha256(body.encode()).hexdigest() != "4d4da6f998c8c83829a8cc6194741a9e760a108a87062b6f38052e376f0a10a4"
            or sha256(wrapper.encode()).hexdigest() != "e5da46d179e3480eb73322f6daea9aadf5e58c57693b93175f0b80fd233d3379"):
        return base

    # 同じ候補条件のうちYSの履歴結合とYS固有のOR分岐だけを省く。
    body = body[body.index("WITH Candidate"):body.rindex("SELECT * FROM Candidate")]
    if exclude_ys:
        body = body[:body.index("LEFT JOIN dbo.fn_ys_first_jobs")] + body[body.index("LEFT JOIN mst.seller"):]
        end = body.index(")", body.index("ys.first_locked_at")) + 1
        body = body[:body.index("vd.vendor_code <> 'YS'")] + "vd.vendor_code <> 'YS' " + body[end:]
    else:
        cur.execute("SELECT OBJECT_DEFINITION(OBJECT_ID('dbo.fn_ys_first_jobs'))")
        definition = cur.fetchone()[0]
        if not definition or sha256(definition.encode()).hexdigest() != "d1ff107846b45c4f276ca66a352248b9e42f57f38cc8d967403a68de3c691cda":
            return base
        body = body.replace("LEFT JOIN dbo.fn_ys_first_jobs(@preset_group) ys", "LEFT JOIN @proof ys")
    return (base
            .replace("INSERT INTO @all", "DECLARE @preset_group nvarchar(100)=?; " + body + "INSERT INTO @all", 1)
            .replace("FROM dbo.fn_take_one_candidates_base(?) t", "FROM Candidate t", 1)
            .replace("WHERE ISNULL(CAST(t.is_collectibles", "WHERE t.preset_group=@preset_group AND ISNULL(CAST(t.is_collectibles", 1))


def _take_with_pause(cur, paused, params):
    sql = _paused_candidate_sql(cur) if paused else TAKE_ONE_SQL
    cur.execute(sql, params)
    row = cur.fetchone()
    columns = [col[0] for col in cur.description]
    if paused and sql != TAKE_ONE_NO_YS_SQL and row[columns.index("cand_count")] == 0:
        # 非YSが尽きた時だけ従来の判定。YSだけが残る場合に全端末共通のEMPTYを付けない。
        cur.execute(TAKE_ONE_NO_YS_SQL, params)
        row = cur.fetchone()
        columns = [col[0] for col in cur.description]
    return row, columns


def _take_ranked(cur, paused, params):
    account, group, cls, worker = params[:4]
    key = (account, group, cls, worker, paused)
    _shortlists.pop((*key[:-1], not paused), None)
    cached = _shortlists.pop(key, None)
    now = time.monotonic()
    if cached and now < cached[0]:
        deadline, active, keys = cached
        needs_ys = not paused and any(k["src"] == "Yahoo!ショッピング" for k in json.loads(keys)["items"])
        base = _inline_candidate_sql(cur, exclude_ys=False) if needs_ys else _paused_candidate_sql(cur)
        sql = _shortlist_sql(base, active)
        if sql:
            cur.execute(sql, (keys, *params))
            result = dict(zip([col[0] for col in cur.description], cur.fetchone()))
            if result["vendor_item_id"] is not None:
                # 部分集合の残数を全体の残数として担当切り替えに使わない。
                result["ys_left_count"] = result["other_left_count"] = None
                return result, key, deadline, "short"
    # 競合、巡回切替、全候補が対象外、または定義変更。必ず全件でEMPTY等を判断。
    row, columns = _take_with_pause(cur, paused, params)
    return dict(zip(columns, row)), key, time.monotonic() + SHORTLIST_SECONDS, "full"


TAKE_YS_PAUSED = "YS_PAUSED"
TAKE_RAKUMA_PAUSED = "RAKUMA_PAUSED"
# 復旧確認の最短間隔15分に余裕を持たせる。障害を自動解除したり仕入先にアクセスしたりしない。
SOURCE_WAIT_SECONDS = 20 * 60


@dataclass(frozen=True)
class SourcePaused:
    sources: tuple


# 全端末で YS 候補のある担当を優先。出品489後は当日中、YSだけの担当を解放する。
# アカウントの区分ごとの、出品できる YS／YS 以外の候補の件数（読み取りだけ。確保しない）。TAKE_ONE_SQL の ① 〜 ①'' と
# 同じ条件で両区分を1回で数える。引数: @account, preset_group, ラクマ障害の判定のワーカー名, FCC ID の保留の2つ（fcc_take_params）。
_TAKE_ONE_HEAD = TAKE_ONE_SQL.split("-- 最小優先度の候補を、")[0]
_CLASS_FILTER = "WHERE ISNULL(CAST(t.is_collectibles AS int), 0) = ?\n"
assert _TAKE_ONE_HEAD.count(_CLASS_FILTER) == 1
YS_PROBE_SQL = _TAKE_ONE_HEAD.replace(_CLASS_FILTER, "WHERE 1 = 1\n") + """
SELECT ISNULL(CAST(is_collectibles AS int), 0) AS cls,
       COUNT(DISTINCT CASE WHEN vendor_name = N'Yahoo!ショッピング' THEN vendor_item_id END) AS ys_n,
       COUNT(DISTINCT CASE WHEN vendor_name <> N'Yahoo!ショッピング' THEN vendor_name + N'|' + vendor_item_id END) AS other_n
FROM @all
GROUP BY ISNULL(CAST(is_collectibles AS int), 0);
"""

# 担当の選び直し・切り替えのための YS の候補の確認結果を使い回す秒数（アカウントごとに base 関数を1回評価する。数秒/件）
YS_PROBE_TTL_SEC = 300
# 区分に YS しか残っておらず当日中 YS を出品できない端末が担当を解放したとき、そのアカウントを取り直さない秒数
ACCOUNT_AVOID_SEC = 600
# {account: (確認した time.time(), {区分: YS の件数})}。取った結果（YS が0件）でも更新する
_ys_probe_cache: Dict[str, Tuple[float, Dict[str, int]]] = {}


def ys_worker_mode() -> str:
    return "other" if ys_publish_paused() else "ys"


SQL_SELECT_YS_ELIGIBLE_ACCOUNTS = f"""
SELECT A.account, A.preset_group,
       CASE WHEN A.close_reason IS NULL
             AND {listing_class.today_count_sql('A.account', listing_class.NON_COLLECTIBLES)} < ISNULL(A.post_target, 0)
            THEN 1 ELSE 0 END AS nc_open,
       CASE WHEN A.close_reason_collectibles IS NULL
             AND {listing_class.today_count_sql('A.account', listing_class.COLLECTIBLES)} < ISNULL(A.post_target_collectibles, 0)
            THEN 1 ELSE 0 END AS c_open
FROM mst.ebay_accounts A
LEFT JOIN (
    SELECT account, COUNT(*) AS active_workers FROM mst.execute_pcs
    WHERE account IS NOT NULL AND execute_pc <> ? GROUP BY account
) W ON A.account = W.account
WHERE A.is_excluded = 0
  AND ISNULL(W.active_workers, 0) < ?
  AND EXISTS (SELECT 1 FROM mst.presets_price_ranges r
               WHERE r.preset_group = A.preset_group AND r.vendor_code = 'YS' AND r.delete_flag = 0)
"""


def ys_note_left(account, cls, ys_left):
    """取った結果の YS の残り件数で、確認結果のキャッシュを直す（古い確認で同じアカウントへ戻らない）。"""
    if ys_left is None:
        return
    # 未確認のアカウントは確認時刻0（もう一方の区分は未確認なので、次の確認で数え直す）
    at, counts = _ys_probe_cache.get(account, (0.0, {}))
    counts = dict(counts)
    counts[cls] = ys_left
    _ys_probe_cache[account] = (at, counts)


def ys_accounts_with_candidates(current_pc, exclude=()) -> Optional[Dict[str, int]]:
    """
    YS の価格帯を持ち、この端末が担当できる（未達の区分があり8台未満）アカウントの、未達の区分の YS の候補の件数。
    {account: 件数}（0件のアカウントも含む）。確認は別の接続の読み取りだけで、execute_pcs のロックの外で行う。
    確認できなかったときは None（呼び出し側は従来の順番にする）。
    """
    pconn = None
    try:
        pconn = get_sql_server_connection()
        cur = pconn.cursor()
        cur.execute(SQL_SELECT_YS_ELIGIBLE_ACCOUNTS, (current_pc, MAX_PARALLEL_PC))
        eligible = [(r[0].strip(), r[1].strip(),
                     [c for c, o in ((listing_class.NON_COLLECTIBLES, r[2]), (listing_class.COLLECTIBLES, r[3])) if o])
                    for r in cur.fetchall()]
        pconn.commit()
        # 確認用の接続にも、確保時と同じ一時表（この接続では空）を作る（TAKE_ONE_SQL の ① が参照する）
        cur.execute("CREATE TABLE #ys_publish_attempted (vendor_item_id NVARCHAR(200) COLLATE DATABASE_DEFAULT PRIMARY KEY)")
        pconn.commit()
        result = {}
        for account, group, open_classes in eligible:
            if account in exclude or not open_classes:
                continue
            cached = _ys_probe_cache.get(account)
            if not cached or time.time() - cached[0] >= YS_PROBE_TTL_SEC:
                t0 = time.time()
                cur.execute(YS_PROBE_SQL,
                            (account, group, get_processing_by(), *fcc_take_params(account)))
                counts = {listing_class.COLLECTIBLES if r[0] else listing_class.NON_COLLECTIBLES: int(r[1] or 0)
                          for r in cur.fetchall()}
                pconn.commit()
                cached = (time.time(), counts)
                _ys_probe_cache[account] = cached
                print(f"[YS_PROBE] account={account} 区分ごとのYS候補={counts} ({time.time() - t0:.1f}s)", flush=True)
            result[account] = sum(cached[1].get(c, 0) for c in open_classes)
        return result
    except Exception as e:  # 確認できないだけで出品は止めない（従来の順番で選ぶ）
        print(f"[YS_PROBE][WARN] YS の候補を確認できませんでした（従来の順番で選びます）: {e!r}", flush=True)
        return None
    finally:
        if pconn is not None:
            try:
                pconn.close()
            except Exception:
                pass


def account_route(current_pc, avoid_until, now=None):
    """
    担当を選ぶ前に、この端末の (mode, prefer, avoid) を決める（fetch_next_account_and_lock の引数。2026-12-16）。
      mode  : ys_worker_mode()（'ys' = YS を処理できる / 'other' = YS 停止中）
      prefer: mode='ys' のとき、未達の区分に出品できる YS の候補があるアカウントを順位0に（どこにも無い・確認できない
              ときは None = 従来の順番）。mode='other' は None（従来の順番。YS を除外する）。
      avoid : 期限内の取り直さないアカウント（RELEASE で解放した担当）。期限切れは消す。
    """
    now = time.time() if now is None else now
    for a in [a for a, t in avoid_until.items() if t <= now]:
        del avoid_until[a]
    avoid = sorted(avoid_until)
    mode = ys_worker_mode()
    prefer = None
    if mode == "ys":
        counts = ys_accounts_with_candidates(current_pc, exclude=set(avoid))
        if counts:
            prefer = {a: 0 for a, n in counts.items() if n > 0} or None
    return mode, prefer, avoid


def take_one_vendor_item(conn, preset_group, processing_by, account_name, is_collectibles=False):
    """
    【TVF委譲版】
    区分（is_collectibles: Collectibles／非Collectibles）の候補から1件を取る（2026-11-17 区分ごとに管理）。
    貴文の非Collectiblesはスカーフ系を優先し、各候補群内は仕入先の publish_priority 順。
    その他は従来どおり全カテゴリーから最小の publish_priority を選ぶ。
    （新規出品しない仕入先は mst.presets_price_ranges の delete_flag=1。base関数が除くので候補にならない）
    この関数は TVF が返した候補の中から1件だけをロック・確保して返す（詳細は TAKE_ONE_SQL のコメント）。

    None を返すのは「ロックの影響を受けない読み取りで候補が0件だった」時だけ（呼び出し側でその区分をEMPTYにする）。
    取得障害で候補がなくなった場合は SourcePaused を返す。
    区分の候補がラクマだけで、ラクマの障害中のため外した場合は TAKE_RAKUMA_PAUSED を返す（呼び出し側で
    その区分を RAKUMA_PAUSED_WAIT_SEC 秒あけて取り直し、その間はもう一方の区分を出品する）。
    候補はあるが全て他workerが確保中/確保済みだった場合、およびデッドロック(40001)の犠牲になった場合は
    None を返さず、少し待って再試行する（プロセスは終了させない）。
    """

    attempt = 0
    while True:
        attempt += 1
        t_start = time.time()
        try:
            with conn.cursor() as cur:
                result, key, deadline, path = _take_ranked(cur, ys_publish_paused(), (
                    account_name, preset_group, 1 if is_collectibles else 0, processing_by,
                    *fcc_take_params(account_name), TAKE_ONE_CANDIDATE_LIMIT, processing_by))
            conn.commit()
        except pyodbc.Error as e:
            sqlstate = e.args[0] if e.args else None
            if sqlstate != DEADLOCK_SQLSTATE:
                raise
            # デッドロックの犠牲になった時点でSQL Server側のトランザクションは既にロールバック済み。
            # 接続側の状態を合わせてから再試行する。
            conn.rollback()
            wait = random.uniform(0.5, 2.0)
            print(f"  [DB_WARN] account={account_name} take_oneでデッドロック(40001)。{wait:.1f}秒後に再試行します (attempt={attempt})")
            time.sleep(wait)
            continue

        keys = result.pop("next_keys", None)
        active = result.pop("lane_active", None)
        if keys and keys != "[]" and result.get("vendor_item_id"):
            _shortlists[key] = (deadline, active, keys)
        timing = " ".join(f"{name}={result.pop(name, None)}" for name in
                          ("load_ms", "vendor_ms", "hold_ms", "rank_ms", "claim_ms"))
        print(f"[TAKE_TIME] {account_name} class={int(is_collectibles)} {path} {timing} total_ms={int((time.time()-t_start)*1000)}")
        cand_count = result.pop("cand_count")
        rakuma_paused_count = result.pop("rakuma_paused_count")

        ys_paused_count = result.pop("ys_paused_count", 0)
        # 区分に残っている YS／YS 以外の候補の件数（担当の切り替えの判断用。取った行に _ys_left・_other_left で付ける）
        ys_left = result.pop("ys_left_count", None)
        other_left = result.pop("other_left_count", None)
        blocked = result.pop("blocked_sources", None)
        if cand_count == 0 and blocked and blocked != "[]":
            return SourcePaused(tuple(b["src"] for b in json.loads(blocked)))
        if cand_count == 0 and ys_paused_count > 0:
            return TAKE_YS_PAUSED
        if cand_count == 0 and rakuma_paused_count > 0:
            # 候補はラクマだけで、ラクマの障害中のため外した。枯渇ではないので、障害が明けてから取り直す
            # （EMPTY にすると、この区分はその日もう出品されない）。待つのは呼び出し側（その間はもう一方の区分を出品する）。
            print(f"  [DB_INFO] account={account_name} {listing_class.LABEL[listing_class.class_of(is_collectibles)]}の候補は"
                  f"ラクマの{rakuma_paused_count}件だけで、ラクマの障害中です。{RAKUMA_PAUSED_WAIT_SEC}秒後に取り直します", flush=True)
            return TAKE_RAKUMA_PAUSED

        if cand_count == 0:
            # ロックの影響を受けない読み取りで候補が0件 = そのグループの担当レンジに在庫がない（枯渇）
            print(f"  [DB_INFO] account={account_name} 担当範囲({preset_group})の"
                  f"{listing_class.LABEL[listing_class.class_of(is_collectibles)]}の在庫が枯渇しました。")
            return None

        if result["vendor_item_id"] is None:
            # 候補はあるが、読み取り後に他workerが全て確保した/確保中だった。枯渇ではないので再試行する。
            wait = random.uniform(0.5, 1.5)
            print(f"  [DB_INFO] account={account_name} 候補{cand_count}件は他workerが確保中のため、{wait:.1f}秒後に再試行します (attempt={attempt})")
            time.sleep(wait)
            continue

        elapsed = time.time() - t_start

        sku = result.get("vendor_item_id")
        price = result.get("price")
        category_grp = result.get('category_group', '不明')
        low_target = result.get('low_jpy_target', 0)
        high_target = result.get('high_jpy_target', 0)

        print(f"[〇価格OK] account={account_name} SKU={sku} 価格={price} 価格range {low_target}～{high_target} {preset_group}-{category_grp} (Time: {elapsed:.3f}s)")
        result["_ys_left"] = ys_left
        result["_other_left"] = other_left
        return result



# 他workerの処理中で区分の処理枠が空いていないときに、取り直すまでの秒数
CLASS_SLOT_WAIT_SEC = 2


def pick_next_item(conn, acct, processing_by, paused_until, now=None, picks=None, state=None):
    """
    アカウントの区分（Collectibles／非Collectibles）のうち、まだ終わっていない区分から出品候補を1件取る（2026-11-17）。
    picks は、この worker がこのアカウントで区分ごとに候補を取った回数（呼び出し側がアカウントごとに持ち、ここで増やす）。
    state は、この worker のこのアカウントでの YS の状況（呼び出し側がアカウントごとに持つ。2026-12-16）。
    state["avoid"] は担当を選んだときの取り直さないアカウント（SWITCH の移り先にしない）。

    戻り値 (kind, row, x):
      ("ROW", 候補, 処理枠の名前) … 処理が終わったら listing_class.release_class_slot(conn, 処理枠) で返す
      ("BLOCKED", None, None)     … 別workerが新規出品制限を検知済み
      ("FINISHED", None, None)    … 両区分とも終了（DONE・EMPTY・LIMIT など）
      ("WAIT", None, 秒数)        … 他workerの処理中で枠が空いていない／ラクマの障害中。待って取り直す
      ("RELEASE", None, 理由)     … 未達の区分に YS しか残っておらず、この端末は当日 YS を出品できない。
                                    EMPTY を書かずに担当を解放する（他の稼働可能な端末に任せる）
      ("SWITCH", None, 理由)      … YS を処理できる端末で、担当の未達の区分の YS が尽き、他のアカウントに YS がある。
                                    取った YS 以外の候補は手放し済み。担当を解放して YS のあるアカウントへ移る（2026-12-16）

    当日の出品数が目標に達した（目標0件を含む）区分は DONE、候補が無い区分は EMPTY を、その場で書く。
    どちらの区分から取るかは Collectibles 優先（2026-11-18。listing_class.class_pick_order）:
    両区分とも出品中なら、候補を取る回数で Collectibles 2 : 非Collectibles 1（C, C, 非C, …）。
    取れない区分（処理枠が空いていない・ラクマの障害中・候補なし）があれば、もう一方の区分を試す。
    （2026-11-17 は進み具合（当日の出品数 ÷ 目標）の低い方を先にしていた）
    """
    st = listing_class.read_class_state(conn, acct.account)
    if any(st[c]["close"] == "BLOCKED" for c in listing_class.CLASSES):
        return "BLOCKED", None, None

    open_classes = []
    for c in listing_class.CLASSES:
        s = st[c]
        if s["close"] is not None:
            continue
        if s["posted"] >= (s["target"] or 0):
            if listing_class.set_class_close(conn, acct.account, c, "DONE"):
                print(f"✅ {acct.account} {listing_class.LABEL[c]}の当日目標数に達しました"
                      f"（{s['posted']}件 / 目標 {s['target']}）。")
            continue
        open_classes.append(c)
    if not open_classes:
        return "FINISHED", None, None

    now = time.time() if now is None else now
    picks = {} if picks is None else picks
    state = {} if state is None else state
    ys_only = state.setdefault("ys_only", set())  # YS しか残っておらず、この端末は当日 YS を出品できない区分

    def _release_reason():
        if open_classes and all(c in ys_only and paused_until.get(c, 0) > now for c in open_classes):
            labels = "・".join(listing_class.LABEL[c] for c in open_classes)
            return (f"未達の区分（{labels}）の候補は YS だけで、この端末は当日 YS を出品できない"
                    f"（489 による停止）ため、在庫切れにせず担当を解放します")
        return None

    reason = _release_reason()
    if reason:
        return "RELEASE", None, reason

    ready = listing_class.class_pick_order([c for c in open_classes if paused_until.get(c, 0) <= now], picks)
    closed_now = False
    outages = state.setdefault("source_outages", {})
    for c in ready:
        if c in outages:
            since, sources = outages[c]
            modes = sm.search_modes(conn, sm.DETAIL)
            conn.commit()
            if now - since < SOURCE_WAIT_SECONDS and not any(modes.get(src) for src in sources):
                paused_until[c] = now + 60
                continue
            # 復旧時または期限時に新規候補・別仕入先も含め再判定。
            _shortlists.pop((acct.account, acct.preset_group, c, processing_by, ys_publish_paused()), None)
        slot, _info = listing_class.reserve_class_slot(conn, acct.account, c, MAX_PARALLEL_PC)
        if slot is None:
            continue  # 他workerの処理中で空きが無い（その出品が成功して目標に達すれば、記録した worker が DONE にする）
        try:
            row = take_one_vendor_item(conn, acct.preset_group, processing_by, acct.account,
                                       is_collectibles=(c == listing_class.COLLECTIBLES))
        except BaseException:
            listing_class.release_class_slot(conn, slot)
            raise
        if isinstance(row, SourcePaused):
            listing_class.release_class_slot(conn, slot)
            since = outages.get(c, (now,))[0]
            outages[c] = (since, row.sources)
            if now - since >= SOURCE_WAIT_SECONDS:
                listing_class.set_class_close(conn, acct.account, c, listing_class.SOURCE_PAUSED)
                print(f"[SOURCE_PAUSED] {acct.account} {listing_class.LABEL[c]} {row.sources} 復旧待ち期限終了", flush=True)
                closed_now = True
            else:
                paused_until[c] = now + 60
                print(f"[SOURCE_WAIT] {acct.account} {listing_class.LABEL[c]} {row.sources} 取得障害の復旧待ち", flush=True)
            continue
        outages.pop(c, None)
        if row is TAKE_YS_PAUSED and ys_pause_is_final():
            # 区分の候補は YS だけで、この端末は当日中 YS を出品できない。待たずにこの区分をこの担当では諦める
            # （EMPTY は書かない。他の区分が残っていればそちらを続け、無ければ RELEASE で担当を解放する）
            listing_class.release_class_slot(conn, slot)
            ys_only.add(c)
            paused_until[c] = now + ACCOUNT_AVOID_SEC
            print(f"[YS_ROUTE] account={acct.account} {listing_class.LABEL[c]}の候補は YS だけで、"
                  f"この端末は当日 YS を止めています（他の端末に任せます）", flush=True)
            continue
        if row is TAKE_RAKUMA_PAUSED or row is TAKE_YS_PAUSED:
            listing_class.release_class_slot(conn, slot)
            paused_until[c] = now + RAKUMA_PAUSED_WAIT_SEC
            continue
        if row is None:
            # [区分の終了: EMPTY] この区分の担当レンジ(preset_group)に出品候補が無くなった（在庫枯渇）。
            # 当日はこの区分をもう出品しない（もう一方の区分は続ける）。翌日の開始時のリセットで再び確認する。
            listing_class.release_class_slot(conn, slot)
            if listing_class.set_class_close(conn, acct.account, c, "EMPTY"):
                print(f"[INFO] {acct.account} {listing_class.LABEL[c]}の在庫枯渇")
            closed_now = True
            continue
        ys_left = row.get("_ys_left")
        if ys_left is not None and ys_worker_mode() == "ys":
            # YS を処理できる端末: 担当の未達の区分の YS が全部尽きたら、YS のある他のアカウントへ移る
            # （_ys_left は取る前の件数。取った行が YS ならその分を引いた残り）
            ys_left = max(0, ys_left - (1 if row.get("vendor_name") == YS_VENDOR_NAME else 0))
            ys_note_left(acct.account, c, ys_left)
            ys_empty = state.setdefault("ys_empty", set())
            if ys_left > 0:
                ys_empty.discard(c)
            else:
                ys_empty.add(c)
            if row.get("vendor_name") != YS_VENDOR_NAME and all(oc in ys_empty for oc in open_classes):
                # 取り直さないアカウント（state["avoid"]。fetch_next_account_and_lock でも取らない）へは移らない
                # （YS 停止中に解放した担当が、日付が替わって YS を処理できるようになった後も期限まで残る。2026-12-16）
                others = ys_accounts_with_candidates(socket.gethostname().strip(),
                                                     exclude={acct.account} | set(state.get("avoid", ())))
                found = {a: n for a, n in (others or {}).items() if n > 0}
                if found:
                    release_vendor_item(conn, row["vendor_name"], row["vendor_item_id"])
                    listing_class.release_class_slot(conn, slot)
                    return "SWITCH", None, (f"担当の未達の区分の YS 候補が尽きたため、YS 候補のあるアカウント {found} へ移ります"
                                            f"（取った {row['vendor_name']} の {row['vendor_item_id']} は手放しました）")
        picks[c] = picks.get(c, 0) + 1
        return "ROW", row, slot

    reason = _release_reason()
    if reason:
        return "RELEASE", None, reason
    if closed_now:
        return "WAIT", None, 0  # 区分を終えたので、すぐに状態を読み直す
    waits = [paused_until[c] - now for c in open_classes if paused_until.get(c, 0) > now]
    if all(c in outages and paused_until.get(c, 0) > now for c in open_classes):
        return "WAIT", None, min(60, min(waits))
    return "WAIT", None, max(0, min([CLASS_SLOT_WAIT_SEC] + waits))


def main():
    # publish_ebay 全体のエントリポイント。
    # アカウントの終了理由は DONE（目標達成）/ EMPTY（在庫枯渇）/ LIMIT（eBay側の出品制限）の3種類。
    # DONE・EMPTYは当日の処理が本当に終わったことを意味するが、LIMITは「一時停止」であり、
    # publish_manager.py が出品枠を確保してclose_reasonをクリアすれば再開できる。
    # そのため「全アカウントの処理が終わった」と判断するのは、下の外側 while ループ内で
    # fetch_next_account_and_lock() が処理可能なアカウントを1件も返さず、かつ
    # LIMIT中（一時停止中）のアカウントも1件も残っていない時だけ。
    # LIMIT中のアカウントが残っている間は、プロセスを終了せず待機しながら再確認を続ける。
    # それまでは、1アカウントが終わるたびに次のアカウントを取得して処理を続ける
    # （＝1回のプロセス実行で複数アカウントを順番に処理し得る）。
    # --- 修正ポイント1: .env の場所を絶対パスで指定 ---
    from pathlib import Path
    _PROJECT_ROOT = Path("/opt/apps_nostock") 
    env_path = _PROJECT_ROOT / ".env"
    
    from dotenv import load_dotenv
    load_dotenv(dotenv_path=env_path, override=True)

    current_pc = socket.gethostname().strip()
    processing_by = get_processing_by()
    start_time = datetime.now()
    # 前回 DB に書けなかった出品確認不可の商品を、候補を取る前に出品不可にする（2026-11-25）
    apply_state_unknown_pending()

    # 監視による自己終了（30分監視・Playwright driver監視・Renderer異常）の理由とスタックを残す
    set_exit_report(EXIT_REPORT_PATH)
    
    # --- 修正ポイント2: .strip() で目に見えないゴミを削除 ---
    r2_endpoint    = os.getenv("R2_ENDPOINT", "").strip()
    r2_access_key  = os.getenv("R2_ACCESS_KEY_ID", "").strip()
    r2_secret_key = os.getenv("R2_SECRET_ACCESS_KEY", "").strip()
    r2_bucket_name = os.getenv("R2_BUCKET", "").strip()
    r2_public_base = os.getenv("R2_PUBLIC_BASE", "").strip()

    if r2_endpoint and r2_bucket_name and r2_endpoint.endswith("/" + r2_bucket_name):
        r2_endpoint = r2_endpoint.replace("/" + r2_bucket_name, "")

    from botocore.config import Config
    r2 = boto3.client(
        "s3",
        endpoint_url=r2_endpoint,
        aws_access_key_id=r2_access_key,
        aws_secret_access_key=r2_secret_key,
        region_name="auto",
        config=Config(signature_version='s3v4') 
    )

    R2_BUCKET = r2_bucket_name
    R2_PUBLIC_BASE = r2_public_base

    # ===== state machine =====
    image_mode = "NORMAL"
    image_error_count = 0
    cdn_mode_until = None
    cdn_cache = {}

    writes_since_commit = 0
    total_listings = 0
    MAX_LISTINGS = 10**9
    stop_all = False
    # LIMIT中のアカウントが残っている間、次の確認までどれくらい待つか（秒）。
    # publish_manager.py が出品枠を確保して close_reason をクリアするまでの
    # 待ち時間なので、数秒〜数十秒程度で十分（短すぎるとDBへの問い合わせが無駄に増える）。
    LIMIT_WAIT_SECONDS = 10
    conn = get_sql_server_connection()
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE #ys_publish_attempted (vendor_item_id NVARCHAR(200) COLLATE DATABASE_DEFAULT PRIMARY KEY)")
    conn.commit()
    summary_success = {}
    # この端末が取り直さないアカウントと期限（time.time()）。区分に YS しか残っておらず当日 YS を出品できずに解放した担当（2026-12-16）
    avoid_until = {}
    driver = None

    try:
        from selenium.webdriver.chrome.options import Options
        # タイトル置換ルール（mst.title_replace_rules）。2026-02-20 のループ書き換えで読み込みが抜け、
        # 11/3 まで1件も適用されていなかった（★・"Like new" 入りのタイトルがポリシーNGになっていた）。
        global TITLE_RULES
        TITLE_RULES = load_title_rules(conn)
        print(f"[INFO] タイトル置換ルール {len(TITLE_RULES)}件を読み込みました")
        presets = fetch_active_presets(conn)
        options = Options()
        options.add_argument("--headless=new")
        options.add_argument("--no-sandbox")
        options.add_argument("--disable-dev-shm-usage")

        # ★ Lazy Initialization: driver はここでは生成しない。
        # メルカリshops商品に遭遇した時だけ生成する（下の row ループ内）。

        # playwright_driver_monitor(): driver(node) が死んだら自己終了させる（詳細は関数のコメント）。
        # sync_playwright() より後に書くことで、with を抜ける時は監視停止 → driver 停止の順になる。
        with sync_playwright() as p, playwright_driver_monitor():

            # ===== 外側ループ: publish_ebay 全体の終了を決めるループ =====
            # アカウントの状態は DONE / EMPTY / LIMIT の3つ。
            #   DONE  : 当日の目標件数を達成 → 今日はもう処理しない（終了）
            #   EMPTY : 出品候補が無くなった → 今日はもう処理しない（終了）
            #   BLOCKED: eBayのポリシー違反による新規出品制限（25019。制限名・日数を問わない）→ 今日はもう処理しない（終了）
            #   LIMIT : eBay側の出品制限 → 「一時停止」であり終了ではない。
            #           publish_manager.py が古い出品を削除して出品枠を確保し、
            #           close_reason をクリアすれば、そのアカウントは再び取得できる。
            # そのため「今すぐ処理できるアカウントが無い」だけでは終了と判断せず、
            # LIMIT中（一時停止中）のアカウントが残っていないかも合わせて確認する。
            #
            # ここを抜ける = publish_ebay プロセス全体の終了。抜ける条件は2つだけ:
            #   ① fetch_next_account_and_lock() が None を返し、かつ
            #      LIMIT中のアカウントも1件も無い（下のif not acct内のelse）
            #   ② stop_all = True （MAX_LISTINGS到達。現状 10**9 なので実運用では事実上起こらない）
            while not stop_all:
                # ===== アカウント取得 =====
                # どちらかの区分が終了理由なし（NULL）かつ当日の出品数が目標未満のアカウントを1件確保する。
                # DONE/EMPTY/LIMIT/BLOCKEDいずれも区分の終了理由が非NULLになるため、
                # ここで None が返るのは「今すぐ処理できるアカウントが無い」状態。
                # 2026-12-16 端末ごとの YS の割当（account_route 参照）。順位・取り直さないアカウントの確認は
                # execute_pcs のロックの外（読み取りだけ）で行い、割当自体は従来の SQL（8台上限・未達の条件）で行う。
                route_mode, prefer, avoid = account_route(current_pc, avoid_until)
                acct = fetch_next_account_and_lock(conn, current_pc, prefer=prefer, avoid=avoid)
                print(f"[ACCT_ROUTE] pc={current_pc} mode={route_mode} "
                      f"YS候補のあるアカウントを優先={sorted(prefer) if prefer else 'なし（従来の順番）'} "
                      f"取り直さない={avoid or 'なし'} → 割当={acct.account if acct else 'なし'}", flush=True)

                if not acct:
                    # ===== LIMIT待機 =====
                    # 今すぐ処理できるアカウントは無いが、LIMIT（一時停止）中のアカウントが
                    # 残っているなら、publish_managerの対応で近いうちに復帰する可能性がある。
                    # ここで終了してしまうとLIMIT解除後に誰も出品を再開できなくなるため、
                    # 少し待ってからもう一度アカウント取得を試みる（プロセスは終了しない）。
                    if has_limit_accounts(conn):
                        print(f"[INFO] 今すぐ処理できるアカウントはありませんが、LIMIT中のアカウントが残っています。{LIMIT_WAIT_SECONDS}秒待って再確認します。")
                        time.sleep(LIMIT_WAIT_SECONDS)
                        continue

                    # ===== 終了判定 =====
                    # 処理できるアカウントが無く、かつLIMIT中のアカウントも1件も無い。
                    # これでようやく「全アカウントの処理が終わった」と言えるため、
                    # ここで初めてプロセス全体を終了させる。
                    print("[INFO] 実行可能なアカウントがなく、LIMIT中のアカウントもありません。終了します。"
                          + (f"（YS しか残っておらず当日 YS を出品できないため解放した担当: {avoid}。"
                             f"在庫切れにはしていないので YS は他の端末が出品します）" if avoid else ""))
                    break

                print(f"🚀 アカウント開始: {acct.account} (Target: 非Collectibles {acct.post_target} / "
                      f"Collectibles {acct.post_target_collectibles})")

                acct_policies_map = {}
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT fulfillment_policy_id, payment_policy_id, return_policy_id,
                               ys_lt10_policy_id
                        FROM mst.ebay_accounts WHERE account = ?
                    """, (acct.account,))
                    row = cur.fetchone()
                    if not row:
                        print(f"[ERROR] policy未設定のためスキップ: {acct.account}")
                        release_pc_and_close_account(conn, current_pc)
                        continue

                    acct_policies_map[acct.account] = {
                        "fulfillment_policy_id": str(row[0]),
                        "payment_policy_id": str(row[1]),
                        "return_policy_id": str(row[2]),
                        "ys_lt10_policy_id": row[3],
                        "merchant_location_key": "Default",
                    }

                acct_success = {acct.account: 0}
                acct_targets = {acct.account: (acct.post_target or 0) + (acct.post_target_collectibles or 0)}
                close_reason = None

                # ===== 内側ループ: 1アカウント分の処理ループ =====
                # ここを抜けても外側ループは終わらない（次のアカウントへ進むだけ）。
                # 抜ける理由は close_reason で区別する:
                #   "DONE"  : 目標達成（今日は終了）
                #   "EMPTY" : 出品候補が無い（今日は終了）
                #   "LIMIT" : eBay側の出品制限（一時停止。publish_managerが解除すれば再開）
                #   "BLOCKED": eBayのポリシー違反による新規出品制限（25019。今日は終了）
                #   （"NO_SPACE" は publish_manager が LIMIT 対応で終了できる出品が無かった時に書く。今日は終了）
                close_detail = None
                # 区分ごとの、ラクマの障害中で取り直しを待つ時刻（time.time()）
                paused_until = {}
                # 区分ごとの、このアカウントで候補を取った回数（Collectibles 優先の比を数える）
                class_picks = {}
                # このアカウントでの YS の状況（pick_next_item の state）と、担当を手放す理由（2026-12-16）
                ys_state = {"avoid": set(avoid)}
                route_reason = None
                while not stop_all:
                    # UNPUBLISHED再公開待ち（保留）の再処理。当日の目標達成（DONE）の判定より前に行う
                    retry_pending_orphan_republishes(conn, acct.account)

                    if image_mode == "CDN" and cdn_mode_until and datetime.now() > cdn_mode_until:
                        print("[IMG_ERR] CDN timeout reached. Resetting to NORMAL.")
                        image_mode = "NORMAL"
                        image_error_count = 0
                        cdn_mode_until = None

                    # Collectibles／非Collectibles のうち、まだ終わっていない区分から1件を取る（区分の DONE・EMPTY は中で書く）
                    kind, row, slot = pick_next_item(conn, acct, processing_by, paused_until, picks=class_picks,
                                                     state=ys_state)

                    # [担当の解放（区分は終了しない）] 2026-12-16。RELEASE: 未達の区分に YS しか残っておらず、
                    # この端末は当日 YS を出品できない → しばらくこのアカウントを取り直さない。
                    # SWITCH: YS を処理できる端末で担当の YS が尽き、他のアカウントに YS がある → YS のあるアカウントへ。
                    # どちらも EMPTY・DONE は書かない（他の端末はこのアカウントを続ける）。
                    if kind in ("RELEASE", "SWITCH"):
                        route_reason = f"{kind}: {slot}"
                        if kind == "RELEASE":
                            avoid_until[acct.account] = time.time() + ACCOUNT_AVOID_SEC
                        print(f"[ACCT_ROUTE] pc={current_pc} account={acct.account} {route_reason}", flush=True)
                        break

                    # [アカウント終了⓪: BLOCKED] 同じアカウントを処理中の別workerが新規出品制限を検知済み。
                    # 制限中は出品が全件失敗するため、このworkerも次の商品へ進まずに終える
                    # （記録済みのエラー内容は close_detail=None で残す）。
                    if kind == "BLOCKED":
                        close_reason = "BLOCKED"
                        print(f"⛔ {acct.account} は別workerが新規出品制限を検知済みのため終了します。")
                        break

                    # [アカウント終了①: 両区分の終了] 両区分とも DONE（当日の目標に到達）・EMPTY（在庫枯渇）・
                    # LIMIT（別workerが検知済み）のどれか。区分の終了理由は書き込み済みなので、ここでは書かない。
                    if kind == "FINISHED":
                        print(f"✅ {acct.account} 両区分の当日の出品を終えました。")
                        break

                    # 他workerの処理中で区分の枠が空いていない／ラクマの障害中。少し待って取り直す
                    if kind == "WAIT":
                        time.sleep(slot)
                        continue

                    print(f"[DEBUG] picked SKU={row['vendor_item_id']} price={row['price']} shipping_days={row['shipping_days']} 出品状況={row.get('出品状況')}", datetime.now().strftime("%H:%M:%S"))

                    sku = row["vendor_item_id"].strip()
                    vendor_name = row["vendor_name"]
                    item_url = (
                        f"https://mercari-shops.com/products/{sku}"
                        if vendor_name == "メルカリshops"
                        else f"https://item.fril.jp/{sku}"
                        if vendor_name == "ラクマ"
                        else yahoo.item_url(sku)
                        if vendor_name == yahoo.VENDOR_NAME
                        else ys_item_url(sku)
                        if vendor_name == YS_VENDOR_NAME
                        else f"https://jp.mercari.com/item/{sku}"
                    )

                    print(f"[DEBUG] url={item_url}", datetime.now().strftime("%H:%M:%S"))

                    # ===== Selenium driver の遅延生成（メルカリshopsの時だけ） =====
                    if driver is None and vendor_name == "メルカリshops" and row["fetch_method"] == sm.SELENIUM_PW:
                        driver = webdriver.Chrome(options=options)
                        print("[Selenium] driver created for Mercari Shops")

                    browser = None
                    context = None
                    page = None

                    # 1商品の処理が ITEM_WATCHDOG_TIMEOUT_SEC 以内に終わらなければ自己終了する。
                    # Playwright/Selenium の同期呼び出しが例外も出さず戻らなくなった場合の最後の備え。
                    # 下の finally の最後で解除する（意図した待機である LIMIT待ち等は対象外）。
                    set_exit_context(
                        account=acct.account, sku=sku, vendor_name=vendor_name,
                        item_started_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    )
                    item_watchdog = start_watchdog(
                        ITEM_WATCHDOG_TIMEOUT_SEC,
                        f"1商品の処理が{ITEM_WATCHDOG_TIMEOUT_SEC}秒以内に終わりませんでした SKU={sku}",
                    )

                    try:
                        browser = p.chromium.launch(headless=True)
                        context = browser.new_context(user_agent="...")
                        page = context.new_page()
                        page.add_init_script("""
                        (function() {
                            const origOpen = XMLHttpRequest.prototype.open;
                            const origSend = XMLHttpRequest.prototype.send;

                            XMLHttpRequest.prototype.open = function(method, url) {
                                this._url = url;
                                return origOpen.apply(this, arguments);
                            };

                            XMLHttpRequest.prototype.send = function() {
                                window.__MERCARI_DATA__ = null; 
                                this.addEventListener('load', function() {
                                    try {
                                        if (this._url && this._url.includes('api.mercari.jp/items/get')) {
                                            const json = JSON.parse(this.responseText);
                                            window.__MERCARI_DATA__ = json;
                                        }
                                    } catch (e) {}
                                });
                                return origSend.apply(this, arguments);
                            };
                        })();
                        """)
                        page.set_default_timeout(30000)

                        page.route(
                            "**/*",
                            lambda route: route.abort()
                            if route.request.resource_type in ["image", "media", "font"]
                            else route.continue_()
                        )

                        method = row["fetch_method"]
                        with sm.attempt(vendor_name, sm.DETAIL, method):
                            sm.note()
                            heavy, _, writes_since_commit, _, _ = heavy_check_detail(
                                conn, page, item_url, sku, row["preset"], vendor_name, row["mode"],
                                row["default_brand_en"], row["category_id_ebay"], row["department"], row["type_ebay"],row["category_group"],
                                {}, writes_since_commit, row["low_jpy_target"], row["high_jpy_target"],driver,row["item_condition_id"],
                                account=acct.account, fetch_method=row["fetch_method"],
                            )

                        if heavy:
                            print(f"[STEP] 確認OK → eBay登録開始 account={acct.account} SKU={sku}")
                            (
                                acct_targets, acct_success, total_listings, stop_all, writes_since_commit,
                                _, image_mode, image_error_count, cdn_mode_until, listing_limit_hit,
                            ) = post_to_ebay(
                                conn=conn, p=None, acct=acct.account, heavy=heavy,
                                acct_targets=acct_targets, acct_success=acct_success,
                                acct_policies_map=acct_policies_map,
                                total_listings=total_listings, MAX_LISTINGS=MAX_LISTINGS,
                                stop_all=stop_all, writes_since_commit=writes_since_commit,
                                BATCH_COMMIT=BATCH_COMMIT, image_mode=image_mode,
                                image_error_count=image_error_count, cdn_mode_until=cdn_mode_until,
                                r2=r2, r2_bucket=r2_bucket_name, r2_public_base=r2_public_base,
                                cdn_cache=cdn_cache, now_dt=datetime.now(),preset=row["preset"],
                                is_collectibles=row.get("is_collectibles"),
                            )
                            if stop_all:
                                # [publish_ebay 全体の終了①つづき] MAX_LISTINGS到達を検知。
                                # このアカウントの内側ループだけでなく、外側の
                                # `while not stop_all` も条件を満たさなくなるため
                                # プロセス全体がこのあと終了する。
                                break

                            # [アカウント終了③] eBayのListingLimitErrorが実際に発生した場合だけ
                            # close_reason="LIMIT" にする。
                            # acct_targets（残り投稿件数のカウントダウン）とLIMIT判定は完全に分離した。
                            # 目標件数ちょうどまで投稿できた場合はacct_targetsが0になるだけで
                            # listing_limit_hitはFalseのままなので、ここには来ない
                            # （その場合は次のループ先頭の pick_next_item が区分を DONE にして正常終了する）。
                            if listing_limit_hit:
                                print(f"🚫 {acct.account} APIリミットを検知しました。")
                                close_reason = "LIMIT"
                                break

                        if writes_since_commit > 0:
                            conn.commit()

                    except AccountListingBlockedError as e:
                        # [アカウント終了④] eBayの新規出品制限（25019。制限名・日数を問わない）。
                        # 制限中はこのアカウントの出品が全件失敗するため、当日の処理を終える
                        # → close_reason="BLOCKED"。LIMITと違い publish_manager は出品枠確保をせず、
                        # 完了判定では終了扱い。翌日は publish_manager 起動時のリセットで再判定される。
                        close_reason = "BLOCKED"
                        close_detail = _truncate_for_db(
                            f"{datetime.now():%Y-%m-%d %H:%M:%S} errorId={e.code} {e.block_name} "
                            f"SKU={sku} pc={current_pc}: {e.detail}",
                            1000,
                        )
                        print(f"⛔ {acct.account} eBayの新規出品制限を検知しました。当日の出品を終了します。 {close_detail}")
                        break

                    except SeleniumDriverDeadError as e:
                        # chromedriver が死んでいた（heavy_check_detail がこの商品を解析失敗として記録済み）。
                        # 死んだ driver を捨て、次のメルカリshops の商品で作り直す（遅延生成と同じ経路）。
                        print(f"[Selenium] chromedriver に接続できません（接続拒否）→ driver を作り直して続けます "
                              f"account={acct.account} SKU={sku}: {str(e)[:200]}", flush=True)
                        try:
                            driver.quit()
                        except Exception as quit_err:
                            print(f"[Selenium] 死んだ driver の quit() は失敗しました（想定内）: {quit_err!r}", flush=True)
                        driver = None

                    except FatalRendererError:
                        # [publish_ebay 全体の終了③] ブラウザ(renderer)側の致命的クラッシュ。
                        # 個別アカウント終了ではなく、プロセスそのものを即座に異常終了させる
                        # （exit code 1。sys.exit(10)の正常終了とは区別されるコード）。
                        #
                        # あえて sys.exit(1) を使わない: sys.exit は SystemExit を発生させ、
                        # このtryを囲むfinally（page/context/browser.close(), driver.quit()等）
                        # を通過してからプロセスが終了する。しかしこの経路に来る時点で
                        # Chrome/ChromeDriverは応答不能になっている可能性が高く、それらの
                        # close()/quit()が壊れたRendererとの同期通信でハングし、プロセスが
                        # 終了できなくなることが実際に確認されている
                        # （publish_ebay_loop.shの15秒後リスタートに制御が戻らない）。
                        # os._exit(1) はfinallyを一切実行せずOSレベルで即座にプロセスを終える
                        # ため、この異常経路に限りcleanup処理への依存を断ち切る。
                        # quit() の代わりに、このプロセスが起動した子孫（chromedriver・Chrome・
                        # Playwright driver）だけを kill してから終える（以前は残り続けていた）。
                        print("[FATAL] Renderer crash → exit 1", flush=True)
                        kill_own_descendants_and_exit(f"Renderer異常 account={acct.account} SKU={sku}", 1)

                    except Exception as e:
                        if is_fatal_renderer_error(e):
                            # heavy_check_detail 以外（ブラウザ起動・post_to_ebay 等）で出た致命エラー。
                            # 上の FatalRendererError と同じ理由で、finally の close() に進まず即終了する
                            # （Playwright driver 死亡後の close() は永久に空回りする）。
                            print(f"[FATAL] SKU={sku} 致命エラー: {e!r} → exit 1", flush=True)
                            kill_own_descendants_and_exit(f"致命エラー account={acct.account} SKU={sku}: {e!r}", 1)
                        print(f" [ERROR] SKU={sku} 処理中に例外発生: {e}")
                        print(traceback.format_exc().rstrip())

                    finally:
                        try:
                            if page:
                                page.close()
                        except:
                            pass

                        try:
                            if context:
                                context.close()
                        except:
                            pass

                        try:
                            if browser:
                                browser.close()
                        except:
                            pass

                        item_watchdog.cancel()
                        set_exit_context(account=acct.account, sku=None)
                        # 区分の処理枠を返す（出品成功の記録は枠を持ったまま確定済み）
                        try:
                            listing_class.release_class_slot(conn, slot)
                        except Exception as e:
                            print(f"[SLOT] 処理枠の解放に失敗（この接続が持ち続けるだけで、目標は超えない）: {e!r}")

                # このアカウントの処理はここで終わり（close_reason: DONE/EMPTY/LIMIT/BLOCKEDのいずれか）。
                # release_pc_and_close_account が close_reason を書き込む。
                # DONE/EMPTY/BLOCKEDは今日はもう再取得されない。LIMITも同様にclose_reasonが立つが、
                # 「終了」ではなく「一時停止」であり、publish_manager.py が出品枠を確保して
                # close_reason をクリアすれば、このアカウントは再び取得できるようになる。
                # 外側 while はここでは終わらず、次のアカウントを取りに戻る。
                release_pc_and_close_account(conn, current_pc, acct.account, close_reason, close_detail)
                summary_success[acct.account] = summary_success.get(acct.account, 0) + acct_success.get(acct.account, 0)
                print(f"🏁 アカウント終了: {acct.account} (Reason: {close_reason or route_reason or '区分ごとに記録'})")


        # [publish_ebay 全体の終了②] 外側 while を抜けた＝
        #   ・処理可能なアカウントが無く、かつLIMIT中のアカウントも1件も無い（通常はこちら）
        #   ・または stop_all=True（MAX_LISTINGS到達）
        # のどちらか。LIMIT中のアカウントが残っている間はここに来ない
        # （while内でsleepして待機し続ける）。ここに来て初めて
        # 「全アカウントの処理が終わった」ことになり、プロセス自体が終了する（sys.exit(10)）。
        print(f"[EXIT] 処理完了（合計出品数: {total_listings}）")
        sys.exit(10)

    finally:
        # 正常終了(sys.exit(10))・異常終了(sys.exit(1)含む例外)いずれの経路でも、
        # このプロセスが握っていたPCスロット(mst.execute_pcs)は必ず解放する後片付け。
        try:
            release_pc_and_close_account(conn, current_pc)
        except:
            pass
        if driver is None:
            print("[Selenium] driver was not required in this run")
        if driver:
            driver.quit()
        conn.close()

# =====================================================================
# 1商品の手動出品（2026-12-07。YS の試験: 川島 × turuya783_316792 の1件だけをユーザーが承認）
#   python -m apps.publish.publish_ebay --one-sku <SKU> --account <アカウント>
#       [--image-rights-ref "<画像の利用権を確認した根拠>"] [--execute]
# 通常の出品（引数なし）とは別の入口。候補関数（YS は出さない）・アカウントの確保（execute_pcs）・区分の処理枠を
# 使わず、指定の1商品だけを heavy_check_detail → post_to_ebay の通常の判定・出品で処理する。
#   --execute なし            : 確認だけ（翻訳・判定まで。eBay の SKU の offer の照会はするが出品しない）
#   --image-rights-ref なし   : eBay に出品しない（画像の利用権を確認できる入力が無い）
# 出品の直前に、そのアカウントの eBay の SKU の offer を照会し、出品済み（PUBLISHED）なら出品しない（重複防止）。
# =====================================================================
ONE_SKU_VENDORS = (YS_VENDOR_NAME,)


def _one_sku_row(conn, sql, *params):
    with conn.cursor() as cur:
        cur.execute(sql, *params)
        r = cur.fetchone()
        return dict(zip([c[0] for c in cur.description], r)) if r else None


def publish_one_sku(account: str, sku: str, image_rights_ref: Optional[str] = None, execute: bool = False,
                    expect_price_jpy: Optional[int] = None, expect_usd: Optional[str] = None) -> int:
    """戻り値: 0=完了（確認だけ・出品成功）、2=出品しない判定・前提の不一致、3=画像の利用権の入力なし、4=eBay側と不整合"""
    from apps.adapters import ebay_api

    if len(sku) > ys.MAX_SKU_LENGTH:
        print(f"[ONE_SKU][STOP] YS 商品ID{ys.MAX_SKU_LENGTH}文字超: {sku}")
        return 2
    processing_by = f"{get_processing_by()}-one-sku"
    conn = get_sql_server_connection()
    locked = False
    try:
        global TITLE_RULES
        TITLE_RULES = load_title_rules(conn)

        acct = _one_sku_row(conn, """
            SELECT account, preset_group, close_reason, close_reason_collectibles,
                   fulfillment_policy_id, payment_policy_id, return_policy_id,
                   ys_lt10_policy_id
              FROM mst.ebay_accounts WHERE account = ?""", account)
        if not acct:
            print(f"[ONE_SKU][STOP] mst.ebay_accounts に {account} がない")
            return 2
        if "BLOCKED" in (acct["close_reason"], acct["close_reason_collectibles"]):
            print(f"[ONE_SKU][STOP] {account} は新規出品制限（BLOCKED）中")
            return 2

        v = _one_sku_row(conn, """
            SELECT vendor_name, vendor_item_id, preset, price, item_condition_id, status, processing_at,
                   ISNULL(出品不可flg, 0) AS ng_flg, 出品状況 AS listing_head
              FROM trx.vendor_item WHERE vendor_item_id = ? AND vendor_name IN ({})""".format(
            ",".join("?" for _ in ONE_SKU_VENDORS)), sku, *ONE_SKU_VENDORS)
        if not v:
            print(f"[ONE_SKU][STOP] trx.vendor_item に {sku}（{'/'.join(ONE_SKU_VENDORS)}）がない")
            return 2
        vendor_name = v["vendor_name"]
        if ((v["item_condition_id"] or 0) > YS_CONDITION_OK_MAX
                or (vendor_name == YS_VENDOR_NAME and v["item_condition_id"] not in (2, 3, 4))):
            print(f"[ONE_SKU][STOP] 商品状態が対象外 item_condition_id={v['item_condition_id']}")
            return 2
        if v["status"] not in (None, "販売中") or v["ng_flg"] or v["processing_at"] is not None:
            print(f"[ONE_SKU][STOP] 出品できる状態でない status={v['status']} 出品不可flg={v['ng_flg']} "
                  f"processing_at={v['processing_at']} 出品状況={v['listing_head']}")
            return 2
        listed = _one_sku_row(conn, """
            SELECT TOP 1 account, listing_id FROM trx.listings
             WHERE vendor_name = ? AND vendor_item_id = ? AND is_deleted = 0""", vendor_name, sku)
        if listed:
            print(f"[ONE_SKU][STOP] 出品済み account={listed['account']} listing_id={listed['listing_id']}")
            return 2

        lk = _one_sku_row(conn, f"""
            SELECT pl.preset, pl.mode, pl.default_brand_en, pl.category_id_ebay, pl.department, pl.type_ebay,
                   pl.category_group, vd.vendor_code, r.low_jpy_target, r.high_jpy_target,
                   (SELECT CAST(MAX(CAST(pc.is_collectibles AS int)) AS bit) FROM mst.presets_categories pc
                     WHERE pc.category_id = pl.category_id AND pc.vendor_group = vd.vendor_group) AS is_collectibles
              FROM mst.presets_lookup pl
              JOIN mst.vendors vd ON vd.vendor_name = pl.vendor_name
              JOIN mst.presets_price_ranges r
                ON r.preset_group = ? AND r.category_group = pl.category_group
               AND r.vendor_code = vd.vendor_code AND r.delete_flag = 0
             WHERE pl.preset = ? AND pl.vendor_name = ?
               AND (vd.vendor_code <> 'YS' OR {_YS_CURRENT_PRESET_SQL})""", acct["preset_group"], v["preset"], vendor_name)
        if not lk:
            print(f"[ONE_SKU][STOP] {account} の担当（presets_lookup・presets_price_ranges）に preset={v['preset']} がない")
            return 2

        with conn.cursor() as cur:
            cur.execute("""
                UPDATE trx.vendor_item SET processing_at = SYSDATETIME(), processing_by = ?
                 WHERE vendor_name = ? AND vendor_item_id = ? AND processing_at IS NULL""",
                        processing_by, vendor_name, sku)
            locked = cur.rowcount == 1
        conn.commit()
        if not locked:
            print("[ONE_SKU][STOP] 他の処理が確保中")
            return 2

        item_url = ys_item_url(sku)
        print(f"[ONE_SKU] account={account} SKU={sku} vendor={vendor_name} preset={lk['preset']} url={item_url}")
        heavy, _, writes, _, _ = heavy_check_detail(
            conn, None, item_url, sku, lk["preset"], vendor_name, lk["mode"],
            lk["default_brand_en"], lk["category_id_ebay"], lk["department"], lk["type_ebay"], lk["category_group"],
            {}, 0, lk["low_jpy_target"], lk["high_jpy_target"], None, v["item_condition_id"], account=account,
        )
        conn.commit()
        if not heavy:
            st = _one_sku_row(conn, "SELECT status, 出品状況 AS h, 出品状況詳細 AS d FROM trx.vendor_item "
                                    "WHERE vendor_name = ? AND vendor_item_id = ?", vendor_name, sku)
            print(f"[ONE_SKU][STOP] 出品しない判定 status={st['status']} 出品状況={st['h']} 詳細={st['d']}")
            return 2

        rec = heavy["rec"]
        print("[ONE_SKU] ===== 出品前の確認 =====")
        print(f"  在庫        : quantity={rec.get('ys_stock_quantity')} shippingType={rec.get('ys_shipping_type')} "
              f"isBackOrder={rec.get('ys_back_order')} inventoryMessage={rec.get('ys_inventory_message')!r}")
        print(f"  状態        : {rec.get('ys_used_condition')} → item_condition_id={rec.get('item_condition_id')}")
        print(f"  送料        : {rec.get('ys_postage')} 無料={rec.get('ys_postage_free')}")
        print(f"  納期        : {rec.get('shipping_days')}（{rec.get('ys_lead_days')}日）")
        print(f"  カテゴリー  : eBay {heavy['category_id_ebay']} Department={heavy['department']} "
              f"Type={heavy['type_ebay']} YSジャンル={rec.get('ys_genre_ids')}")
        print(f"  ブランド    : {heavy['default_brand_en']}（ページ: {rec.get('ys_brand_names')}）")
        print(f"  価格        : 仕入 {rec.get('price')}円（担当 {lk['low_jpy_target']}〜{lk['high_jpy_target']}） "
              f"→ StartPrice ${heavy['start_price_usd']}（{lk['mode']}）")
        print(f"  画像        : {len(rec.get('images') or [])}枚 利用権の根拠={image_rights_ref!r}")
        print(f"  タイトル    : {rec.get('title_en')}")
        print(f"  説明文      : {(rec.get('description_en') or '')[:600]!r}")

        token = ebay_api.get_access_token_new(account)
        offers = ebay_api._inventory_list_offers_by_sku(token, sku) if token else None
        if offers is None:
            print("[ONE_SKU][STOP] eBay の SKU の offer を照会できない（出品しない）")
            return 4
        print(f"  eBay offer  : {[(o.get('offerId'), o.get('status'), (o.get('listing') or {}).get('listingId')) for o in offers]}")
        if any(o.get("status") == "PUBLISHED" or (o.get("listing") or {}).get("listingId") for o in offers):
            print("[ONE_SKU][STOP] eBay に出品済みの offer がある（DB に未登録。重複になるので出品しない）")
            return 4

        if expect_price_jpy is not None and rec.get("price") != expect_price_jpy:
            print(f"[ONE_SKU][STOP] 仕入価格が承認時と違う {rec.get('price')} != {expect_price_jpy}（出品しない）")
            return 2
        if expect_usd is not None and Decimal(str(heavy["start_price_usd"])) != Decimal(expect_usd):
            print(f"[ONE_SKU][STOP] StartPrice が承認時と違う {heavy['start_price_usd']} != {expect_usd}（出品しない）")
            return 2
        if not (rec.get("ys_shipping_type") == "InStock" and not rec.get("ys_back_order")
                and (rec.get("ys_stock_quantity") or 0) >= 1):
            print("[ONE_SKU][STOP] 構造化された在庫の値が在庫ありでない（出品しない）")
            return 2
        if not (image_rights_ref or "").strip():
            print("[ONE_SKU][STOP] 画像の利用権を確認できる入力（--image-rights-ref）が無いため eBay に出品しない")
            return 3
        if not execute:
            print("[ONE_SKU][DRY-RUN] --execute なし。ここで終了（出品しない）")
            return 0

        print(f"[ONE_SKU] eBay 登録開始 account={account} SKU={sku} 画像の利用権の根拠={image_rights_ref!r}")
        policies = {
            account: {
                "fulfillment_policy_id": str(acct["fulfillment_policy_id"]),
                "ys_lt10_policy_id": acct["ys_lt10_policy_id"],
                "payment_policy_id": str(acct["payment_policy_id"]),
                "return_policy_id": str(acct["return_policy_id"]),
                "merchant_location_key": "Default",
            }
        }
        res = post_to_ebay(
            conn=conn, p=None, acct=account, heavy=heavy,
            acct_targets={account: 1}, acct_success={account: 0}, acct_policies_map=policies,
            total_listings=0, MAX_LISTINGS=1, stop_all=False, writes_since_commit=writes,
            BATCH_COMMIT=BATCH_COMMIT, image_mode="NORMAL", image_error_count=0, cdn_mode_until=None,
            r2=None, r2_bucket="", r2_public_base="", cdn_cache={}, now_dt=datetime.now(),
            preset=lk["preset"], is_collectibles=lk["is_collectibles"],
        )
        conn.commit()
        if res[1].get(account):
            done = _one_sku_row(conn, "SELECT listing_id, start_price FROM trx.listings WHERE vendor_name = ? "
                                      "AND vendor_item_id = ? AND account = ? AND is_deleted = 0",
                                vendor_name, sku, account)
            print(f"[ONE_SKU][LISTED] account={account} SKU={sku} listing_id={done and done['listing_id']} "
                  f"price=${done and done['start_price']} url=https://www.ebay.com/itm/{done and done['listing_id']}")
            return 0
        st = _one_sku_row(conn, "SELECT 出品状況 AS h, 出品状況詳細 AS d FROM trx.vendor_item "
                                "WHERE vendor_name = ? AND vendor_item_id = ?", vendor_name, sku)
        print(f"[ONE_SKU][FAILED] 出品状況={st['h']} 詳細={st['d']}（再試行の前に eBay の offer を照会すること）")
        return 4
    except AccountListingBlockedError as e:
        print(f"[ONE_SKU][STOP] {account} の新規出品制限を検知 errorId={e.code} {e.block_name}: {e.detail}")
        return 4
    finally:
        if locked:
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE trx.vendor_item SET processing_at = NULL, processing_by = NULL
                         WHERE vendor_item_id = ? AND processing_by = ?""", sku, processing_by)
                conn.commit()
            except Exception as e:
                print(f"[ONE_SKU][WARN] 確保の解除に失敗（翌日 3:00 のロック解除で外れる）: {e!r}")
        conn.close()


def one_sku_main(argv) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="指定の1商品だけを指定のアカウントで出品する（YS の試験用）")
    ap.add_argument("--one-sku", required=True, help="trx.vendor_item.vendor_item_id")
    ap.add_argument("--account", required=True, help="mst.ebay_accounts.account")
    ap.add_argument("--image-rights-ref", help="画像の利用権を確認した根拠（無ければ eBay に出品しない）")
    ap.add_argument("--execute", action="store_true", help="eBay に出品する（無ければ確認だけ）")
    ap.add_argument("--expect-price-jpy", type=int, help="承認時の仕入価格（円）。違えば出品しない")
    ap.add_argument("--expect-usd", help="承認時の StartPrice（USD）。違えば出品しない")
    a = ap.parse_args(argv)
    return publish_one_sku(a.account, a.one_sku.strip(), a.image_rights_ref, a.execute,
                           a.expect_price_jpy, a.expect_usd)


class _TeeStream:
    """
    画面への出力はそのまま流し、同じ内容をファイルにも書く（os._exit 直前の行も残るよう行単位で書き出す）。
    ファイル側だけ各行の先頭に時刻を付ける（後から工程ごとの所要時間を追えるようにするため）。
    stdout と stderr は同じファイルに書くので、行頭かどうかはファイル単位で共有する。
    """

    _at_line_start = {}

    def __init__(self, stream, log_file):
        self._stream = stream
        self._log_file = log_file
        _TeeStream._at_line_start.setdefault(id(log_file), True)

    def write(self, s):
        n = self._stream.write(s)
        key = id(self._log_file)
        stamp = datetime.now().strftime("%H:%M:%S ")
        out = []
        for part in s.splitlines(keepends=True):
            if _TeeStream._at_line_start[key]:
                out.append(stamp)
            out.append(part)
            _TeeStream._at_line_start[key] = part.endswith("\n")
        self._log_file.write("".join(out))
        return n

    def flush(self):
        self._stream.flush()
        self._log_file.flush()

    def __getattr__(self, name):
        return getattr(self._stream, name)


def tee_console_to_file(path) -> None:
    log_file = open(path, "a", encoding="utf-8", errors="replace", buffering=1)
    log_file.write(f"===== {datetime.now():%Y-%m-%d %H:%M:%S} publish_ebay 開始 host={socket.gethostname()} pid={os.getpid()}\n")
    sys.stdout = _TeeStream(sys.stdout, log_file)
    sys.stderr = _TeeStream(sys.stderr, log_file)


if __name__ == "__main__":
    if "--one-sku" in sys.argv[1:]:
        # 1商品の手動出品（publish_one_sku）。通常の起動（引数なし）はこの下の従来どおり
        sys.exit(one_sku_main(sys.argv[1:]))
    if os.environ.get(CONSOLE_LOG_PATH_ENV):
        tee_console_to_file(os.environ[CONSOLE_LOG_PATH_ENV])
    print("--- Python Program Started ver ready対応  ---")
    try:
        main()
    except Exception as e:
        print(f"[UNHANDLED ERROR] {e}")
        print(traceback.format_exc().rstrip())
        sys.exit(1)