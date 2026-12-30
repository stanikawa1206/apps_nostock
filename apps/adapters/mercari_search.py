# -*- coding: utf-8 -*-
"""
ebay_common.py — 概要と関数一覧（公開関数のみ）
============================================================

■ 概要（端的に）
- Mercari の検索ページを自動で巡回し、商品IDや商品カード情報を取得する共通処理をまとめたモジュール。
- eBay向けツール群で「仕入れ候補収集」や「在庫チェック」に共通利用される。
- 検索URL生成、ページ送り、スクロール、ID抽出、在庫プレセット読込を一括サポート。

■ 関数一覧（補助関数は除外）
- page_url(base_search_url:str, page_idx_zero:int) -> str  
  検索ページのURLを page_token 付きで生成。例: page_token=v1:{idx}。

- has_no_results_banner(driver) -> bool  
  検索結果がゼロのとき（「該当する商品がありません」バナー）を検出。

- ensure_get(driver, url:str, max_retries:int=3, soft_stop:bool=True) -> WebDriver  
  get() 失敗時にリトライする安全版 driver.get()。Timeout時は window.stop() で中断フォールバック。

- extract_item_id(href:str) -> str|None  
  href 文字列から商品IDを抽出。  
  対応形式：`/item/m12345678`（個人）と `/shops/product/123456789`（Shops）。

- make_search_url(vendor_name:str, brand_id:int, category_id:int, status:str, extra:str="") -> str  
  ブランドID・カテゴリID・状態などから Mercari 検索URLを構築。  
  vendor_name が「メルカリshops」なら item_types=beyond を付与。

- fetch_active_presets(conn) -> List[Dict]  
  mst.presets から is_active=1 の行を読み出す。  
  戻り値：[{preset, vendor_name, brand_id, category_id}, …]

■ 想定用途
- 「keepa_finder → Mercari検索 → 在庫確認 → eBay出品」の共通ルートで利用。
- 他のモジュール（publish_ebay_from_keepa.pyなど）からインポートして使う。

============================================================
"""


from __future__ import annotations
import time, random, re
from urllib.parse import quote
from typing import Iterable, Iterator, Literal, Tuple, List
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import TimeoutException, NoSuchElementException, WebDriverException
from apps.common.utils import (
    USD_JPY_RATE, PROFIT_RATE, EBAY_FEE_RATE,
    DOMESTIC_SHIPPING_JPY, INTL_SHIPPING_JPY, DUTY_RATE,compute_cost_range_jpy_from_usd_range
)
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional, Tuple

# ---- 既存の共通ツールを使う前提 ----
from apps.adapters.mercari_scraper import scroll_until_stagnant_collect_items

Mode = Literal["ids", "cards"]

def page_url(base_search_url: str, page_idx_zero: int) -> str:
    # Mercariの page_token=v1:{idx} 仕様
    return f"{base_search_url}&page_token={quote(f'v1:{page_idx_zero}', safe='')}"

def has_no_results_banner(driver) -> bool:
    # publish版/active版 両方をカバー（CSSと全文検索のフォールバック）
    try:
        el = driver.find_element(By.CSS_SELECTOR, "div[data-testid='no-result-banner']")
        if el.is_displayed():
            return True
    except Exception:
        pass
    try:
        txt = driver.execute_script("return document.body ? document.body.innerText : ''") or ""
        return ("該当する商品が" in txt) or ("出品された商品がありません" in txt)
    except Exception:
        return False

def ensure_get(driver, url: str, max_retries: int = 3, soft_stop: bool = True):
    err = None
    for attempt in range(1, max_retries + 1):
        try:
            driver.get(url)
            return driver
        except TimeoutException as e:
            if soft_stop:
                try:
                    driver.execute_script("window.stop();")
                    return driver
                except Exception:
                    pass
            err = e
        except WebDriverException as e:
            if any(s in str(e) for s in [
                "Timed out receiving message from renderer",
                "disconnected:",
                "cannot determine loading status",
                "chrome not reachable",
            ]):
                err = e
            else:
                raise
        except Exception as e:
            err = e
        # 再起動（呼び出し側で build_driver を持つケースがあるため単純リトライのみ）
        time.sleep(0.6 * attempt + random.uniform(0, 0.4))
    raise RuntimeError(f"ensure_get(): failed → {url} last_error={repr(err)}")

# ---- ID抽出の共通化（shops/personal両対応）----
_HREF_ID_PATTERNS = [
    re.compile(r"/item/(?P<iid>[a-z0-9]+)", re.IGNORECASE),            # 個人: /item/m123456...
    re.compile(r"/shops?/products?/(?P<iid>[0-9]+)", re.IGNORECASE),   # Shops: /shops/products/123456789
    re.compile(r"/p/(?P<iid>[a-z0-9]+)", re.IGNORECASE),
]

def extract_item_id(href: str) -> str | None:
    href = (href or "").strip().lower()
    for pat in _HREF_ID_PATTERNS:
        m = pat.search(href)
        if m:
            return m.group("iid")
    return None

# ebay_common.py
# -*- coding: utf-8 -*-
from typing import List, Dict

MERCARI_BASE_URL = (
    "https://jp.mercari.com/search?"   
    # ブランド・カテゴリ共通の検索ベース（brand_id, category_id は後付け）
    "d664efe3-ae5a-4824-b729-e789bf93aba9=B38F1DC9286E0B80812D9B19DB14298C1FF1116CA8332D9EE9061026635C9088"  # 出品形式：定額販売（固定価格）
    "&item_condition_id=1%2C2%2C3%2C4"           # 商品状態：新品・未使用に近い・目立った傷なし
    "&shipping_payer_id=2"                  # 送料負担：出品者（送料込み）
    "&sort=created_time&order=desc"         # 並び順：新着順（降順）
)
RAKUMA_BASE_URL = (
    "https://fril.jp/s?"
    "statuses=5,4,6"
    "&carriage=1"
    "&order=desc"
)

ITEM_TYPES = {
    "メルカリshops": "&item_types=beyond",
    "メルカリ":      "&item_types=mercari",
}

def make_search_url(*,
                    vendor_name: str,
                    brand_id: int,
                    category_id: int,
                    status: str,
                    mode: str = "GA",
                    low_usd_target: float = None,
                    high_usd_target: float = None,
                    extra: str = "") -> str:

    item_types = ITEM_TYPES.get(vendor_name, "")
    brand = f"&brand_id={int(brand_id)}" if brand_id else ""
    cat   = f"&category_id={int(category_id)}" if category_id else ""
    st    = f"&status={status}" if status else ""

    # === 円レンジの計算 ===
    min_cost, max_cost = compute_cost_range_jpy_from_usd_range(
        mode=mode,
        low_usd_target=float(low_usd_target),
        high_usd_target=float(high_usd_target),
    )

    # ★★★ デバッグ出力（重要） ★★★
    #print(
    #    f"[make_search_url DBG] vendor={vendor_name} preset_mode={mode} "
    #    f"USD={low_usd_target}〜{high_usd_target} → "
    #    f"JPY(min,max)=({min_cost}, {max_cost})"
    #)

    # === URL パラメータ ===
    price_q = ""
    if vendor_name == "ラクマ":

        if min_cost is not None:
            price_q += f"&min={min_cost}"

        if max_cost is not None:
            price_q += f"&max={max_cost}"

    else:

        if min_cost is not None:
            price_q += f"&price_min={min_cost}"

        if max_cost is not None:
            price_q += f"&price_max={max_cost}"



    if min_cost is not None:
        price_q += f"&price_min={min_cost}"
    if max_cost is not None:
        price_q += f"&price_max={max_cost}"

    if vendor_name == "ラクマ":

        transaction = "selling"

        if status == "sold":
            transaction = "soldout"

        return (
            f"{RAKUMA_BASE_URL}"
            f"{brand}"
            f"{cat}"
            f"&transaction={transaction}"
            f"{price_q}"
            f"{extra}"
        )

    return f"{MERCARI_BASE_URL}{brand}{cat}{st}{item_types}{price_q}{extra}"

def fetch_scrape_presets(conn) -> List[Dict]:
    """
    在庫取得（fetch_active / fetch_sold）のジョブを積む preset。
    mst.vendors.is_scrape_stopped = 1 の仕入先は積まない（2026-11-11 Yahoo!フリマの段階導入のため。
    出品中の商品の在庫確認は check_remaining が個別に行う）。
    """
    with conn.cursor() as cur:
        # 全台休止中のラクマを積むと、大量のretry_waitが他の仕入先の工程を止める。
        from apps.inventory.rakuma_guard import KEY
        from apps.inventory import rakuma_lane as lane
        cur.execute(f"""SELECT vendor_name FROM mst.vendors WHERE is_scrape_stopped = 1
                       UNION ALL SELECT N'ラクマ' WHERE {lane.ENABLED}
                       UNION ALL SELECT N'ラクマ' FROM mst.control WHERE param_key=? AND param_value>0""", KEY)
        stopped = {r[0] for r in cur.fetchall()}
    if stopped:
        print(f"[INFO] 在庫取得を停止中の仕入先（ジョブを積まない）: {sorted(stopped)}", flush=True)
    return [p for p in fetch_active_presets(conn) if p["vendor_name"] not in stopped]


def fetch_active_presets(conn) -> List[Dict]:
    """
    mst.presets_lookupから行を読み込む（共通）
    """
    sql = """
        SELECT
            preset,
            vendor_name,
            brand_id,
            category_id,
            mode,
            low_usd_target,
            high_usd_target,
            category_id_ebay,
            department,
            default_brand_en,
            type_ebay,
            category_group, is_active
          FROM [mst].[presets_lookup] WITH (NOLOCK)
         ORDER BY preset
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()

    out: List[Dict] = []
    for r in rows:
        out.append({
            "preset":           (r[0] or "").strip(),
            "vendor_name":      (r[1] or "").strip(),
            "brand_id":         int(r[2]) if r[2] is not None else 0,
            "category_id":      int(r[3]) if r[3] is not None else 0,
            "mode":             (r[4] or "").strip(),
            "low_usd_target":   float(r[5]) if r[5] is not None else None,
            "high_usd_target":  float(r[6]) if r[6] is not None else None,
            "category_id_ebay": (r[7] or "").strip(),
            "department":       (r[8] or "").strip(),
            "default_brand_en": (r[9] or "").strip(),
            "type_ebay":        (r[10] or "").strip() if r[10] is not None else "",
            "category_group":     (r[11] or "").strip(),
            "is_active":          bool(r[12]),
        })
    return out