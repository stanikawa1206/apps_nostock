# -*- coding: utf-8 -*-
"""
rakuma_item_status.py — ラクマ(fril.jp)商品詳細ページ取得・パース

- Playwright/Seleniumを使わず、商品詳細ページをプレーンHTTP GETで取得する。
- 既存の parse_detail_shops / parse_detail_personal と同じ形の rec dict を返し、
  heavy_check_detail / upsert_vendor_item / post_to_ebay にそのまま渡せるようにする。

【購入申請の判定】
  class="item__icon request-required" を持つ要素（すぐに購入可」）
  が存在する → 購入申請なし（すぐ購入可能）→ 出品対象
  存在しない → 購入申請あり → 出品NG
  （class名の request-required から意味を逆推測しない。A/Bテストで確認済みの仕様）

  2026-10-15追記: 当初はこの要素が <span> だったためタグ込みで
  "span.item__icon.request-required" を判定条件にしていたが、ラクマ側のHTML変更により
  <div class="item__icon request-required"> へ変わり、span固定のセレクタが常にマッチしなく
  なっていた（＝常に「存在しない」＝NG(購入申請あり)と誤判定）。タグを問わずclass名のみで
  判定するよう修正済み（".item__icon.request-required"）。

  2026-11-04: 購入申請の有無は出品時（parse_detail_rakuma → publish_ebay）だけで確認する。
  出品後の在庫確認（check_rakuma_item_status）では見ず、購入申請ありに変わっても販売中なら出品を続ける。

【seller_idの取得方式（2026-10-16変更）】
  旧方式: 商品詳細ページの img.user[data-original] (プロフィール画像URL) から
  数字のユーザーID(/user/<digits>/)を抽出してseller_idとしていた。プロフィール画像が
  未設定（デフォルトアイコン等）のセラーはページ上に数字IDが一切存在せず、
  「解析失敗/seller_idが空」となり出品不可のまま毎日候補に戻り続けてしまう問題があった。

  新方式: <a class="shop_link" href="https://fril.jp/shop/{ID}"> から取得できる
  ショップID（32桁英数字ハッシュ、またはCyclejersey等のカスタムショップ名スラッグ）を
  正式なseller_id として使う（フリマウォッチ側 furimawatch_2rescrape.py の
  _SHOP_ID_RE と同じ抽出方式。実商品で安定して取得できることを確認済み）。
  数字のユーザーIDは取得できれば seller_id2 として別途保持するが、取得できなくても
  解析失敗にはしない（mst.seller.seller_id2、NULL可）。
"""

from __future__ import annotations
import json
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

import requests
from bs4 import BeautifulSoup

from apps.adapters.rakuma_outage import RakumaHttpError, RakumaPausedError, check_response, raise_if_paused  # noqa: F401

RAKUMA_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
FETCH_TIMEOUT_SEC = 20

# Mercariと共通の商品状態ラベル体系（ラクマ商品詳細ページも同じ日本語ラベルを使用）
RAKUMA_ITEM_CONDITION_MAP = {
    "新品、未使用": 1,
    "未使用に近い": 2,
    "目立った傷や汚れなし": 3,
    "やや傷や汚れあり": 4,
    "傷や汚れあり": 5,
    "全体的に状態が悪い": 6,
}

_SELLER_ID_PATTERN = re.compile(r"/user/(\d+)/")

# ショップURLのID（正式なseller_id、2026-10-16〜）。フリマウォッチ側
# furimawatch_2rescrape.py の _SHOP_ID_RE と同じ抽出方式（href=https://fril.jp/... に
# 限定することで、CDN上のJSアセットURL等の紛らわしい/shop/一致を除外している）。
_SHOP_ID_PATTERN = re.compile(r'href="https://fril\.jp/shop/([A-Za-z0-9_-]+)"')

# ラクマ商品詳細ページの <div class="time_ago"> 表記（例: "6分前" "約22時間前" "30日前"
# "約1ヶ月前" "1ヶ月前" "2ヶ月前" "6ヶ月前" "2年弱前" "3年以上前" "約4年前"）を判定する。
# ラクマには正確な更新日時が無いため、この文字列の単位・数値のみで判定し、
# 疑似的な日数へ換算はしない（メルカリの vendor_updated_at ベースの判定とは完全に分離）。
# 仕様: 分/時間/日は常にOK、ヶ月は1ヶ月まで(約1ヶ月前含む)OK・2ヶ月以上はNG、年は常にNG。
_UPDATE_AGO_PATTERN = re.compile(r"^(約)?(\d+)(分|時間|日|ヶ月|年)(弱|以上)?前$")


def is_rakuma_update_too_old(last_updated_str: Optional[str]) -> Optional[bool]:
    """
    True  = NG（2ヶ月前以上、または年単位）
    False = OK（分/時間/日、または1ヶ月前・約1ヶ月前）
    None  = 未取得または未知の形式（呼び出し側でNG扱いにしない。ログに残すだけ）
    """
    if not last_updated_str:
        return None
    m = _UPDATE_AGO_PATTERN.match(last_updated_str.strip())
    if not m:
        return None
    _approx, n_str, unit, _suf = m.groups()
    n = int(n_str)
    if unit in ("分", "時間", "日"):
        return False
    if unit == "ヶ月":
        return n >= 2
    if unit == "年":
        return True
    return None


def _extract_is_variant(soup: BeautifulSoup) -> bool:
    """
    「種類を選択する」（ラクマ公式ショップ等のバリエーション商品）かどうかを判定する。
    画面文言（「種類を選択できます」等）はUI都合で変わり得るため使わず、
    購入UIが埋め込む data-test="stock-sku-select-button" 属性（構造化データ）の
    有無で判定する。非バリエーション商品には存在しないことを実商品で確認済み。
    """
    return soup.select_one("div[data-test='stock-sku-select-button']") is not None


class RakumaItemUnavailableError(Exception):
    """商品詳細ページが取得できない（削除済み等）場合に送出する。"""
    def __init__(self, message: str, state: str = "unavailable"):
        super().__init__(message)
        self.state = state


def _extract_detail_table(soup: BeautifulSoup) -> Dict[str, str]:
    table = soup.select_one("table.item__details")
    out: Dict[str, str] = {}
    if not table:
        return out
    for tr in table.select("tr"):
        th = tr.select_one("th")
        td = tr.select_one("td")
        if not th or not td:
            continue
        key = th.get_text(strip=True)
        val = td.get_text(strip=True)
        out[key] = val
    return out


def _extract_shop_id(html: str) -> Optional[str]:
    """正式なseller_id（ショップURLのID）。a.shop_link が無い等で取得できなければNone。"""
    m = _SHOP_ID_PATTERN.search(html)
    return m.group(1) if m else None


def _extract_seller_id_numeric(soup: BeautifulSoup) -> Optional[str]:
    """seller_id2（数字のユーザーID）。プロフィール画像未設定のセラーは取得できずNoneになる。"""
    img = soup.select_one("img.user[data-original*='/user/']")
    if img and img.has_attr("data-original"):
        m = _SELLER_ID_PATTERN.search(img["data-original"])
        if m:
            return m.group(1)
    # フォールバック: ページ全体から /user/<id>/ を探す
    m = _SELLER_ID_PATTERN.search(str(soup))
    return m.group(1) if m else None


def _extract_seller_name(soup: BeautifulSoup) -> Optional[str]:
    el = soup.select_one("p.header-shopinfo__shop-name span")
    if el:
        return el.get_text(strip=True)
    el = soup.select_one("p.header-shopinfo__user-name")
    return el.get_text(strip=True) if el else None


def _extract_rating_count(soup: BeautifulSoup) -> int:
    """
    「取引の評価」の良い(icon_review_sun)件数をMercariのrating_count相当として使う。
    レビュー欄が存在しない（取引実績なし）場合は0。
    """
    block = soup.select_one("div.header-shopinfo__review_counts")
    if not block:
        return 0
    good = block.select_one("li i.icon_review_sun")
    if not good:
        return 0
    span = good.find_next_sibling("span")
    if not span:
        return 0
    text = span.get_text(strip=True).replace(",", "")
    return int(text) if text.isdigit() else 0


def _extract_num_likes(html: str) -> int:
    m = re.search(r"いいね\s*([\d,]+)\s*件", html)
    if not m:
        return 0
    return int(m.group(1).replace(",", ""))


def _extract_images(soup: BeautifulSoup) -> List[str]:
    urls: List[str] = []
    for img in soup.select("img.sp-image"):
        src = img.get("src")
        if src and src.startswith("http") and src not in urls:
            urls.append(src)
    return urls


def _extract_ld_json_product(soup: BeautifulSoup) -> Optional[dict]:
    for script in soup.select("script[type='application/ld+json']"):
        try:
            data = json.loads(script.string or "")
        except Exception:
            continue
        if isinstance(data, dict) and data.get("@type") == "Product":
            return data
    return None


def fetch_rakuma_item_html(url: str) -> str:
    """
    障害中（rakuma_outage）は送らずに RakumaPausedError。2xx / 404 以外は RakumaHttpError
    （5xx は全台、429 はこの台の障害として記録してから送出する）。
    以前は raise_for_status() の requests.HTTPError だった（2026-11-15 から RakumaHttpError）。
    """
    raise_if_paused(url)
    resp = requests.get(
        url,
        headers={"User-Agent": RAKUMA_USER_AGENT},
        timeout=FETCH_TIMEOUT_SEC,
    )
    check_response(resp, url)
    if resp.status_code == 404:
        raise RakumaItemUnavailableError(f"item not found (404): {url}", state="削除")
    return resp.text


def check_rakuma_item_status(url: str) -> "tuple[str, Optional[int]]":
    """
    check_remaining_ebay.py 用の在庫確認。
    Mercari側の get_status()/detect_status_from_mercari() と同じ契約:
    戻り値は (status, price_jpy)。status は既存の Status 語彙
    （"販売中" / "売り切れ" / "削除" / "判定不可"）に合わせる。

    実際に確認した仕様:
    - 削除済み商品は 404 になる → RakumaItemUnavailableError を送出（呼び出し側で処理）
    - 売り切れ商品も詳細ページ自体は200で残るが、購入ボタン(a.btn_buy)が無くなり、
      代わりに <span class="type-modal__contents--button--sold">SOLD OUT</span> が表示される
      （JSON-LDのofferisAvailability等は更新されず当てにならないため使わない）
    - class="item__icon request-required"（「すぐに購入可」）の有無（購入申請仕様）は
      売り切れ判定とは独立した別要素。タグは <span> のことも <div> のこともある
      （2026-10-15: ラクマ側のHTML変更でspanからdivへ変わり、span固定のセレクタだと
      常に「存在しない」と誤判定する事象が発生したため、タグを問わずclass名のみで判定する）。

      2026-10-15追記: 「存在しない」は本来「購入申請あり」を意味する想定だったが、
      HTML構造の変化など他の要因でも同じ見え方になり得ることが判明したため、ここでは
      確定的に「売り切れ」として削除対象にはしない。安全側に倒し「判定不可」を返して
      出品は維持する（次回の在庫チェックで再判定される。詳細は check_remaining_ebay.py）。
      結果として誤ってeBay出品を削除するより、判定を先送りする方を優先する。

      2026-10-26追記: 購入ボタン(a.btn_buy)が無いだけでは「売り切れ」と断定しない
      （バリエーション商品は種類選択ボタンに置き換わり、HTML変更でもセレクタが外れ得るため）。
      判定は次のとおり:
        - SOLD OUT表示あり → 売り切れ（eBay出品削除）
        - 404 → RakumaItemUnavailableError（呼び出し側で「削除」としてeBay出品削除）
        - 購入ボタンあり かつ「すぐに購入可」あり → 販売中（出品維持）
        - 上記以外 → 判定不可（出品維持・次回の在庫チェックで再確認）

      2026-11-04変更: 購入申請の有無（「すぐに購入可」の要素）は在庫判定に使わない（出品時だけ確認する方針）。
      購入申請ありの商品が毎回 判定不可 になり、価格改定も行われていなかった。
      HTML異常（取得できても中身が商品ページでない・構造が変わった等）を販売中と誤判定しないよう、
      販売中は「商品名・JSON-LDの商品データ・購入ボタン・価格」がすべて取れた時だけにする:
        - SOLD OUT表示あり → 売り切れ（eBay出品削除）
        - 404 → RakumaItemUnavailableError（呼び出し側で「削除」としてeBay出品削除）
        - 商品名・商品データ・購入ボタン・価格がすべてある → 販売中（購入申請の有無は問わない）
        - 上記以外 → 判定不可（出品維持・次回の在庫チェックで再確認）
      取得失敗（404以外のHTTPエラー・通信エラー）は従来どおり例外を送出する。
    """
    return parse_rakuma_stock(fetch_rakuma_item_html(url))


def parse_rakuma_stock(html: str):
    """通常の在庫チェックと復旧確認で同じ判定を使う。"""
    soup = BeautifulSoup(html, "html.parser")

    sold_marker = soup.select_one("span.type-modal__contents--button--sold")
    if sold_marker is not None:
        return "売り切れ", None

    item_name = soup.select_one("h1.item__name")
    ld = _extract_ld_json_product(soup)
    buy_button = soup.select_one("a.btn_buy")
    if item_name is None or ld is None or buy_button is None:
        # 商品ページとして読めない、または購入ボタンが無い（バリエーション商品・HTML変更の可能性等）。
        # 売り切れ扱いにして削除してしまう安全ではない判断は行わない（詳細は関数docstring参照）。
        return "判定不可", None

    price = None
    offers = ld.get("offers") if isinstance(ld.get("offers"), dict) else None
    if offers and offers.get("price") is not None:
        try:
            price = int(offers["price"])
        except (TypeError, ValueError):
            price = None
    if price is None:
        price_el = soup.select_one("p.item__value_area span.item__price")
        if price_el:
            digits = re.sub(r"[^\d]", "", price_el.get_text())
            price = int(digits) if digits else None
    if price is None:
        return "判定不可", None

    return "販売中", price


def check_browser_stock(page, url):
    """個別の在庫だけを通常のブラウザで確認。転送・拒否・不完全な画面は終了の根拠にしない。"""
    from playwright.sync_api import Error as BrowserError
    from apps.adapters import rakuma_outage as ro
    from apps.inventory import ops_stats

    def hold(reason):
        ops_stats.note_cause("ラクマ個別 " + reason)
        print(f"[RAKUMA STOCK HOLD] {reason} {url}", flush=True)
        return "判定不可", None

    if not re.fullmatch(r"https://item\.fril\.jp/[a-f0-9]{32}", url):
        return hold("商品URL不正")
    ro.check_stock_pause(url)
    try:
        response = page.goto(url, wait_until="domcontentloaded", timeout=20000)
        if response is None:
            return hold("応答なし")
        code = response.status
        if code in (403, 429) or 500 <= code <= 599:
            ro.pause_stock(code, url, response.headers.get("retry-after"))
            return hold(f"HTTP {code}")
        if page.url != url or response.url != url or response.request.redirected_from is not None:
            return hold("転送")
        if code == 404:
            if "お探しのページは見つかりませんでした" in page.locator("body").inner_text(timeout=2000):
                return "削除", None
            return hold("不明な404")
        if code != 200:
            return hold(f"HTTP {code}")
        html = page.content()
        status, price = parse_rakuma_stock(html)
        if page.url != url or not page.locator("h1.item__name").count():
            return hold("商品確認不可")
        if status == "売り切れ":
            if page.locator("a.btn_buy").count() or page.locator("span.type-modal__contents--button--sold").all_inner_texts() != ["SOLD OUT"]:
                return hold("売切れ表示不明")
        elif status == "販売中":
            display = page.locator("p.item__value_area span.item__price").all_inner_texts()
            if not price or price < 1 or len(display) != 1 or re.sub(r"[^0-9]", "", display[0]) != str(price):
                return hold("表示価格不一致")
        else:
            return hold("ページ判定不可")
        print(f"[RAKUMA STOCK OK] {status} {price} {url}", flush=True)
        return status, price
    except BrowserError as exc:
        return hold(type(exc).__name__)


def parse_detail_rakuma(url: str, preset: str, vendor_name: str) -> Dict[str, Any]:
    """
    parse_detail_shops / parse_detail_personal と同じ形の rec dict を返す。
    購入申請ありの商品も例外にはせず、rec["purchase_request_required"]=True として返す
    （NG判定自体は heavy_check_detail 側の他のNGチェックと同じ場所で行う）。
    """
    html = fetch_rakuma_item_html(url)
    soup = BeautifulSoup(html, "html.parser")

    # SOLD OUT判定（check_rakuma_item_status()と同じセレクタを流用、追加HTTPアクセス無し）。
    # sold_markerの明示的な出現のみを「売り切れ」の確定条件とし、buy_buttonが単に
    # 見つからない場合（HTML変更等でセレクタが外れた可能性も含む）は売り切れと断定せず
    # 「判定不可」として扱う（安全のため出品は中止するが、恒久的なSOLD OUT扱いにはしない）。
    #
    # バリエーション商品（「種類を選択する」）は a.btn_buy の代わりに種類選択ボタンが表示されるため、
    # 購入ボタンの有無より先に判定する。以前は購入ボタンの判定が先だったため、バリエーション商品が
    # 「NG(バリエーション商品)」ではなく「判定不可」になり、出品状況にNGが残らないため
    # 検索で見つかるたびに再チェックされていた（2026-10-26 確認、業者ショップの商品で多発）。
    sold_marker = soup.select_one("span.type-modal__contents--button--sold")
    buy_button = soup.select_one("a.btn_buy")
    is_variant = _extract_is_variant(soup)
    if sold_marker is not None:
        raise RakumaItemUnavailableError("sold out marker found", state="売り切れ")
    if buy_button is None and not is_variant:
        raise RakumaItemUnavailableError("buy button not found (status undetermined)", state="判定不可")

    ld = _extract_ld_json_product(soup) or {}

    title_el = soup.select_one("h1.item__name")
    title_jp = title_el.get_text(strip=True) if title_el else (ld.get("name") or None)

    description = ld.get("description")
    if description:
        description = description.strip()
    else:
        desc_el = soup.select_one("div.item__description__line-limited")
        description = desc_el.get_text("\n", strip=True) if desc_el else None

    price = None
    offers = ld.get("offers") if isinstance(ld.get("offers"), dict) else None
    if offers and offers.get("price") is not None:
        try:
            price = int(offers["price"])
        except (TypeError, ValueError):
            price = None
    if price is None:
        price_el = soup.select_one("p.item__value_area span.item__price")
        if price_el:
            digits = re.sub(r"[^\d]", "", price_el.get_text())
            price = int(digits) if digits else None

    detail = _extract_detail_table(soup)
    condition_text = detail.get("商品の状態")
    item_condition_id = RAKUMA_ITEM_CONDITION_MAP.get(condition_text)

    shipping_region = detail.get("発送元の地域")
    shipping_days = detail.get("発送日の目安")

    # 購入申請判定（仕様どおり: 存在=購入申請なし、不在=購入申請あり）
    # タグは<span>のことも<div>のこともあるため、タグを問わずclass名のみで判定する
    # （2026-10-15: span固定だったため大量誤判定が発生した事象の修正。詳細はファイル冒頭docstring参照）。
    purchase_ok_el = soup.select_one(".item__icon.request-required")
    purchase_request_required = purchase_ok_el is None

    # 「N日前」等の相対表記のみ取得可能（正確な日時は取得不可のため
    # vendor_created_at/vendor_updated_at はNoneのまま呼び出し元に委ねる）
    time_ago_el = soup.select_one("div.time_ago")
    last_updated_str = time_ago_el.get_text(strip=True) if time_ago_el else None

    rec: Dict[str, Any] = {
        "vendor_name": vendor_name,
        "title_jp": title_jp,
        "title_en": "",
        "price": price,
        "vendor_created_at": None,
        "vendor_updated_at": None,
        "last_updated_str": last_updated_str,
        "shipping_region": shipping_region,
        "shipping_days": shipping_days,
        "seller_id": _extract_shop_id(html),
        "seller_id2": _extract_seller_id_numeric(soup),
        "seller_name": _extract_seller_name(soup),
        "rating_count": _extract_rating_count(soup),
        "num_likes": _extract_num_likes(html),
        "images": _extract_images(soup),
        "preset": preset,
        "description": description,
        "description_en": "",
        "item_attributes": [],
        "item_condition_id": item_condition_id,
        "purchase_request_required": purchase_request_required,
        "is_variant": is_variant,
        "variants": [],
    }
    return rec
