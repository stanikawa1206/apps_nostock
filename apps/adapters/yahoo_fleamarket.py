# -*- coding: utf-8 -*-
"""
yahoo_fleamarket.py — Yahoo!フリマ（vendor_name='ＰａｙＰａｙフリマ'）の検索・商品詳細・在庫確認

Playwright/Selenium は使わず、サイト自身が使う JSON API を HTTP GET で呼ぶ（ログイン・Cookie 不要）。
  検索     /api/v1/search                 1ページ100件、offset は 9,900 件まで
  商品詳細 /api/item/v2/items/{id}         削除済みは 404
  ブランド /api/v1/brands/{id}/children    brandList にそのブランドの親から自分までの階層が入る

【ブランドと preset】（2026-11-10 実測）
  検索の brandIds は子ブランドの商品も返す（SEIKO で検索すると Grand Seiko・CREDOR・ALBA なども混ざる）。
  商品の preset は「検索した preset」ではなく、商品に付いたブランドから決める（resolve_item_preset）。
  - 商品ブランドの階層を下からたどり、同じカテゴリーの Yahoo!フリマ preset があるブランドの preset にする。
    例: SEIKO の検索で見つかった Grand Seiko の商品 → グランドセイコーの preset。
  - 子ブランドを Grand Seiko・CREDOR にせず SEIKO とだけ設定された商品は、タイトルにブランド名が
    明記されていれば付け替える（TITLE_BRAND_RULES。「GS」単独では判定しない）。
  - FURLA の下にある「ALBA」(124244) は出品しない（NG_BRAND_IDS。Yahoo!フリマ側のブランド構造の不備）。
  eBay の Brand・タイトル・説明文・高リスク判定は preset のブランド（presets_brand.default_brand_en）を使うため、
  preset を付け替えれば4つとも商品のブランドになる。

【カテゴリーグループごとの判定】（2026-11-16 谷川② のデジカメ・ビデオカメラ・レンズ・ペン・製図用品を追加）
  listing_ng_reason で、検索時（保存しない）と出品前（NG・出品不可flg=1）の両方で同じ判定をする。
  - 腕時計: 腕時計以外（部品・ベルト・空箱・置時計・ペンダント／指輪時計など。apps/common/watch_check.py）。腕時計グループだけに適用する
    （他のグループに適用すると、ペンの「ギフトボックス入り」「ノブレス」などを誤って除外する）。
  - レンズ: Yahoo!フリマの交換レンズは単焦点／ズームの区別が無いので、タイトルから eBay の Type を決める
    （lens_type_from_title）。決められない商品（付属品・焦点距離の表記なし）は出品しない。
  - 製図用品はブランドなしの preset（brand_id=0）。検索に brandIds を付けず、商品のブランドに関係なくその preset にする。
    製図板はメルカリと同じくカテゴリーで外す（Yahoo!フリマの「製図板」カテゴリー 47524 を登録しない）。
"""
from __future__ import annotations

import re
import time
import unicodedata
from datetime import datetime
from io import BytesIO
from typing import Any, Dict, List, Optional, Tuple

import requests
from apps.adapters import web_transport
browser_transport = web_transport.browser_transport


from PIL import Image

from apps.common import watch_check
from apps.inventory import ops_stats

VENDOR_NAME = "ＰａｙＰａｙフリマ"

BASE = "https://paypayfleamarket.yahoo.co.jp"
SEARCH_API = f"{BASE}/api/v1/search"
ITEM_API = f"{BASE}/api/item/v2/items/{{item_id}}"
BRAND_CHILDREN_API = f"{BASE}/api/v1/brands/{{brand_id}}/children"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
FETCH_TIMEOUT_SEC = 20

SEARCH_PAGE_SIZE = 100
# offset は 9,900 件目まで（それ以上は返らない）
SEARCH_OFFSET_LIMIT = 9900

# 商品の状態はメルカリの検索条件（新品・未使用に近い・目立った傷なし・やや傷）と同じ範囲
SEARCH_ITEM_CONDITIONS = "NEW,USED10,USED20,USED40"

# 商品の状態キー → メルカリと同じ item_condition_id
ITEM_CONDITION_MAP = {
    "new": 1,
    "used10": 2,   # 未使用に近い
    "used20": 3,   # 目立った傷や汚れなし
    "used40": 4,   # やや傷や汚れあり
    "used60": 5,   # 傷や汚れあり
    "used80": 6,   # 全体的に状態が悪い
}

# カテゴリーグループ（mst.presets_lookup.category_group）
WATCH_CATEGORY_GROUP = "腕時計"
LENS_CATEGORY_GROUP = "レンズ"

# ブランドなしの preset のブランドID（mst.presets_categories.brand_id=0 から作られる。製図用品）
NO_BRAND_ID = 0

# 出品しないブランド（Yahoo!フリマのブランドID）
NG_BRAND_IDS = {
    124244: "FURLA配下のALBA",
}

# 親ブランドだけが設定された商品を、タイトルのブランド名で子ブランドへ付け替える。
# {親のブランドID: [(子のブランドID, タイトルの正規表現), ...]}。タイトルは NFKC 正規化・小文字化してから照合する。
TITLE_BRAND_RULES = {
    101058: [  # SEIKO
        (102478, re.compile(r"グランドセイコー|grand\s*seiko")),  # Grand Seiko（「GS」単独では判定しない）
        (102541, re.compile(r"クレドール|credor")),               # CREDOR
    ],
}

# =========================
# 腕時計以外（部品・ベルト・空箱・冊子など）の判定
# 2026-12-03 apps/common/watch_check.py に移して全仕入先に使う（置時計・ペンダントウォッチ・指輪時計も加えた）。
# ここの関数名は検索時の除外・既存のテストのために残す。
# =========================
SMARTWATCH_CATEGORY_ID = watch_check.SMARTWATCH_CATEGORY_ID


def non_watch_reason(title: Optional[str], category_id: Optional[int] = None) -> Optional[str]:
    """タイトルから腕時計本体ではないと明確に分かる場合はその理由、それ以外は None（watch_check.non_watch_reason）。"""
    return watch_check.non_watch_reason(title, category_id)


def non_watch_reason_desc(description: Optional[str]) -> Optional[str]:
    """説明文に本体が無いことが明記されていればその理由（watch_check.non_watch_reason_desc）。"""
    return watch_check.non_watch_reason_desc(description)


# =========================
# Department（男女）の補正
# メンズ・レディースのカテゴリーの商品で、タイトルに性別が明記されていればそちらを使う。
# 兼用・ユニセックス・ペア・両方の記載がある場合は補正しない（カテゴリーの設定のまま）。
# =========================
_WOMEN = re.compile(r"レディース|レディス|ladies|lady's|ウィメンズ|women|婦人|女性用|女性向け")
_MEN = re.compile(r"メンズ|(?<!wo)men'?s\b|紳士|男性用|男性向け")
_UNISEX = re.compile(r"男女兼用|兼用|ユニセックス|unisex|ペア|ボーイズ")


def department_from_title(title: Optional[str], department: Optional[str]) -> Optional[str]:
    """department が Men / Women のときだけ、タイトルの性別で補正した値を返す（それ以外はそのまま）。"""
    if department not in ("Men", "Women"):
        return department
    t = _normalize_title(title)
    if _UNISEX.search(t):
        return department
    women, men = bool(_WOMEN.search(t)), bool(_MEN.search(t))
    if women and not men:
        return "Women"
    if men and not women:
        return "Men"
    return department


# =========================
# レンズの Type（単焦点／ズーム）
# Yahoo!フリマの交換レンズ(2465)は1カテゴリーだけなので、メルカリ・ラクマのカテゴリー（単焦点・ズーム）が
# 決めていた eBay の Type をタイトルから決める。値はメルカリ・ラクマの presets_categories.type_ebay と同じ。
# 2026-11-16 実測（販売中・価格帯内 1,732件）: 単焦点 約53%・ズーム 約37%・決められない 約10%。
#   ズーム: 焦点距離の範囲（24-70mm 等）、「ズーム」「zoom」「vario」、ソニーの型番 SEL2470GM 等
#   単焦点: 「単焦点」「パンケーキ」、ソニーの型番 SEL50F18F 等、または焦点距離1つ（50mm・3.5cm・1.8/32）と F値・T値
#   付属品: テレコン・エクステンダー・「〜mm用」「レンズ用」等は常に。アダプター・フィルター・フード・ケースは
#           焦点距離から本体と分からないときだけ（「フード付き」「フィルター径62mm」のレンズ本体を除外しない）
# =========================
LENS_TYPE_ZOOM = "Zoom Lenses"
LENS_TYPE_PRIME = "Prime Lenses"

_DASH = r"[-‐‑–—~〜]"
_LENS_RANGE = re.compile(r"(?<![\d.])(\d{1,3}(?:\.\d)?)\s*" + _DASH + r"\s*(\d{1,4}(?:\.\d)?)\s*mm")
_LENS_SINGLE = re.compile(
    r"(?<![\d.])\d{1,4}(?:\.\d)?\s*(?:mm|cm)(?!\s*" + _DASH + r"\s*\d)"
    r"|(?<![\d.])\d\.\d{1,2}\s*/\s*\d{2,3}(?![\d.])"   # ツァイスの表記 1.8/32
)
_LENS_FNUM = re.compile(
    r"(?:(?<![a-z])|(?<=mm))[ft]\s*[/=]?\s*\d{1,2}(?:\.\d{1,2})?"   # F1.8・f/2.8・F=3.5・T1.5（シネレンズ）・35mmF2
    r"|(?<![\d.])\d\.\d{1,2}\s*/\s*\d{2,3}(?![\d.])"
    r"|1\s*:\s*\d(?:\.\d)?"                                          # 1:2.8
)
_LENS_SONY_ZOOM = re.compile(r"\bsel(\d{2})(\d{2,3})(?:gm|g|z|oss|b|pz|r)?\b")
_LENS_SONY_PRIME = re.compile(r"\bsel\d{2,3}(?:m28|f\d)")
_LENS_ZOOM_WORD = re.compile(r"ズーム|zoom|vario|バリオ")
_LENS_PRIME_WORD = re.compile(r"単焦点|パンケーキ|pancake")
_LENS_ACC_STRONG = re.compile(
    r"テレコン|エクステンダー|extender|teleconverter|tele\s*converter|マウントコンバーター"
    r"|中間リング|接写リング|エクステンションチューブ|extension\s*tube|リアキャップ|ボディキャップ"
    r"|(?:mm|レンズ)\s*用"
)
_LENS_ACC_WEAK = re.compile(r"アダプター|アダプタ|adapter|フィルター|filter|フード|hood|キャップ|ケース|ポーチ")
_LENS_FOLLOWED_BY_EXTRA = re.compile(r"^\s*(付き|付属|付|つき|セット|おまけ|同梱|あり|有り|込み|込)")


def lens_type_from_title(title: Optional[str]) -> Tuple[Optional[str], str]:
    """(eBay の Type, 説明)。決められなければ Type=None（説明に理由）。"""
    t = _normalize_title(title)
    for m in _LENS_ACC_STRONG.finditer(t):
        if not _LENS_FOLLOWED_BY_EXTRA.match(t[m.end():m.end() + 6]):
            return None, f"付属品「{m.group(0)}」"

    if any(float(m.group(1)) < float(m.group(2)) for m in _LENS_RANGE.finditer(t)):
        return LENS_TYPE_ZOOM, "焦点距離の範囲"
    zoom = bool(_LENS_ZOOM_WORD.search(t) or _LENS_SONY_ZOOM.search(t))
    prime = bool(_LENS_PRIME_WORD.search(t) or _LENS_SONY_PRIME.search(t))
    if zoom and prime:
        return None, "単焦点とズームの両方の記載"
    if zoom:
        return LENS_TYPE_ZOOM, "ズームの記載・型番"
    if prime:
        return LENS_TYPE_PRIME, "単焦点の記載・型番"
    if _LENS_SINGLE.search(t) and _LENS_FNUM.search(t):
        return LENS_TYPE_PRIME, "焦点距離1つとF値"
    m = _LENS_ACC_WEAK.search(t)
    if m:
        return None, f"付属品「{m.group(0)}」"
    return None, "焦点距離・F値の記載なし"


# 出品前の NG の listing_head（trx.vendor_item）。腕時計は従来どおり
LISTING_NG_HEADS = {
    WATCH_CATEGORY_GROUP: "NG(腕時計以外)",
    LENS_CATEGORY_GROUP: "NG(レンズ種別不明)",
}


def listing_ng_reason(title: Optional[str], category_id: Optional[int], category_group: Optional[str]) -> Optional[str]:
    """
    タイトルから出品しないと分かる商品の理由（無ければ None）。検索時と出品前の両方で使う。
    腕時計以外の判定は腕時計グループだけ。
    """
    if category_group == WATCH_CATEGORY_GROUP:
        # 検索時は商品名だけ（置時計等・ペンダント／指輪時計・部品・付属品。2026-12-03 watch_check）
        ng = watch_check.precheck(title, None, category_id)
        return f"腕時計以外: {ng[1]}" if ng else None
    if category_group == LENS_CATEGORY_GROUP:
        lens_type, why = lens_type_from_title(title)
        return None if lens_type else f"レンズ種別不明: {why}"
    return None


IMAGE_MIN_PX = 500
IMAGE_LIMIT = 20


class YahooHttpError(Exception):
    """API が 2xx / 404 以外を返した。"""

    def __init__(self, url: str, status_code: int, body_head: str):
        self.url = url
        self.status_code = status_code
        super().__init__(f"YAHOO_HTTP status={status_code} url={url} body_head={body_head!r}")


class YahooItemUnavailableError(Exception):
    """商品が販売中でない（state: '削除' / '売り切れ' / '判定不可'）。"""

    def __init__(self, message: str, state: str):
        super().__init__(message)
        self.state = state


_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})

# 一時的な失敗（通信切断・タイムアウト・下記のステータス）は、同じ要求をその場で少し待ってやり直す。
# ステータスはラクマ（rakuma_search.TRANSIENT_HTTP_STATUSES）と同じ。404 は商品の削除・ページ範囲外などの
# 意味がある応答なので再試行しない。やり直しても失敗したら従来どおり例外を送出する
# （fetch_active / fetch_sold はジョブの error、check_remaining は判定不可＝出品維持）。
# 2026-11-12 04:37 の fetch_active で検索APIの接続が1回切断され（RemoteDisconnected）、そのジョブが error になった。
TRANSIENT_HTTP_STATUSES = {429, 500, 502, 503, 504}
RETRY_WAITS_SEC = (5, 20)   # 1回目の失敗後に5秒、2回目の失敗後に20秒待つ（最大3回要求）


def _get(url: str, params: Optional[dict] = None) -> requests.Response:
    """_session.get に一時的な失敗の再試行を付けたもの。最後の試行の応答（または例外）をそのまま返す。"""
    for attempt, wait in enumerate(RETRY_WAITS_SEC + (None,), start=1):
        try:
            page = web_transport._browser.get()
            resp = (_session.get(url, params=params, timeout=FETCH_TIMEOUT_SEC) if page is None
                    else web_transport.browser_get(page, url, params, FETCH_TIMEOUT_SEC))
        except (requests.ConnectionError, requests.Timeout) as e:
            if wait is None:
                raise
            reason = f"{type(e).__name__}: {e}"
        else:
            from apps.inventory import source_methods as sm
            sm.observe(resp.status_code, getattr(resp, "url", url), getattr(resp, "headers", None))
            if resp.status_code in sm.BLOCK_CODES:
                return resp
            if resp.status_code not in TRANSIENT_HTTP_STATUSES or wait is None:
                return resp
            reason = f"status={resp.status_code}"
        print(f"[YAHOO RETRY {attempt}/{len(RETRY_WAITS_SEC)}] {wait}秒後に再試行 url={url} {reason}"[:500], flush=True)
        ops_stats.note_retry()
        time.sleep(wait)
    raise AssertionError("unreachable")


def _get_json(url: str, params: Optional[dict] = None) -> Optional[dict]:
    """GET して JSON を返す。404 は None。それ以外の失敗は YahooHttpError（通信エラーは requests の例外のまま）。"""
    resp = _get(url, params=params)
    if resp.status_code == 404:
        return None
    if resp.status_code >= 400:
        raise YahooHttpError(resp.url, resp.status_code, " ".join(resp.text[:300].split()))
    return resp.json()


def item_url(item_id: str) -> str:
    return f"{BASE}/item/{item_id}"


# =========================
# 検索
# =========================
def search_params(*, brand_id: int, category_id: int, status: str,
                  min_price: Optional[int], max_price: Optional[int], offset: int) -> dict:
    """
    status は 'open'（販売中）または 'sold'（売り切れ）。並び順は新着順。
    brand_id=NO_BRAND_ID（ブランドなしの preset）は brandIds を付けない（カテゴリーの全商品）。
    """
    params = {
        "results": SEARCH_PAGE_SIZE,
        "offset": offset,
        "itemStatus": status,
        "genreCategoryIds": int(category_id),
        "itemConditions": SEARCH_ITEM_CONDITIONS,
        "sort": "openTime",
        "order": "DESC",
    }
    if int(brand_id) != NO_BRAND_ID:
        params["brandIds"] = int(brand_id)
    if min_price is not None:
        params["minPrice"] = int(min_price)
    if max_price is not None:
        params["maxPrice"] = int(max_price)
    return params


def fetch_search_page(params: dict) -> Tuple[List[Dict[str, Any]], int]:
    """検索1ページ分。(商品の一覧, 総件数)。"""
    js = _get_json(SEARCH_API, params)
    if js is None or not isinstance(js.get("items"), list):
        raise YahooHttpError(SEARCH_API, 404 if js is None else 200, f"検索の応答に items が無い params={params}")
    # 売り切れ結果の一部でも別状態なら、ページを一切返さず取消前に中止する。
    expected = {"open": "OPEN", "sold": "SOLD"}.get(params.get("itemStatus"))
    seen = set()
    items = []
    for it in js["items"]:
        if (not expected or not isinstance(it, dict) or it.get("itemStatus") != expected
                or not isinstance(it.get("id"), str) or not it["id"].strip() or it["id"] in seen):
            raise YahooHttpError(SEARCH_API, 200, "検索の対象状態・商品ID不一致")
        seen.add(it["id"])
        brand = it.get("brand") or {}
        items.append({
            "vendor_item_id": str(it["id"]),
            "title_jp": it.get("title"),
            "price": int(it["price"]) if it.get("price") is not None else None,
            "brand_id": brand.get("id"),
            "brand_name": brand.get("name"),
            "item_condition_id": ITEM_CONDITION_MAP.get((it.get("condition") or "").lower()),
        })
    return items, int(js.get("totalResultsAvailable") or 0)


# =========================
# ブランドの階層と preset の決定
# =========================
# {ブランドID: 親から自分までのブランドID}。プロセス内で保持する。
_brand_path_cache: Dict[int, List[int]] = {}
# 子孫をたどり終えたブランドID（検索に使ったブランド）
_crawled_roots: set = set()


def _crawl_brand_tree(root_id: int) -> None:
    """
    root_id の子孫すべての階層を _brand_path_cache に入れる。
    子ブランドの一覧API は子のあるブランドにしか使えない（子の無いブランドは 404）ため、
    子のブランドの階層は親の階層に自分を足して作る。
    """
    js = _get_json(BRAND_CHILDREN_API.format(brand_id=root_id))
    if js is None:  # 子が無い
        _brand_path_cache.setdefault(root_id, [root_id])
        return
    root_path = [int(b["id"]) for b in js.get("brandList") or []] or [root_id]
    _brand_path_cache[root_id] = root_path
    queue = [(root_path, js)]
    while queue:
        parent_path, parent_js = queue.pop()
        for child in parent_js.get("brands") or []:
            child_path = parent_path + [int(child["id"])]
            _brand_path_cache[int(child["id"])] = child_path
            if child.get("hasChildren"):
                child_js = _get_json(BRAND_CHILDREN_API.format(brand_id=int(child["id"])))
                if child_js is not None:
                    queue.append((child_path, child_js))


def get_brand_path(brand_id: int, search_brand_id: int) -> List[int]:
    """
    商品のブランドの階層（親から自分まで）。search_brand_id は検索に使ったブランド
    （検索結果の商品のブランドはこのブランドかその子孫）。初めてのブランドなら子孫をたどってから引く。
    たどっても見つからないブランド（検索後に追加されたブランド等）は [brand_id] を返す。
    """
    brand_id, search_brand_id = int(brand_id), int(search_brand_id)
    if brand_id not in _brand_path_cache and search_brand_id not in _crawled_roots:
        _crawl_brand_tree(search_brand_id)
        _crawled_roots.add(search_brand_id)
    return _brand_path_cache.get(brand_id, [brand_id])


def _normalize_title(title: Optional[str]) -> str:
    return unicodedata.normalize("NFKC", title or "").lower()


def resolve_item_preset(item_brand_id: Optional[int], title: Optional[str], category_id: int,
                        preset_by_brand: Dict[Tuple[int, int], str],
                        search_brand_id: int,
                        category_group: Optional[str]) -> Tuple[Optional[str], str]:
    """
    商品のブランドから preset を決める。戻り値は (preset, 説明)。出品しない商品は preset=None。
    preset_by_brand: {(Yahoo!フリマのブランドID, カテゴリーID): preset}（mst.presets_lookup の ＰａｙＰａｙフリマ 分）
    search_brand_id: 検索に使ったブランドID（ブランドなしの preset は NO_BRAND_ID）
    category_group: 検索したカテゴリーのグループ（listing_ng_reason の判定を選ぶ）
    """
    ng = listing_ng_reason(title, category_id, category_group)
    if ng:
        return None, ng

    if int(search_brand_id) == NO_BRAND_ID:
        # ブランドなしの preset（製図用品）: 商品のブランドに関係なくカテゴリーの preset
        preset = preset_by_brand.get((NO_BRAND_ID, category_id))
        if preset is None:
            return None, f"ブランドなしの preset が無い category_id={category_id}"
        return preset, "ブランドなし"

    if item_brand_id is None:
        return None, "ブランドなし"

    path = get_brand_path(int(item_brand_id), search_brand_id)
    for bid in path:
        if bid in NG_BRAND_IDS:
            return None, f"NGブランド {NG_BRAND_IDS[bid]}({bid})"

    resolved = next((bid for bid in reversed(path) if (bid, category_id) in preset_by_brand), None)
    if resolved is None:
        return None, f"preset のあるブランドが階層に無い brand_id={item_brand_id} path={path}"

    reason = f"brand_id={item_brand_id}" if resolved == item_brand_id else f"brand_id={item_brand_id}→{resolved}"
    rules = TITLE_BRAND_RULES.get(resolved)
    if rules:
        norm = _normalize_title(title)
        hits = []
        for child_id, pattern in rules:
            m = pattern.search(norm)
            if m and (child_id, category_id) in preset_by_brand:
                hits.append((m.start(), child_id))
        if hits:
            child_id = min(hits)[1]  # 両方あればタイトルで先に出てくる方
            reason += f"→{child_id}(タイトル)"
            resolved = child_id

    return preset_by_brand[(resolved, category_id)], reason


# =========================
# 商品詳細・在庫確認
# =========================
# 購入できない商品の 404 応答の error.codeV2（name はどちらも NotFoundError）。
#   0212-03-1000 「商品情報の取得に失敗しました」: 削除済みの商品・存在しないID（2026-11-10・11-11 確認）
#   0212-01-0119 「商品が存在していません」: ヤフオク由来の商品の掲載期間終了（2026-11-11 終了時刻の前後を観測。
#                 4件とも終了時刻に OPEN からこの 404 になり、15分後も同じ。ヤフオク側も「このオークションは終了しています」）
# URL違い等の 404 は {"statusCode":404,"error":"Not Found",...} で形が違う。これは削除と判定しない（eBay出品を誤って終了しない）。
ITEM_NOT_FOUND_CODES = {"0212-03-1000", "0212-01-0119"}


def fetch_item_json(item_id: str) -> dict:
    """
    商品詳細。削除済みの商品は YahooItemUnavailableError(state='削除')。
    それ以外の失敗（商品の404以外の404・5xx・通信エラー）は YahooHttpError / requests の例外（呼び出し側で削除扱いにしない）。
    """
    url = ITEM_API.format(item_id=item_id)
    resp = _get(url)
    if resp.status_code == 404:
        try:
            err = (resp.json() or {}).get("error")
        except ValueError:
            err = None
        if isinstance(err, dict) and err.get("name") == "NotFoundError" and err.get("codeV2") in ITEM_NOT_FOUND_CODES:
            raise YahooItemUnavailableError(f"item not found (404 {err.get('codeV2')}): {item_id}", state="削除")
    if resp.status_code >= 400:
        raise YahooHttpError(url, resp.status_code, " ".join(resp.text[:300].split()))
    data = resp.json()
    if not isinstance(data, dict) or str(data.get("id")) != item_id:
        raise YahooHttpError(url, resp.status_code, "商品ID不一致")
    return data


def check_yahoo_item_status(item_id: str) -> Tuple[str, Optional[int]]:
    """
    check_remaining_ebay.py 用。戻り値は (status, price_jpy)。
    OPEN → 販売中、SOLD・HOLD → 売り切れ、404 → YahooItemUnavailableError（呼び出し側で「削除」）。
    HOLD はまとめ買いで押さえられた状態で、まとめ買いが成立していなくても通常の購入はできない
    （2026-11-19 確認: 商品ページに購入ボタンが無い）。仕入れられない商品を出品し続けないよう売り切れにする。
    HOLD から OPEN に戻った商品は、通常の在庫取得・候補選択で再出品される。
    それ以外の状態（実物を確認できていない CLOSE 等）は 判定不可（出品維持・次回再確認）。
    """
    js = fetch_item_json(item_id)
    status = js.get("status")
    if status in ("SOLD", "HOLD"):
        return "売り切れ", None
    if status == "OPEN" and js.get("price") is not None:
        return "販売中", int(js["price"])
    ops_stats.note_cause(f"状態不明:{status}")
    return "判定不可", None


def _parse_dt(s: Optional[str]) -> Optional[datetime]:
    """'2026-11-03T21:48:36+09:00' → このマシンの現地時刻（タイムゾーンなし。メルカリの fromtimestamp と同じ扱い）"""
    if not s:
        return None
    return datetime.fromisoformat(s).astimezone().replace(tzinfo=None)


def _valid_images(images: List[dict]) -> List[str]:
    """500px 以上の画像だけ。サイズが応答に無い（-1）画像は取得して確かめる。"""
    out: List[str] = []
    for im in images:
        url = (im or {}).get("url")
        if not url or not url.startswith("http"):
            continue
        w, h = im.get("width") or -1, im.get("height") or -1
        if w <= 0 or h <= 0:
            try:
                r = _session.get(url, timeout=10)
                r.raise_for_status()
                w, h = Image.open(BytesIO(r.content)).size
            except Exception as e:
                print(f"[IMAGE ERROR] {url} {e}", flush=True)
                continue
        if w >= IMAGE_MIN_PX and h >= IMAGE_MIN_PX:
            out.append(url)
        if len(out) >= IMAGE_LIMIT:
            break
    return out


def parse_detail_yahoo(item_id: str, preset: str, vendor_name: str) -> Dict[str, Any]:
    """
    parse_detail_personal / parse_detail_rakuma と同じ形の rec dict を返す。
    販売中でなければ YahooItemUnavailableError（state は 削除・売り切れ・判定不可）。
    """
    js = fetch_item_json(item_id)
    status = js.get("status")
    if status == "SOLD":
        raise YahooItemUnavailableError(f"status=SOLD: {item_id}", state="売り切れ")
    if status != "OPEN":
        raise YahooItemUnavailableError(f"status={status}: {item_id}", state="判定不可")

    images = _valid_images(js.get("images") or [])
    if not images:
        # メルカリと同じ文言（出品候補の条件で恒久的に除外される）
        raise Exception("no valid images (all <500px or error)")

    seller = js.get("seller") or {}
    rating = seller.get("rating") or {}
    return {
        "vendor_name": vendor_name,
        "title_jp": js.get("title"),
        "title_en": "",
        "price": int(js["price"]) if js.get("price") is not None else None,
        "vendor_created_at": _parse_dt(js.get("createDate")),
        # ヤフオク由来の商品（type=auction）には更新日時が無い → None（古い更新の判定対象外。ラクマと同じ）
        "vendor_updated_at": _parse_dt(js.get("updateDate")),
        "shipping_region": js.get("location"),
        "shipping_days": (js.get("deliverySchedule") or {}).get("text"),
        "seller_id": seller.get("id"),
        "seller_name": seller.get("nickname"),
        "rating_count": int(rating.get("total") or 0),
        "num_likes": int(js.get("likeCount") or 0),
        "images": images,
        "preset": preset,
        "description": (js.get("description") or "").strip(),
        "description_en": "",
        "item_attributes": [],
        "item_condition_id": ITEM_CONDITION_MAP.get(((js.get("condition") or {}).get("key") or "").lower()),
        "is_variant": False,
        "variants": [],
        "yahoo_specs": js.get("specs") or [],
        "yahoo_category_id": ((js.get("categoryList") or [{}])[-1] or {}).get("id"),
    }


def listing_ng_reason_rec(rec: Dict[str, Any], category_group: Optional[str]) -> Optional[str]:
    """
    出品前の確認用: 商品詳細から出品しないと分かればその理由（listing_ng_reason と同じ判定）。
    腕時計グループは説明文の「本体なし」等も見る。
    """
    if category_group == WATCH_CATEGORY_GROUP:
        ng = watch_check.precheck(rec.get("title_jp"), rec.get("description"), rec.get("yahoo_category_id"))
        return f"腕時計以外: {ng[1]}" if ng else None
    return listing_ng_reason(rec.get("title_jp"), rec.get("yahoo_category_id"), category_group)
