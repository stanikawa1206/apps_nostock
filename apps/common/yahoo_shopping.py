"""Yahoo!ショッピングの一覧・出品・在庫確認で共用する判定。外部アクセスなし。"""
from email.utils import parsedate_to_datetime
import re
import time
import unicodedata
from datetime import date, datetime, timedelta, timezone

MAX_DAYS = 7
MAX_SKU_LENGTH = 50  # 暫定: 店IDを含む商品IDをそのままeBayのSKUに使用
# 2026-12-19 [YS INCOMPLETE] のうち、同一価格 1,500件超をおすすめ順で上限まで正常に読んだ想定内の部分取得の印
# （scrape_worker が error_message に付け、inventory_loop は印のあるものだけ都度メールを送らずログに残す）
YS_CAPPED_EXPECTED_MARK = "[想定内: おすすめ順で上限まで取得]"

# ===== 2026-12-16 YS の新規収集をカテゴリー×ブランドに切り替えるアカウント（mst.ebay_accounts.preset_group） =====
# ユーザー指示: 川島・貴文・谷川③・谷川④ だけ。BUZZ 等の他のアカウントは従来のカテゴリー単位（ブランドなし）のまま。
#   - lookup: この4グループが YS の価格帯を持つカテゴリーグループに、ブランド別の preset（ブランド名＋カテゴリー名＋(men)＋YS。
#     brand_id は Yahoo!ショッピングのブランドID = mst.vendor_brand_map の vendor_brand_id）を作る（daily_check）。
#     従来のブランドなしの preset（スカーフmenYS 等）は、他のアカウントが新規出品に使う間か、既存出品が残る間だけ残す
#     （既存出品の価格改定・価格範囲外の終了・売切の終了の管理用）。
#   - 出品候補: この4グループは YS のブランドなしの preset の商品を新規の候補にしない（publish_ebay の TAKE_ONE_SQL）。
#   - 同じ商品をブランドなしのジョブとブランド別のジョブの両方が見たときは、ブランド別の preset を残す（scrape_worker）。
BRAND_PRESET_GROUPS = ("川島", "貴文", "谷川③", "谷川④")


def is_brand_preset_group(preset_group) -> bool:
    return (preset_group or "").strip() in BRAND_PRESET_GROUPS


def category_list_url(mall_base, category_id, brand_id, query) -> str:
    """モール全体のカテゴリー一覧の URL。brand_id があればブランドで絞った一覧（/category/{cid}/{brandid}/brand/。
    2026-12-16 カテゴリー一覧のブランドの絞り込みのリンクと同じ形）。query は urlencode 済みの文字列。"""
    bid = int(brand_id or 0)
    path = f"/category/{int(category_id)}/{bid}/brand/" if bid > 0 else f"/category/{int(category_id)}/list/"
    return f"{mall_base}{path}?{query}"


# ブランドで絞った一覧の「ブランド」の絞り込みに出る子ブランド（isChild=true。例 CITIZEN 883 の REGUNO（CITIZEN）52874、
# SEIKO 1058 の ALBA（SEIKO）2475。2026-12-16 公開ページで確認）。ブランドの一覧には子ブランドの商品も入る。
_CHILD_BRAND_RE = re.compile(
    r'"url":"https://shopping\.yahoo\.co\.jp/category/\d+/(\d+)/brand/[^"]*","isSelected":(?:true|false),'
    r'"isSsr":(?:true|false),"count":\d+,"rel":"[^"]*","isChild":true')


def child_brand_ids(html) -> set:
    """ブランドで絞った一覧のページの、子ブランドのID（絞り込みの isChild=true の行）。"""
    return {int(m.group(1)) for m in _CHILD_BRAND_RE.finditer(html or "")}


def brand_mismatch(item, brand_id, children=()):
    """ブランドで絞った一覧の商品が、そのブランド（か同じページの絞り込みに出た子ブランド）か。
    一致なら None、違えば詳細の文字列（保存しない）。brand_id が 0（ブランドなしの検索）なら照合しない。"""
    bid = int(brand_id or 0)
    if bid <= 0:
        return None
    got = item.get("brandId")
    try:
        got = int(got)
    except (TypeError, ValueError):
        return f"brandId={got!r}"
    return None if got == bid or got in children else f"brandId={got}≠{bid}"


def preset_to_write(job_preset, job_is_brand, existing_preset, existing_is_brand) -> str:
    """vendor_item.preset に書く preset。ブランドなしのジョブは、ブランド別の preset が付いた商品の preset を
    書き換えない（同じ商品が両方の一覧に出るため。書き換えると対象4アカウントの候補から外れる）。それ以外はジョブの preset。"""
    if not job_is_brand and existing_preset and existing_is_brand:
        return existing_preset
    return job_preset


def claim_flag(path):
    """同じ端末の複数プロセスからも一度だけ実行する。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.touch(exist_ok=False)
    except FileExistsError:
        return False
    return True


def access_pauses(path):
    """既存の端末別フラグから、在庫確認の最終489とYSが指定したアクセス再開時刻を読む。"""
    try:
        with path.open(encoding="ascii") as f:
            lines = f.readlines()
            if not lines:  # 旧版は空ファイルの更新時刻を使用
                return path.stat().st_mtime, 0
    except FileNotFoundError:
        return 0, 0
    latest = {"remaining": 0, "retry": 0}
    for line in lines:
        key, _, value = line.strip().partition(" ")
        if key in latest and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
            latest[key] = max(latest[key], float(value))
    return latest["remaining"], latest["retry"]


def record_access_pause(path, response, *, remaining_489=False):
    header = response.headers.get("Retry-After")
    now = time.time()
    until = 0
    if isinstance(header, str):
        value = header.strip()
        try:
            until = now + int(value) if value.isascii() and value.isdigit() else parsedate_to_datetime(value).timestamp()
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    if not remaining_489 and until <= now:
        return
    records = []
    if remaining_489:
        records.append(f"remaining {now}\n")
    elif path.exists() and path.stat().st_size == 0:
        records.append(f"remaining {path.stat().st_mtime}\n")
    if until > now:
        records.append(f"retry {until}\n")
    path.parent.mkdir(parents=True, exist_ok=True)
    # 追記により、同時に返った短い Retry-After が先に受けた長い期限を上書きしない。
    with path.open("a", encoding="ascii") as f:
        f.write("".join(records))


def jst_today():
    return datetime.now(timezone(timedelta(hours=9))).date()


def handling_days(days):
    if days is None or not 0 <= days <= MAX_DAYS:
        return None
    return 5 if days <= 3 else 10


def option_count(item):
    """色×サイズは末端の組み合わせを数える。売切れの選択肢も数に含む。"""
    quick = item.get("quickView")
    stock = quick.get("stock") if isinstance(quick, dict) else None

    def count(nodes):
        if not isinstance(nodes, list):
            return None
        total = 0
        for node in nodes:
            if not isinstance(node, dict) or not node.get("type"):
                return None
            children = node.get("items", [])
            n = count(children)
            if n is None:
                return None
            total += n or 1
        return total

    n = count(stock.get("items")) if isinstance(stock, dict) else None
    if n in (0, 1) and quick.get("isVariation") is True:
        return None  # 矛盾は詳細判定へ
    return n


def variant_reason(item, *, check_sku_stock=True):
    """空文字は単品。別URLの柄・色の切替はSKU数にかかわらず除外する。"""
    if item.get("multipleVariations"):
        return "別ページの選択肢あり"
    variants = item.get("individualItemList")
    if not isinstance(variants, list):
        return "SKU一覧不明"
    if not variants:
        return ""
    if len(variants) > 1:
        return "複数SKU"
    sku = variants[0]
    if not isinstance(sku, dict) or not sku.get("skuId"):
        return "SKU不明"
    stock = sku.get("stock") or {}
    delivery = sku.get("delivery") or {}
    if check_sku_stock and (stock.get("isAvailable") is not True
            or not isinstance(stock.get("quantity"), int) or stock["quantity"] <= 0):
        return "SKU在庫・配送未確定"
    if (stock.get("isReserveOverdraft")
            or sku.get("isPreOrder") or sku.get("needsReload") or delivery.get("isBackOrder")
            or delivery.get("shippingType") not in (None, "InStock")):
        return "SKU在庫・配送未確定"
    if not item.get("applicablePrice") or sku.get("price") not in (None, item["applicablePrice"]):
        return "SKU価格不一致"
    # 単一SKU。出品画像の有無・サイズは出品処理で商品画像から確認する。
    return ""


def _days_until(today, month, day):
    try:
        d = date(today.year, int(month), int(day))
        if d < today:
            if today.month != 12 or d.month != 1:
                return None
            d = d.replace(year=today.year + 1)
        return (d - today).days
    except ValueError:
        return None


def estimate_days(text, today=None, holidays=None):
    """到着は暦日。発送だけなら最も遅い発送日＋国内配送2日。"""
    today = today or jst_today()
    text = unicodedata.normalize("NFKC", text or "")
    if not text or any(k in text for k in ("入荷", "取り寄せ", "予約", "受注", "発送日情報なし")):
        return None
    if re.search(r"最短(?:今日|本日).*?お届け", text):
        return 0
    if re.search(r"最短明日.*?お届け", text):
        return 1
    arrival = re.search(r"最短\s*(\d{1,2})/(\d{1,2})(?:\([^)]*\))?\s*お届け", text)
    if arrival:
        return _days_until(today, *arrival.groups())
    dated = re.search(r"(\d{1,2})/(\d{1,2})(?:\([^)]*\))?(?:の間に|に|までに(?=発送(?:予定)?(?:$|[ (])))発送", text)
    if dated:
        days = _days_until(today, *dated.groups())
        return None if days is None else days + 2
    match = re.search(r"(\d+)\s*(?:営業)?日以内に発送", text)
    if match:
        days = int(match[1])
    elif re.fullmatch(r"(?:24時までの注文で)?翌日発送(?:\s*\(休業日を除く\))?", text.strip()):
        days = 1
    elif "当日発送" in text:
        days = 0
    else:
        return None
    if "休業日を除く" not in text and "営業日" not in text:
        return days + 2
    # YS の holidayList は1970-01-01からの日数。カレンダーがない一覧は土日で概算。
    elapsed = 0
    while days and elapsed <= MAX_DAYS:
        elapsed += 1
        d = today + timedelta(days=elapsed)
        closed = d.weekday() >= 5 if holidays is None else (d - date(1970, 1, 1)).days in holidays
        if not closed:
            days -= 1
    return elapsed + 2


def detail_days(item, today=None):
    today = today or jst_today()
    delivery = item.get("delivery") or {}
    dates = []
    for method in delivery.get("methodList") or []:
        value = str(method.get("shortestDate") or "")
        if not value:
            continue
        if not re.fullmatch(r"\d{8}", value):
            return None, "到着日形式不明"
        try:
            arrival = datetime.strptime(value, "%Y%m%d").date()
        except ValueError:
            return None, "到着日不正"
        if arrival < today or arrival > today + timedelta(days=365):
            return None, "到着日要再確認"
        dates.append(arrival)
    if dates:
        d = min(dates)
        return (d - today).days, f"最短{d.month}/{d.day}お届け"
    text = delivery.get("messageText") or ""
    holidays = delivery.get("holidayList")
    days = estimate_days(text, today, holidays)
    if ("休業日を除く" in text or "営業日" in text) and not isinstance(holidays, list):
        days = None
    return days, text[:64]


PREORDER_METHOD_NAME = "予約商品"
_RELEASE_DATE_RE = re.compile(r"発売予定日\s*:\s*(\d{4})/(\d{1,2})/(\d{1,2})")


def preorder_release_date(item, today=None):
    """
    明示的な予約商品なら、未来の発売予定日（date）を返す。そうでなければ None（2026-12-17）。
    実例（a-little/2027fo・2027ft、2026-12-16 実測）: shippingType=InStock・isBackOrder=false でも
      delivery.methodList = [{deliveryMethodName: "予約商品", shortestDate: null}]
      delivery.additionalText = "発売予定日：2026/12/28"（inventoryMessage=入荷待ち・messageText=発売して0〜2日後に発送予定）
    条件はすべて構造化された項目で、全部を満たす時だけ予約とする:
      配送方法の一覧が空でなく、どれも「予約商品」で最短到着日が無い／additionalText に暦として正しい発売予定日があり、
      今日より後（1年以内）。過去・今日の発売日、入荷待ちだけ、本文・説明のキーワード、納期の文言は見ない。
    """
    today = today or jst_today()
    delivery = item.get("delivery") if isinstance(item, dict) else None
    if not isinstance(delivery, dict):
        return None
    methods = delivery.get("methodList")
    if not isinstance(methods, list) or not methods:
        return None
    for method in methods:
        if (not isinstance(method, dict) or method.get("deliveryMethodName") != PREORDER_METHOD_NAME
                or method.get("shortestDate")):
            return None
    m = _RELEASE_DATE_RE.search(unicodedata.normalize("NFKC", str(delivery.get("additionalText") or "")))
    if not m:
        return None
    try:
        release = date(*map(int, m.groups()))
    except ValueError:
        return None
    if not today < release <= today + timedelta(days=366):
        return None
    return release


def policy_id(policies, lt):
    if lt not in (5, 10):
        raise ValueError("YSの納期が未確定")
    ids = [str(policies.get(n) or "").strip() for n in ("fulfillment_policy_id", "ys_lt10_policy_id")]
    if not all(x.isdecimal() and int(x) > 0 for x in ids) or ids[0] == ids[1]:
        raise ValueError("YS用LT5・LT10のポリシーIDが未設定または重複")
    return ids[0] if lt == 5 else ids[1]
