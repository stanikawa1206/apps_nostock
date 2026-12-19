# -*- coding: utf-8 -*-
"""
無線対応の腕時計の FCC ID（2026-12-17。全アカウント・今後追加するアカウントも対象）。

eBay は無線（Bluetooth・Wi-Fi・セルラー等）で電波を出す機器に有効な FCC ID を求める
（https://www.ebay.com/help/policies/prohibited-restricted-items/electronic-equipment-policy?id=4302 ・
 https://www.ebay.com/sellercenter/resources/fcc-id「FCC ID field」。無い出品は米国で非表示・作成/修正/再出品不可になりうる）。
FCC ID を確かめられない無線対応の腕時計は出品しない（保留）。無線の無い腕時計（機械式・クォーツ・電波受信だけの電波時計）は従来どおり。

マスター: nostock.mst.fcc_id（brand, model, fcc_id, source_url, checked_at の5列。brand+model で一意）
  - brand・model は normalize_brand / normalize_model で正規化した値で登録し、完全一致で引く。
  - model は「その型番だけで FCC ID が1つに決まる」もの（Apple・Garmin は認証型番 A2999・A04452 等、
    CASIO はベース型番のうち一意と証明できたものだけ）。販売名（Apple Watch Series 9 45mm 等）は登録しない。
  - 登録・変更は apps/publish/sql/apply_fcc_id_master_*.py（既存の行は上書きしない）。
判定（出品前・翻訳より前。publish_ebay.heavy_check_detail）:
  1) wireless_reason: 無線対応か（スマートウォッチの語・Bluetooth 等の語・無線のブランド・CASIO の Bluetooth 系の型番）
  2) candidate_models: 商品名（無ければ説明文）から型番の候補（Apple は A番号、Garmin は A0xxxx、他は販売型番とベース型番）
  3) マスターを完全一致で引き、FCC ID が1つに決まれば出品（eBay の Item Specifics「FCC ID」に入れる）。
  4) マスターに1つも無ければ apps/common/fcc_lookup.research で自動確認（FCC_AUTO_LOOKUP=1 の時だけ。2026-12-18:
     商品画像の現物の FCC 表示で型番と FCC ID が同じ表示に明瞭に読め、商品の型番と一致する時だけ。説明文の FCC ID・
     外部サイトの Model 欄だけでは決めない。Apple・Garmin の認証型番はマスターに登録、それ以外はこの商品だけ）。
     決まらなければ保留（理由を 出品状況詳細 に記録）。DB の障害は保留も書かずに見送る（fail closed）。
仕入先の説明文の「FCC ID: …」・画像の読み取り・AI の推測は、認証記録を引く候補にだけ使い、それだけでは決めない。
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

HOLD_HEAD = "保留(FCC ID未確認)"     # 既存（2026-12-07 谷川④）と同じ表記。TAKE_ONE_SQL で再確認まで候補から外す
RECHECK_DAYS = 7                    # 保留の商品を再確認するまでの日数（マスターに追加があれば、その時点で再確認）
MASTER_TABLE = "mst.fcc_id"

OK = "OK"                 # FCC ID が決まった
HOLD = "HOLD"             # 無線対応だが FCC ID が決まらない（出品しない）
NOT_WIRELESS = "NOT_WIRELESS"
CHECK_FAILED = "CHECK_FAILED"   # DB の障害等で照合できなかった（出品も保留の記録もしない）

# ------------------------------------------------------------------
# 正規化
# ------------------------------------------------------------------
# ブランドの別名（キーは NFKC・大文字・空白/ハイフン/ピリオド/アンダースコア除去）。サブブランドは製造元に寄せる
BRAND_ALIASES = {
    "CASIO": "CASIO", "カシオ": "CASIO", "GSHOCK": "CASIO", "ジーショック": "CASIO", "BABYG": "CASIO",
    "ベビーG": "CASIO", "EDIFICE": "CASIO", "エディフィス": "CASIO", "PROTREK": "CASIO", "プロトレック": "CASIO",
    "OCEANUS": "CASIO", "オシアナス": "CASIO", "GSTEEL": "CASIO",
    "APPLE": "APPLE", "アップル": "APPLE", "APPLEWATCH": "APPLE",
    "GARMIN": "GARMIN", "ガーミン": "GARMIN",
}
_BRAND_STRIP = re.compile(r"[\s\-_.・]+")
_MODEL_OK = re.compile(r"^[A-Z0-9][A-Z0-9\-/.]{0,48}[A-Z0-9]$|^[A-Z0-9]$")
FCC_ID_RE = re.compile(r"^(?:[A-Z0-9]{3}|2[A-Z0-9]{4})-?[A-Z0-9][A-Z0-9\-]{0,13}$")


def _nfkc_upper(s: Optional[str]) -> str:
    return unicodedata.normalize("NFKC", s or "").upper().strip()


def normalize_brand(s: Optional[str]) -> str:
    """ブランドの正規化（NFKC・大文字・空白等の除去・別名）。空なら ''。"""
    key = _BRAND_STRIP.sub("", _nfkc_upper(s))
    return BRAND_ALIASES.get(key, key)


def normalize_model(s: Optional[str]) -> str:
    """型番の正規化（NFKC・大文字・空白除去。ハイフンは残す）。型番として不正な文字があれば ''。"""
    m = re.sub(r"\s+", "", _nfkc_upper(s))
    m = re.sub(r"[‐‑‒–—―ー－]", "-", m)
    return m if _MODEL_OK.match(m) else ""


def normalize_fcc_id(s: Optional[str]) -> str:
    v = re.sub(r"\s+", "", _nfkc_upper(s))
    return v if FCC_ID_RE.match(v) else ""


def master_row_error(brand, model, fcc_id, source_url, checked_at=None) -> Optional[str]:
    """マスターに登録する行の誤り（正規化済みでない・書式・根拠URL）。登録スクリプトと読み込みの両方で使う。"""
    if not brand or normalize_brand(brand) != brand:
        return f"brand が正規化済みでない {brand!r}（{normalize_brand(brand)!r}）"
    if not model or normalize_model(model) != model:
        return f"model が正規化済みでない {model!r}（{normalize_model(model)!r}）"
    if not fcc_id or normalize_fcc_id(fcc_id) != fcc_id:
        return f"FCC ID の書式でない {fcc_id!r}"
    if not re.match(r"^https://[^\s]+$", source_url or ""):
        return f"根拠URL が https でない {source_url!r}"
    return None


# ------------------------------------------------------------------
# 1) 無線対応か
# ------------------------------------------------------------------
_KATA = "ァ-ヶー"
_WIRELESS_WORD = re.compile(
    r"bluetooth|ブルートゥース|ブルートゥ―ス|スマートフォンリンク|スマホリンク|モバイルリンク|スマホ連携|スマートフォン連携"
    r"|アプリ連携|wi-?fi|ワイファイ|セルラー|cellular|lte(?![a-z])|esim|nfc(?![a-z])|suica|felica|ペアリング"
)
# 無線のブランド（腕時計グループの商品で、このブランドなら無線対応として扱う）
_WIRELESS_BRANDS = {"APPLE", "GARMIN", "FITBIT", "AMAZFIT", "HUAWEI", "XIAOMI", "SUUNTO", "POLAR", "COROS",
                    "WITHINGS", "TICWATCH", "MOBVOI", "GOOGLE", "SAMSUNG", "OPPO", "HUAMI"}
_WIRELESS_BRAND_WORD = re.compile(
    r"apple ?watch|アップル ?ウォッチ|garmin|ガーミン|fitbit|フィットビット|amazfit|アマズフィット|suunto|スント"
    r"|coros|カロス|polar(?![a-z])|ポラール|galaxy ?watch|pixel ?watch|ticwatch|huawei ?watch|xiaomi|シャオミ|mi ?band")
# CASIO の Bluetooth 対応の型番の系列（ベース型番の先頭）。2026-12 時点の CASIO 公式の Bluetooth 対応機種の一覧
# （world.casio.com/ce/BLE/）の系列から。この系列なら商品名に Bluetooth の記載が無くても無線対応として扱う
_CASIO_BT_MODEL = re.compile(
    r"^(?:GBA|GBD|GBX|GBM|GBD-H|ECB|EQB|ABL|OCW-[ST]|DW-H|DW-B|"
    r"(?:G|GA|GM|GMA|GMD|GMW|GW|GWG|GWF|GWR|GST|GG|GR|GPR|GBR|MRG|MTG|MSG|GMS|GMC|BGA|BSA|MSA|GA|LWA|PRW|PRT|PRB|"
    r"WSD|OCW|EQW|ECW|BGD|GD)-B)-?\d", re.I)
# 上の系列に入るが、無線（電波を出す機能）が無いと確認できたベース型番（完全一致だけ。2026-12-18 確認）。
#   OCW-T2600: 電波受信だけ（Bluetooth 非搭載）。OCW-T200 は Bluetooth 搭載なので入れない。
# OCW-S・OCW-T のその他の型番は不明なので従来どおり無線対応として扱い、マスターに無ければ保留する。
# 商品名・説明文に Bluetooth 等の明記があれば、この表より明記を優先する（無線対応）。
_CASIO_NON_WIRELESS_BASE = {"OCW-T2600"}
_NO_WIRELESS = re.compile(r"(bluetooth|ブルートゥース|無線)\s*(機能)?\s*(なし|無し|非搭載|非対応|無)")


def _clean_desc(s: Optional[str]) -> str:
    return re.sub(r"#\S+", " ", unicodedata.normalize("NFKC", s or "").lower())


def wireless_reason(title_jp: Optional[str], description: Optional[str] = None, brand: Optional[str] = None,
                    smartwatch_why: Optional[str] = None) -> Optional[str]:
    """
    無線（電波を出す機能）対応の腕時計と分かればその理由。分からなければ None（従来どおり出品する）。
    電波時計（受信だけ）・GPS（受信だけ）は無線対応にしない。説明文はハッシュタグを除いて Bluetooth 等の語だけを見る。
    """
    if smartwatch_why:
        return smartwatch_why
    t = unicodedata.normalize("NFKC", title_jp or "").lower()
    if _NO_WIRELESS.search(t):
        return None
    m = _WIRELESS_WORD.search(t)
    if m:
        return f"商品名に「{m.group(0)}」"
    m = _WIRELESS_BRAND_WORD.search(t)
    if m:
        return f"商品名に無線のブランド「{m.group(0)}」"
    b = normalize_brand(brand)
    if b in _WIRELESS_BRANDS:
        return f"無線のブランド（{b}）"
    if b == "CASIO" or re.search(r"casio|カシオ|g-?shock|edifice|protrek|baby-?g", t):
        for base, _full in _sales_models(title_jp):
            if base in _CASIO_NON_WIRELESS_BASE:   # 無線が無いと確認済み（説明文の Bluetooth の明記は下で見る）
                continue
            if _CASIO_BT_MODEL.match(base):
                return f"CASIO の Bluetooth 系の型番「{base}」"
    d = _clean_desc(description)
    if d and not _NO_WIRELESS.search(d):
        m = re.search(r"bluetooth|ブルートゥース|スマートフォンリンク|モバイルリンク", d)
        if m:
            return f"説明文に「{m.group(0)}」"
    return None


# ------------------------------------------------------------------
# 2) 型番の候補
# ------------------------------------------------------------------
_APPLE_A = re.compile(r"(?<![A-Z0-9])A(\d{4})(?![A-Z0-9])")
_GARMIN_A = re.compile(r"(?<![A-Z0-9])A(0\d{4})(?![A-Z0-9])")
_FCC_ID_IN_TEXT = re.compile(r"(?<![A-Z0-9])(?:BCG|IPH)\s*-?\s*[A-Z0-9]+")
# 販売型番（GBA-900-1AJF・GW-B5600HR-1JF・ECB-2000YDC-1BJF・EQB-1300D-2ADF）。末尾の「-数字+英数字」は色・地域の記号
_SALES_MODEL = re.compile(
    r"(?<![A-Z0-9\-])([A-Z]{1,5}-?[A-Z]{0,2}\d{2,5}[A-Z]{0,4})(?:-(\d[A-Z0-9]{1,6}))?(?![A-Z0-9])")
# 型番に見えるが型番ではない語（容量・サイズ・年・規格・FCC/IC/CMIIT の番号の一部）
_NOT_MODEL = re.compile(r"^(?:\d+|[A-Z]?\d+(?:MM|CM|GB|MAH|BAR|ATM|M)|R\d{3}|IC\d+|BBQ[A-Z0-9]+|IPH\d+|BCG\w*|"
                        r"SERIES\d+|SE\d*|GEN\d+|USB\w*|LTE\d*)$")


def _sales_models(text: Optional[str]) -> List[Tuple[str, str]]:
    """[(ベース型番, 販売型番)]（重複なし・出現順）。"""
    t = _nfkc_upper(text)
    t = re.sub(r"[‐‑‒–—―ー－]", "-", t)
    out, seen = [], set()
    for m in _SALES_MODEL.finditer(t):
        base = normalize_model(m.group(1))
        if not base or _NOT_MODEL.match(base.replace("-", "")) or not re.search(r"[A-Z]", base):
            continue
        full = normalize_model(f"{m.group(1)}-{m.group(2)}") if m.group(2) else base
        if (base, full) not in seen:
            seen.add((base, full))
            out.append((base, full))
    return out


@dataclass
class Candidates:
    brand: str
    models: List[str] = field(default_factory=list)       # 引く型番（正規化済み・重複なし）
    groups: List[List[str]] = field(default_factory=list) # 商品の数（同じ商品の販売型番とベース型番は1グループ）
    where: str = ""


def candidate_models(brand: Optional[str], title_jp: Optional[str], description: Optional[str] = None) -> Candidates:
    """
    マスターを引く型番の候補。Apple は A番号（A2999 等）、Garmin は A0xxxx、それ以外は商品名の販売型番とベース型番。
    商品名に無ければ説明文から（Apple・Garmin の A番号は説明文にだけ書かれることが多い）。
    """
    b = normalize_brand(brand)
    sources = (("商品名", title_jp), ("説明文", description))
    for where, text in sources:
        t = _nfkc_upper(text)
        if not t:
            continue
        if b in ("APPLE", "GARMIN"):
            # FCC ID（BCG-A2999・IPH-04452）の末尾を型番として拾わない（2026-12-18。末尾から型番を推測しない）
            t = _FCC_ID_IN_TEXT.sub(" ", t)
        if b == "APPLE":
            ms = list(dict.fromkeys("A" + x for x in _APPLE_A.findall(t)))
            groups = [[m] for m in ms]
        elif b == "GARMIN":
            ms = list(dict.fromkeys("A" + x for x in _GARMIN_A.findall(t)))
            groups = [[m] for m in ms]
        else:
            if where == "説明文":   # 一般の型番は説明文の他の商品・番号と混ざりやすいので商品名だけ
                break
            pairs = _sales_models(t)
            groups, ms = [], []
            for base, full in pairs:
                g = list(dict.fromkeys([full, base]))
                groups.append(g)
                ms.extend(x for x in g if x not in ms)
        if ms:
            return Candidates(b, ms, groups, where)
    return Candidates(b, [], [], "")


# ------------------------------------------------------------------
# 3) マスターの照合
# ------------------------------------------------------------------
LOOKUP_SQL = "SELECT brand, model, fcc_id, source_url FROM mst.fcc_id WHERE brand = ? AND model IN ({})"


def lookup_master(conn, brand: str, models: Sequence[str]) -> Dict[str, Tuple[str, str]]:
    """{model: (fcc_id, source_url)}。正規化済みでない行・書式の誤りのある行は使わない。"""
    if not brand or not models:
        return {}
    out = {}
    with conn.cursor() as cur:
        cur.execute(LOOKUP_SQL.format(", ".join("?" * len(models))), brand, *models)
        for r in cur.fetchall():
            if master_row_error(r[0], r[1], r[2], r[3]) is None:
                out[r[1]] = (r[2], r[3])
    return out


@dataclass
class Result:
    status: str
    reason: str = ""
    fcc_id: str = ""
    model: str = ""
    source_url: str = ""
    wireless: str = ""


def decide(brand: Optional[str], cands: Candidates, hits: Dict[str, Tuple[str, str]], wireless: str) -> Result:
    """候補とマスターの命中から FCC ID を1つに決める。決まらなければ HOLD（理由つき）。"""
    if not cands.brand:
        return Result(HOLD, "ブランド不明", wireless=wireless)
    if not cands.models:
        need = "認証型番（A番号）" if cands.brand in ("APPLE", "GARMIN") else "型番"
        return Result(HOLD, f"{cands.brand} の{need}が商品名・説明文に無い", wireless=wireless)
    # 商品（グループ）ごとに命中を1つに絞る（販売型番の命中を優先し、無ければベース型番）
    per_group = []
    for g in cands.groups:
        gh = [(m, hits[m]) for m in g if m in hits]
        per_group.append(gh[0] if gh else None)
    hit_groups = [x for x in per_group if x]
    if not hit_groups:
        return Result(HOLD, f"マスター未登録 {cands.brand} {'/'.join(cands.models[:6])}（{cands.where}）",
                      wireless=wireless)
    fccs = {h[1][0] for h in hit_groups}
    if len(fccs) > 1:
        return Result(HOLD, f"型番ごとに FCC ID が違う {[(h[0], h[1][0]) for h in hit_groups]}", wireless=wireless)
    # 命中しない別の型番がある（別の商品・同梱・型番の取り違えの可能性）→ 決めない
    others = [g[0] for g, x in zip(cands.groups, per_group) if x is None]
    if others:
        return Result(HOLD, f"マスター未登録の型番も記載 {others[:4]}（命中 {hit_groups[0][0]}）", wireless=wireless)
    m, (fcc, src) = hit_groups[0]
    return Result(OK, f"マスター {cands.brand} {m}", fcc, m, src, wireless)


def resolve(conn, brand: Optional[str], title_jp: Optional[str], description: Optional[str] = None,
            smartwatch_why: Optional[str] = None, images: Sequence[str] = (), researcher=None) -> Result:
    """
    出品前の判定。conn の障害は CHECK_FAILED（呼び出し側は出品も保留の記録もしない）。
    researcher（apps/common/fcc_lookup.research）を渡すと、マスターに1つも無かった時だけ自動確認する
    （命中したら即利用。複数の ID・未登録の型番も記載等の曖昧な時は自動確認せず保留）。
    監査（audit_fcc_id_listings.py）は researcher を渡さない（読み取りだけ）。
    """
    w = wireless_reason(title_jp, description, brand, smartwatch_why)
    if not w:
        return Result(NOT_WIRELESS)
    cands = candidate_models(brand, title_jp, description)
    if not cands.models:
        return decide(brand, cands, {}, w)
    try:
        hits = lookup_master(conn, cands.brand, cands.models)
    except Exception as e:  # noqa: BLE001  DB の障害・表が無い等。出品しない（fail closed）
        return Result(CHECK_FAILED, f"FCC ID マスターを照合できない: {type(e).__name__}: {str(e)[:150]}", wireless=w)
    res = decide(brand, cands, hits, w)
    if res.status != HOLD or hits or researcher is None:
        return res
    try:
        found = researcher(conn, cands, title_jp, description, images, w)
    except Exception as e:  # noqa: BLE001  登録の DB 障害等。出品しない（fail closed）
        return Result(CHECK_FAILED, f"FCC ID の自動確認の失敗: {type(e).__name__}: {str(e)[:150]}", wireless=w)
    if found.status == HOLD:
        found.reason = f"{res.reason} / {found.reason}"[:400]
    return found


# ------------------------------------------------------------------
# スマートウォッチ（eBay 178893）の必須項目（マスターには持たない。商品名とブランドから決まる時だけ）
# ------------------------------------------------------------------
_OS_BY_BRAND = {"APPLE": ["iOS - Apple"], "GARMIN": ["Android", "iOS - Apple"]}
_CASE_SIZE = re.compile(r"(?<!\d)(3\d|4\d|5\d)\s?mm(?![a-z])", re.I)
_BAND = [
    (re.compile(r"フルオロエラストマー|fluoroelastomer"), "Fluoroelastomer"),
    (re.compile(r"シリコン|silicone|スポーツバンド|sport ?band|ラバー|rubber"), "Silicone"),
    (re.compile(r"ナイロン|nylon|スポーツループ|sport ?loop|ループ"), "Nylon"),
    (re.compile(r"レザー|leather|革"), "Leather"),
    (re.compile(r"ステンレス|stainless|ミラネーゼ|milanese|メタルバンド|metal ?band|チタン|titanium"), "Stainless Steel"),
]


def smartwatch_specifics(brand: Optional[str], title_jp: Optional[str], res: Result):
    """(specifics, None) か (None, 保留の理由)。178893 の Case Size・Band Material・Compatible Operating System。"""
    b = normalize_brand(brand)
    os_list = _OS_BY_BRAND.get(b)
    if not os_list:
        return None, f"178893 の Compatible Operating System を決められない（{b}）"
    t = unicodedata.normalize("NFKC", title_jp or "").lower()
    sizes = set(_CASE_SIZE.findall(t))
    if len(sizes) != 1:
        return None, f"178893 の Case Size を商品名から1つに決められない（{sorted(sizes)}）"
    bands = {v for rx, v in _BAND if rx.search(t)}
    if len(bands) != 1:
        return None, f"178893 の Band Material を商品名から1つに決められない（{sorted(bands)}）"
    return {"fcc_id": res.fcc_id, "model": res.model, "model_number": res.model, "region": "",
            "case_size": f"{sizes.pop()} mm", "band_material": bands.pop(), "compatible_os": list(os_list)}, None
