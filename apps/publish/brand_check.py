# -*- coding: utf-8 -*-
"""
出品前のブランド・他社モデル名の確認（2026-12-02 偽物ポリシー対策）。

背景（trx.policy_event の Counterfeit items 31件の調査）:
  - 腕時計に他社の商標・モデル名（SEIKO Speedmaster・TECHNOS Daytona・Seiko Datejust）を付けた出品が削除された。
  - ロエベの財布が "CHANEL ..."、ディオールのスカーフが "HERMES ..."、ジバンシーのプリセットのシャネルのイヤリング
    （Item Specifics の Brand はプリセットのブランド）が削除された。Brand・タイトル・実物のブランドが食い違うと偽物に見える。

1) other_model_reason: 腕時計で、日本語の商品名・英語タイトルに他社の有名モデル名（デイトナ・スピードマスター等）や
   オマージュの表記があり、プリセットのブランドがそのモデルの持ち主でなければ理由を返す。
   模倣品・商標の不適切な使用の疑いとして出品しない（モデル名を消して出品はしない）。
   一般的な機能名・形の言葉（Day-Date・Tank・Explorer・Chronograph など）は対象にしない。
2) brand_mismatch_reason: 商品名（日本語・英語）に主要ブランドがあるのに、プリセットのブランド（= Item Specifics の Brand）
   が書かれていなければ理由を返す（コラボ等でプリセットのブランドも書かれていれば対象外）。
   主要ブランドは下の BRAND_FAMILIES だけ（偽物が多いブランド・腕時計の主要ブランド）。
   プリセットのブランドの表記は BRAND_FAMILIES と mst.presets_brand（brand_name_ja・default_brand_en）から取る。
"""

from __future__ import annotations

import re
import time
import unicodedata
from typing import Dict, Iterable, List, Optional, Set, Tuple

# 主要ブランドの系列（同じ系列のサブブランドは同じブランドとみなす）。英字は大文字・アクセントなしで書く。
BRAND_FAMILIES: Dict[str, Tuple[str, ...]] = {
    "CHANEL": ("CHANEL", "シャネル"),
    "HERMES": ("HERMES", "エルメス"),
    "LOUIS VUITTON": ("LOUIS VUITTON", "VUITTON", "ヴィトン", "ビトン"),
    "GUCCI": ("GUCCI", "グッチ"),
    "DIOR": ("DIOR", "ディオール"),
    "PRADA": ("PRADA", "プラダ"),
    "MIU MIU": ("MIU MIU", "MIUMIU", "ミュウミュウ"),
    "CELINE": ("CELINE", "セリーヌ"),
    "LOEWE": ("LOEWE", "ロエベ"),
    "FENDI": ("FENDI", "フェンディ"),
    "BALENCIAGA": ("BALENCIAGA", "バレンシアガ"),
    "BOTTEGA VENETA": ("BOTTEGA", "ボッテガ"),
    "SAINT LAURENT": ("SAINT LAURENT", "YSL", "サンローラン"),
    "GIVENCHY": ("GIVENCHY", "ジバンシー", "ジバンシィ"),
    "VERSACE": ("VERSACE", "ヴェルサーチ"),
    "BURBERRY": ("BURBERRY", "バーバリー"),
    "FERRAGAMO": ("FERRAGAMO", "フェラガモ"),
    "GOYARD": ("GOYARD", "ゴヤール"),
    "CHROME HEARTS": ("CHROME HEARTS", "クロムハーツ"),
    "CARTIER": ("CARTIER", "カルティエ"),
    "TIFFANY": ("TIFFANY", "ティファニー"),
    "BVLGARI": ("BVLGARI", "BULGARI", "ブルガリ"),
    "VAN CLEEF & ARPELS": ("VAN CLEEF", "ヴァンクリーフ", "ヴァン クリーフ"),
    "ROLEX": ("ROLEX", "ロレックス"),
    "OMEGA": ("OMEGA", "オメガ"),
    "PATEK PHILIPPE": ("PATEK", "パテック"),
    "AUDEMARS PIGUET": ("AUDEMARS", "オーデマ"),
    "TAG HEUER": ("TAG HEUER", "タグホイヤー", "タグ ホイヤー"),
    "BREITLING": ("BREITLING", "ブライトリング"),
    "IWC": ("IWC",),
    "PANERAI": ("PANERAI", "パネライ"),
    "HUBLOT": ("HUBLOT", "ウブロ"),
    "JAEGER-LECOULTRE": ("JAEGER", "ジャガールクルト", "ジャガー ルクルト"),
    "MONTBLANC": ("MONTBLANC", "MONT BLANC", "モンブラン"),
    "SEIKO": ("SEIKO", "セイコー", "CREDOR", "クレドール", "ALBA", "アルバ"),
    "CITIZEN": ("CITIZEN", "シチズン", "WICCA", "ウィッカ"),
    "CASIO": ("CASIO", "カシオ", "G-SHOCK", "GSHOCK", "Gショック", "ジーショック", "BABY-G", "ベビーG", "OCEANUS", "オシアナス"),
    "ORIENT": ("ORIENT", "オリエント"),
}

# 主要ブランドの語でも、ブランドではない使い方（色・チェーンの形・地名など）
_NOT_BRAND_AFTER: Dict[str, str] = {
    "OMEGA": r"\s*(?:チェーン|ネックレス|ブレス|CHAIN|NECKLACE|BRACELET|リング|RING)",
    "TIFFANY": r"\s*(?:ブルー|BLUE|カラー|COLOR|ランプ|LAMP)",
    "ORIENT": r"(?:タル|AL\b|ALE?\b)",
    "CASIO": r"ペ",            # カシオペア（ポケモンカード）
    "SEIKO": r"ム",            # アルバム
}
_NOT_BRAND_BEFORE: Dict[str, str] = {
    "CELINE": r"(?<!エク)",    # エクセリーヌ（SEIKO）
}

# 腕時計の他社モデル名（持ち主の系列, 表記）。一般的な機能名・形・地名（Day-Date・Tank・Explorer・Monaco・Carrera・
# Constellation・Oyster 単独・Perpetual 等）は、他社の時計にも普通に使われるので入れない。
OTHER_MODELS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("ROLEX", ("デイトナ", "DAYTONA")),
    ("ROLEX", ("デイトジャスト", "DATEJUST", "DATE JUST", "DATE-JUST")),
    ("ROLEX", ("サブマリーナ", "SUBMARINER")),
    ("ROLEX", ("GMTマスター", "GMT-MASTER", "GMT MASTER")),
    ("ROLEX", ("ミルガウス", "MILGAUSS")),
    ("ROLEX", ("ヨットマスター", "YACHT-MASTER", "YACHTMASTER", "YACHT MASTER")),
    ("ROLEX", ("シードゥエラー", "SEA-DWELLER", "SEA DWELLER")),
    ("ROLEX", ("エアキング", "AIR-KING", "AIR KING")),
    ("ROLEX", ("オイスターパーペチュアル", "OYSTER PERPETUAL")),
    ("ROLEX", ("チェリーニ", "CELLINI")),
    ("OMEGA", ("スピードマスター", "SPEEDMASTER")),
    ("OMEGA", ("シーマスター", "SEAMASTER")),
    ("OMEGA", ("アクアテラ", "AQUA TERRA")),
    ("OMEGA", ("プラネットオーシャン", "PLANET OCEAN")),
    ("CARTIER", ("サントス", "SANTOS")),
    ("CARTIER", ("パンテール", "PANTHERE")),
    ("CARTIER", ("バロンブルー", "BALLON BLEU")),
    ("PATEK PHILIPPE", ("ノーチラス", "NAUTILUS")),
    ("PATEK PHILIPPE", ("アクアノート", "AQUANAUT")),
    ("PATEK PHILIPPE", ("カラトラバ", "CALATRAVA")),
    ("AUDEMARS PIGUET", ("ロイヤルオーク", "ROYAL OAK")),
    ("BREITLING", ("ナビタイマー", "NAVITIMER")),
    ("BREITLING", ("クロノマット", "CHRONOMAT")),
    ("PANERAI", ("ルミノール", "LUMINOR")),
    ("PANERAI", ("ラジオミール", "RADIOMIR")),
    ("HUBLOT", ("ビッグバン", "BIG BANG")),
    ("IWC", ("ポルトギーゼ", "PORTUGIESER")),
    ("JAEGER-LECOULTRE", ("レベルソ", "REVERSO")),
)
# オマージュ（他社の時計に似せた商品）の表記。腕時計だけ。
_HOMAGE_RE = re.compile(r"オマージュ|HOMAGE|似\s*[)）]|[(（]\s*似|ロレックス\s*(?:風|タイプ|調)|オメガ\s*(?:風|タイプ|調)")


def norm(text: str) -> str:
    """NFKC・大文字・アクセントなし（HERMÈS → HERMES）。"""
    s = unicodedata.normalize("NFKC", text or "")
    # アクセントを外すのはラテン文字だけ（カタカナの濁点は残す）
    out = []
    for ch in s:
        if "À" <= ch <= "ɏ":
            ch = "".join(c for c in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(c))
        out.append(ch)
    return "".join(out).upper()


def _alias_re(alias: str) -> str:
    a = norm(alias)
    body = r"[\s\-・]*".join(re.escape(part) for part in re.split(r"[\s\-・]+", a) if part)
    if re.match(r"^[A-Z0-9]", a):
        # 英字は単語の途中に当たらないよう前後を英字以外にする（"DIOR" が "DIORAMA" に当たらない）
        return r"(?<![A-Z])" + body + r"(?![A-Z])"
    return body


def _family_pattern(key: str, aliases: Iterable[str]) -> "re.Pattern[str]":
    after = _NOT_BRAND_AFTER.get(key)
    before = _NOT_BRAND_BEFORE.get(key, "")
    alts = "|".join(_alias_re(a) for a in aliases)
    if after:
        return re.compile(f"{before}(?:{alts})(?!{after})")
    return re.compile(f"{before}(?:{alts})")


_FAMILY_RES: Dict[str, "re.Pattern[str]"] = {k: _family_pattern(k, v) for k, v in BRAND_FAMILIES.items()}
_MODEL_RES: Tuple[Tuple[str, str, "re.Pattern[str]"], ...] = tuple(
    (owner, names[0], re.compile("|".join(_alias_re(n) for n in names))) for owner, names in OTHER_MODELS
)


def brands_in(text: str) -> Set[str]:
    """文字列に書かれている主要ブランド（系列名）。"""
    s = norm(text)
    return {k for k, rx in _FAMILY_RES.items() if rx.search(s)}


def family_of(brand_en: str) -> Optional[str]:
    """プリセットのブランド（default_brand_en）の系列。主要ブランドでなければ None。"""
    found = brands_in(brand_en)
    return next(iter(found)) if len(found) == 1 else None


# mst.presets_brand の表記（default_brand_en → {default_brand_en, brand_name_ja}）。起動後に1回読む（15分で読み直す）。
_ALIAS_CACHE: Dict[str, Set[str]] = {}
_ALIAS_LOADED_AT = 0.0
_ALIAS_TTL = 900.0


def load_brand_aliases(conn) -> Dict[str, Set[str]]:
    global _ALIAS_CACHE, _ALIAS_LOADED_AT
    if _ALIAS_CACHE and time.time() - _ALIAS_LOADED_AT < _ALIAS_TTL:
        return _ALIAS_CACHE
    out: Dict[str, Set[str]] = {}
    with conn.cursor() as cur:
        cur.execute(
            "SELECT default_brand_en, brand_name_ja FROM mst.presets_brand "
            "WHERE default_brand_en IS NOT NULL AND default_brand_en <> N''"
        )
        for en, ja in cur.fetchall():
            key = norm(en).strip()
            s = out.setdefault(key, set())
            s.add(str(en).strip())
            if ja and str(ja).strip():
                s.add(str(ja).strip())
    _ALIAS_CACHE, _ALIAS_LOADED_AT = out, time.time()
    return out


def _compact(s: str) -> str:
    return re.sub(r"[\s\-・.&'’]+", "", norm(s))


def _preset_names(preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]]) -> Set[str]:
    return {preset_brand_en} | set((aliases or {}).get(norm(preset_brand_en).strip(), set()))


def preset_brand_written(text: str, preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]] = None) -> bool:
    """
    プリセットのブランドが文字列に書かれているか（主要ブランドの系列・mst.presets_brand の表記）。
    表記全体のほか、2語以上の表記はいちばん長い語（4文字以上）でもよい（"S.T.Dupont" → DUPONT）。
    """
    fam = family_of(preset_brand_en)
    if fam and fam in brands_in(text):
        return True
    c = _compact(text)
    for n in _preset_names(preset_brand_en, aliases):
        cn = _compact(n)
        if len(cn) >= 2 and cn in c:
            return True
        words = [w for w in re.split(r"[\s\-・.&'’＆]+", norm(n)) if w]
        if len(words) >= 2:
            longest = max(words, key=len)
            if len(longest) >= 4 and longest in c:
                return True
    return False


def has_japanese_name(preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]] = None) -> bool:
    """
    プリセットのブランドの日本語表記が分かるか（主要ブランドの系列か、mst.presets_brand.brand_name_ja がカナ・漢字）。
    分からないブランド（brand_name_ja も英字の Waterman・swatch 等）は、日本語の商品名では不一致を判断しない
    （「ウォーターマン」と書かれていても照合できず、別ブランドとのコラボ・まとめ売りを誤って止めるため）。
    英語タイトルの判定（翻訳の後）で確認する。
    """
    if family_of(preset_brand_en):
        return True
    return any(re.search(r"[぀-ヿ一-鿿]", n or "") for n in _preset_names(preset_brand_en, aliases))


def brand_mismatch_reason(text: str, preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]] = None,
                          label: str = "商品名") -> Optional[str]:
    """
    text（日本語の商品名 または 英語タイトル）に主要ブランドが書かれているのに、プリセットのブランド
    （= Item Specifics の Brand）が書かれていなければ理由を返す。プリセットのブランドが無い・トレカ等は呼ばない。
    """
    if not preset_brand_en or not text:
        return None
    if label.startswith("日本語") and not has_japanese_name(preset_brand_en, aliases):
        return None
    found = brands_in(text)
    if not found:
        return None
    fam = family_of(preset_brand_en)
    if fam and fam in found:
        return None
    if preset_brand_written(text, preset_brand_en, aliases):
        return None
    return f"{label}のブランド（{'・'.join(sorted(found))}）がプリセットのブランド（{preset_brand_en}）と違う"


def other_model_reason(text: str, preset_brand_en: str, category_group: str, label: str = "商品名") -> Optional[str]:
    """腕時計の他社モデル名・オマージュ表記（プリセットのブランドがモデルの持ち主なら対象外）。"""
    if category_group != "腕時計" or not text:
        return None
    s = norm(text)
    own = family_of(preset_brand_en or "")
    for owner, name, rx in _MODEL_RES:
        if owner == own:
            continue
        m = rx.search(s)
        if m:
            return f"{label}に他社（{owner}）のモデル名「{m.group(0)}」"
    m = _HOMAGE_RE.search(s)
    if m:
        return f"{label}にオマージュ・類似品の表記「{m.group(0)}」"
    return None
