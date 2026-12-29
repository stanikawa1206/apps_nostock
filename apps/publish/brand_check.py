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
    """NFKC・大文字・アクセントなし（HERMÈS → HERMES）。度の記号の揺れ（4゜C・4˚C・4ºC）は ° にそろえる。"""
    s = re.sub(r"[゜˚º]", "°", text or "")
    s = unicodedata.normalize("NFKC", s)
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
    for en, names in EXTRA_ALIASES.items():
        key = norm(en).strip()
        if key in out:
            out[key].update(names)
    _ALIAS_CACHE, _ALIAS_LOADED_AT = out, time.time()
    return out


# mst.presets_brand の brand_name_ja に無い表記（カナ表記・よく使われる略称・製品ライン）。2026-12-04 出品中の商品で確認したもの。
# 製品ライン（プロマスター・クルトガ等）はプリセットのブランドが書かれているかの判定に使う。
EXTRA_ALIASES: Dict[str, Tuple[str, ...]] = {
    "4°C": ("ヨンドシー", "ヨンドシ"),
    "Tsuchiya Kaban": ("土屋鞄",),
    "Fujifilm": ("FUJIFILM", "富士フイルム", "フジフイルム", "フジフィルム", "Fujinon", "フジノン"),
    "Panasonic": ("LUMIX", "ルミックス", "LEICA DG"),
    "COSINA": ("Voigtlander", "フォクトレンダー"),
    "Citizen": ("シチズン", "Promaster", "プロマスター", "MIYOTA", "ミヨタ"),
    "UNIVERSAL GENEVE": ("ユニバーサル・ジュネーブ",),
    "MITSUBISHI PENCIL": ("uni-ball", "uniball", "ユニボール", "Jetstream", "ジェットストリーム", "Kurutoga", "クルトガ",
                          "POSCA", "ポスカ"),
    "Olympus": ("OM Digital", "OMデジタル"),
    "PILOT": ("パイロット", "Dr. Grip", "ドクターグリップ", "Custom Heritage", "カスタムヘリテイジ", "Custom Grandee",
              "カスタムグランディー", "Hi-Tec-C", "ハイテックC", "FRIXION", "フリクション"),
    "Pentel": ("ぺんてる", "ペンテル", "Orenz", "オレンズ"),
    "Zebra": ("ゼブラ", "SHARBO", "シャーボ", "Sarasa", "サラサ"),
    "Pentax": ("Takumar", "タクマー", "Asahi", "アサヒ"),
    "Canon": ("キャノン",),
    "ZEISS": ("Carl Zeiss", "ツァイス", "Distagon", "ディスタゴン", "Sonnar", "ゾナー", "Planar", "プラナー",
              "Tessar", "テッサー", "Batis", "Loxia", "Milvus", "Otus"),
    "CASIO": ("カシオ",),
    "SEIKO": ("セイコー",),
    "Parker": ("パーカー",),
    "Waterman": ("ウォーターマン",),
    "Lamy": ("ラミー",),
    "Sailor": ("セーラー万年筆",),
    "Cross": ("クロス",),
    "Dunhill": ("ダンヒル",),
    "swatch": ("スウォッチ",),
    "Hamilton": ("ハミルトン",),
    "LONGINES": ("ロンジン",),
    "TISSOT": ("ティソ",),
    "Rado": ("ラドー",),
    "MIDO": ("ミドー",),
    "NIXON": ("ニクソン",),
    "S.T.Dupont": ("デュポン", "エス・テー・デュポン"),
    "Dolce & Gabbana": ("D&G", "ドルガバ"),
    "EMPORIO ARMANI": ("アルマーニ",),
}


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


# ---------------------------------------------------------------------------------------------
# 取り扱い中の全ブランド（mst.presets_brand の default_brand_en・brand_name_ja）での判定（2026-12-04）
# 以前は BRAND_FAMILIES（約50）だけだったため、Waterman の万年筆が Montblanc のプリセット（Brand=Montblanc）で、
# Tory Burch の財布が英語タイトル "COACH ..." のまま出品されていた。
# ---------------------------------------------------------------------------------------------
# ブランド名でも一般の語・素材・柄・産地として普通に使われる表記は、「別のブランド」としては数えない
# （プリセットのブランドが書かれているかの判定 preset_brand_written では使う）。
_GENERIC_NAMES = frozenset(norm(x) for x in (
    "Cross", "クロス", "Platinum", "プラチナ", "Crocodile", "クロコダイル", "Sakura", "Zebra", "ゼブラ",
    "KNOT", "ノット", "HARE", "ハレ", "Uni", "ユニ", "GUESS", "ゲス", "WIRED", "SHARP", "シャープ",
    "familiar", "ファミリア", "René", "ルネ", "Seria", "セリア", "HP", "m+", "AURORA", "Apple", "アップル",
    "Sailor", "セーラー", "Supreme", "ROOT CO.", "ルート", "ete", "Swarovski", "スワロフスキー",
    "パーカー", "Asahi", "アサヒ", "MIYOTA", "ミヨタ", "Sarasa", "サラサ",
    "Tochigi Leather", "栃木レザー", "Imabari Towel", "今治タオル", "Crocodile", "Dakota", "BEAMS",
    "Disney", "ディズニー", "Pokemon", "ポケモン", "SNOOPY", "スヌーピー", "Hello Kitty", "ハローキティ",
    "MOOMIN", "ムーミン", "miffy", "ミッフィー", "Chiikawa", "ちいかわ", "Sanrio", "サンリオ", "San-X", "サンエックス",
    "Starbucks", "スターバックス", "Mercedes-Benz", "メルセデスベンツ", "Kenelephant", "ケンエレファント",
))
# キャラクター・企業ロゴ（ディズニー等）は他社商品のモチーフ・コラボ・ノベルティにも書かれるので数えない。

# 語の後ろがこれなら、そのブランドではない（"Pilot Watch"・"コーチジャケット" 等）
_GENERIC_AFTER: Dict[str, str] = {
    "PILOT": r"\s*(?:WATCH|ウォッチ|'S|’S|S\b|CHRONO|クロノ|JACKET|ジャケット|時計|腕時計)",
    "パイロット": r"\s*(?:WATCH|ウォッチ|CHRONO|クロノ|JACKET|ジャケット|時計|腕時計)",
    "COACH": r"\s*(?:JACKET|ジャケット)",
    "コーチ": r"\s*(?:JACKET|ジャケット)",
    # Panasonic の LEICA DG レンズ、ライカ L・M マウント（シグマ等の交換レンズ）
    "LEICA": r"\s*(?:DG|[LM]\s*(?:マウント|MOUNT|\d))",
    "ライカ": r"\s*(?:DG|[LM]\s*(?:マウント|MOUNT|\d))",
}
# 交換レンズ・アクセサリーの対応機種（"ニコンZマウント用"・"Canon用"・"for Sony"・"Fマウント"）はブランドとして数えない
_COMPAT_AFTER = re.compile(r"[\s\-]*(?:[A-Z]{1,2}(?:-[A-Z])?[\s\-]*)?(?:マウント|MOUNT|用|対応|互換)")
_COMPAT_BEFORE = re.compile(r"(?:\bFOR|対応)\s*$")

# 同じブランドとして扱う親子・同系列（default_brand_en を norm した値）。どれかがプリセットなら他も同じブランド。
RELATED_BRANDS: Tuple[Tuple[str, ...], ...] = tuple(tuple(norm(x) for x in g) for g in (
    ("SEIKO", "Grand Seiko", "CREDOR", "ALBA", "WIRED"),
    ("Uni", "MITSUBISHI PENCIL"),
    ("ZEISS", "CONTAX"),
    ("CASIO", "G-SHOCK", "Baby-G", "PROTREK"),
    ("Citizen", "wicca"),
    ("ORIENT", "ORIENT STAR"),
    ("PILOT", "Namiki"),
    ("Olympus", "OM SYSTEM"),
    ("Pentax", "Ricoh"),
    ("Kenko Tokina", "Tokina"),
    ("Pokemon", "Pokemon Card Game"),
    ("GIORGIO ARMANI", "EMPORIO ARMANI", "ARMANI COLLEZIONI"),
    ("Saint Laurent", "Yves Saint Laurent"),
    ("dior", "DIOR HOMME"),
    ("MARC JACOBS", "Marc by Marc Jacobs"),
    ("Samantha Thavasa", "Samantha Thavasa Petit Choice"),
    ("JILLSTUART", "JILL by JILLSTUART"),
    ("4°C", "canal4°C"),
    ("Lanvin", "LANVIN en Bleu"),
    ("POLO RALPH LAUREN", "RRL"),
    ("Sanrio", "Hello Kitty"),
    ("VICTOR", "JVC"),
))

# 交換レンズのメーカー（プリセット）。商品名のカメラメーカー名は対応マウントの表記（"ニコン（Ｆ０１７）９０ｍｍ"・
# "ソニーＥ３０ｍｍ ＤＣ ＤＮ"。2026-12-04 出品中の Tamron・Sigma・Tokina で確認）なので別ブランドとして数えない。
LENS_MAKERS = frozenset(norm(x) for x in ("Tamron", "Sigma", "Tokina", "Kenko Tokina", "COSINA"))
CAMERA_MAKERS = frozenset(norm(x) for x in (
    "Nikon", "Canon", "SONY", "Pentax", "Fujifilm", "Olympus", "OM SYSTEM", "Panasonic", "LEICA", "KONICA MINOLTA",
    "Ricoh", "CONTAX"))
# キャラクター・ライセンスのブランド（プリセット）。いろいろなメーカーの商品があるので、ブランド不一致は判定しない。
LICENSOR_BRANDS = frozenset(norm(x) for x in (
    "Disney", "Sanrio", "SNOOPY", "Hello Kitty", "MOOMIN", "miffy", "Pokemon", "Chiikawa", "San-X", "Kenelephant"))

_KANA = r"ァ-ヿ"
_ALL_CACHE: Dict[str, object] = {"src": None, "patterns": ()}


def _clean_name(n: str) -> str:
    # mst.presets_brand には改行・全角空白の混じった値がある（"Kenzo\nVintage…"・"Montegrappa　"）
    return (str(n or "").replace("　", " ").splitlines() or [""])[0].strip()


def _name_re(name: str) -> Optional[str]:
    a = norm(name)
    if len(_compact(a)) < 2:
        return None
    parts = [p for p in re.split(r"[\s\-・]+", a) if p]
    body = r"[\s\-・]*".join(re.escape(p) for p in parts)
    if re.match(r"^[A-Z0-9]", a):
        rx = r"(?<![A-Z0-9])" + body + r"(?![A-Z0-9])"
    elif re.match(f"^[{_KANA}]", a):
        # カタカナは前後がカタカナでない時だけ（"エテルナ" の中の "エテ" 等に当てない）
        rx = f"(?<![{_KANA}])" + body + f"(?![{_KANA}])"
    else:
        rx = body
    after = _GENERIC_AFTER.get(a)
    return f"{rx}(?!{after})" if after else rx


def _all_brand_patterns(aliases: Optional[Dict[str, Set[str]]]):
    if _ALL_CACHE["src"] is aliases:
        return _ALL_CACHE["patterns"]
    pats = []
    for key, names in (aliases or {}).items():
        k = norm(_clean_name(key))
        for n in names:
            n = _clean_name(n)
            if not n or norm(n) in _GENERIC_NAMES:
                continue
            rx = _name_re(n)
            if rx:
                pats.append((k, re.compile(rx)))
    _ALL_CACHE["src"], _ALL_CACHE["patterns"] = aliases, tuple(pats)
    return _ALL_CACHE["patterns"]


def all_brands_in(text: str, aliases: Optional[Dict[str, Set[str]]]) -> Set[str]:
    """
    取り扱い中の全ブランドのうち、文字列に書かれているもの（default_brand_en を norm した値）。
    重なる表記は長い方だけ数える（"Johnstons of Elgin" の中の ELGIN、"ORIENT STAR" の中の ORIENT 等）。
    """
    s = norm(text)
    hits = []
    for key, rx in _all_brand_patterns(aliases):
        for m in rx.finditer(s):
            if _COMPAT_AFTER.match(s, m.end()) or _COMPAT_BEFORE.search(s[:m.start()]):
                continue
            hits.append((m.end() - m.start(), m.start(), m.end(), key))
    taken: List[Tuple[int, int]] = []
    out: Set[str] = set()
    for _, a, b, key in sorted(hits, key=lambda h: (-h[0], h[1])):
        if any(a < y and x < b for x, y in taken):
            continue
        taken.append((a, b))
        out.add(key)
    return out


def related_brands(preset_brand_en: str) -> Set[str]:
    k = norm(_clean_name(preset_brand_en))
    out = {k}
    for g in RELATED_BRANDS:
        if k in g:
            out.update(g)
    return out


def brand_mismatch_reason(text: str, preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]] = None,
                          label: str = "商品名") -> Optional[str]:
    """
    text（日本語の商品名 または 英語タイトル）に別のブランドが書かれているのに、プリセットのブランド
    （= Item Specifics の Brand）が書かれていなければ理由を返す。プリセットのブランドが無い・トレカ等は呼ばない。
    別のブランドは、主要ブランド（BRAND_FAMILIES）と取り扱い中の全ブランド（mst.presets_brand。2026-12-04）。
    プリセットのブランドも書かれていればコラボ・まとめ売り等として対象外。親子ブランド（RELATED_BRANDS）は同じブランド。
    """
    if not preset_brand_en or not text:
        return None
    if norm(_clean_name(preset_brand_en)) in LICENSOR_BRANDS:
        return None
    if label.startswith("日本語") and not has_japanese_name(preset_brand_en, aliases):
        return None
    if preset_brand_written(text, preset_brand_en, aliases):
        return None
    fam = family_of(preset_brand_en)
    found = {f for f in brands_in(text) if f != fam}
    rel = related_brands(preset_brand_en)
    if norm(_clean_name(preset_brand_en)) in LENS_MAKERS:
        rel = rel | CAMERA_MAKERS
        found = {f for f in found if f not in CAMERA_MAKERS}
    for k in all_brands_in(text, aliases) - rel:
        f = family_of(k)
        if f is None:
            found.add(k)
        elif f != fam:
            found.add(f)
    if not found:
        return None
    return f"{label}のブランド（{'・'.join(sorted(found))}）がプリセットのブランド（{preset_brand_en}）と違う"


# ---------------------------------------------------------------------------------------------
# 商品名にも説明文にもプリセットのブランドが無い商品（2026-12-04）
# ブランド名の照合では見つからない別ブランド・無名の商品（PILOT のプリセットの YIHUA の電熱ペン、Parker のプリセットの
# 「PAKAR」の万年筆）が、Item Specifics の Brand = プリセットのブランドで出品されていた。この場合だけ AI に商品自体の
# ブランドを読ませ、プリセットのブランドと違えば出品しない（ブランドが書かれていない = NONE は従来どおり出品する）。
# ---------------------------------------------------------------------------------------------
AI_BRAND_MODEL = "gpt-4o-mini"
_AI_BRAND_PROMPT = """You read a Japanese second-hand listing. Identify the brand (maker) of the item being sold.

Rules:
- "brand": the brand name in its usual English spelling, or "NONE" if the listing does not clearly name
  the brand of the item itself. Do not guess from the item type.
- Ignore brands mentioned only as compatible devices/mounts ("Nikon用", "for Sony"), as other items the seller sells,
  as comparisons, or as materials/parts ("Swarovski crystals", "Miyota movement").
- If the item is a collaboration, answer the main maker.
- "is_expected": "YES" if the brand is "{expected}" itself, one of its product lines / sub-brands
  (e.g. a model series made by {expected}), or a collaboration / special edition that includes {expected};
  "NO" if it is a different maker; "NONE" if brand is NONE.

Answer only with JSON: {{"brand": "...", "is_expected": "YES|NO|NONE"}}

Japanese title:
{title}

Japanese description:
{desc}"""


def ai_brand_of(jp_title: str, description: str, expected_brand_en: str) -> Tuple[Optional[str], str]:
    """
    AI が読んだ商品自体のブランドと、それがプリセットのブランド（製品ライン・サブブランドを含む）かどうか。
    (brand or None, "YES"|"NO"|"NONE")。失敗時は例外をそのまま上げる。
    """
    import json
    from apps.common.utils import get_openai_client
    desc = re.sub(r"\s+", " ", description or "")[:1500] or "(no description)"
    resp = get_openai_client().responses.create(
        model=AI_BRAND_MODEL,
        input=[{"role": "user", "content": _AI_BRAND_PROMPT.format(
            title=jp_title or "", desc=desc, expected=expected_brand_en)}],
        temperature=0,
    )
    raw = (getattr(resp, "output_text", "") or "").strip()
    m = re.search(r"\{.*\}", raw, re.S)
    data = json.loads(m.group(0)) if m else {}
    brand = re.sub(r"\s+", " ", str(data.get("brand") or "")).strip()
    same = str(data.get("is_expected") or "").strip().upper()
    if not brand or norm(brand) in ("NONE", "UNKNOWN", "N/A") or len(brand) > 60:
        return None, "NONE"
    return brand, (same if same in ("YES", "NO") else "NONE")


def ai_brand_matches(ai_brand: str, preset_brand_en: str, aliases: Optional[Dict[str, Set[str]]] = None) -> bool:
    """AI が答えたブランドがプリセットのブランド（親子・同系列を含む）か。"""
    if preset_brand_written(ai_brand, preset_brand_en, aliases):
        return True
    if all_brands_in(ai_brand, aliases) & related_brands(preset_brand_en):
        return True
    fam = family_of(preset_brand_en)
    return bool(fam and fam in brands_in(ai_brand))


def needs_ai_brand_check(jp_title: str, description: str, preset_brand_en: str,
                         aliases: Optional[Dict[str, Set[str]]] = None) -> bool:
    """商品名にも説明文にもプリセットのブランド（親子・同系列を含む）が書かれていない時だけ AI で確かめる。"""
    if not preset_brand_en or norm(_clean_name(preset_brand_en)) in LICENSOR_BRANDS:
        return False
    for text in (jp_title or "", description or ""):
        if preset_brand_written(text, preset_brand_en, aliases):
            return False
        if all_brands_in(text, aliases) & related_brands(preset_brand_en):
            return False
    return True


def ai_brand_mismatch_reason(jp_title: str, description: str, preset_brand_en: str,
                             aliases: Optional[Dict[str, Set[str]]] = None) -> Optional[str]:
    """
    AI が別のメーカーと答え（is_expected=NO）、辞書でもプリセットのブランド（親子・同系列）と一致しない時だけ理由を返す。
    ブランドが書かれていない（NONE）・プリセットのブランドの製品ライン（YES。プロマスター・クルトガ等）は出品する。
    """
    ai, same = ai_brand_of(jp_title, description, preset_brand_en)
    if not ai or same != "NO" or ai_brand_matches(ai, preset_brand_en, aliases):
        return None
    return f"商品のブランド（AIの判定: {ai}）がプリセットのブランド（{preset_brand_en}）と違う（商品名・説明文に{preset_brand_en}の記載なし）"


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
