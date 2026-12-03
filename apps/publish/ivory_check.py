# -*- coding: utf-8 -*-
"""
象牙（Ivory）対策（2026-12-03）。

eBay の PI_APW_Ivory_ItemSpecifics_Block_102014（25019）は、色の「アイボリー」を訳した "Ivory" でも出品を拒否する
（2026-11-01〜12-03 の21件はすべて色。本物の象牙は0件。Item Specifics の Color は Multicolor で Ivory は送っていない）。

処理の順序（publish_ebay.heavy_check_detail）:
  1) 日本語の素材判定（material_check 4.9）: 象牙・象牙モチーフ/調/風・模造象牙・マンモスの牙 等は出品しない
  2) 翻訳の後、英語タイトル・説明文の規制素材の表現（english_material_reason）: Carved Ivory・Mammoth Ivory・
     Walrus Tusk・Ivory Netsuke・Faux Ivory 等があれば出品しない（出品前除外として trx.policy_event に記録）
  3) 1) 2) を通った商品だけ、色の Ivory を Cream に言い換える（replace_ivory_color）
     → 本物の象牙・象牙の疑いがある商品は 1) 2) で止まり、言い換えで出品可能になることはない

誤判定に注意する語:
  - Netsuke（根付）・Walrus（エルメスの Walrus MagSafe 等の商品名）・Mammoth・Tusk（ポケモンの Great Tusk）は、
    単独では象牙を意味しないので止めない（Ivory・Tusk 等と組み合わさった時だけ）
  - GUCCI の Marmont（マーモント・マンモート）が Mammoth と誤訳される → fix_marmont で直す

言い換えの語は Cream（Off-White はファッションブランド名でもあり、他社ブランド名をタイトルに入れることになるため）。
"""
from __future__ import annotations

import re
from typing import Optional

COLOR_WORD = "Cream"

# ------------------------------------------------------------------
# 英語の規制素材の表現（象牙・牙・歯・ゾウの毛・サイの角・タイマイ）
# ------------------------------------------------------------------
_COLOR_WORDS = r"(?:colou?r(?:ed|s)?|tones?d?|shades?|hues?)\b"
# Ivory の直後が white・color 等（色と明らか）か、palm・nut（コロゾ。植物）なら素材の記載としない
_NOT_COLOR_OR_PLANT = r"(?![ \t-]*(?:white\b|palms?\b|nuts?\b|" + _COLOR_WORDS + r"))"
_ANIMALS = r"(?:elephant|mammoth|walrus|narwhal|hippo(?:potamus)?|sperm[ \t-]+whale|whale|warthog|boar|orca)"
_EN_RULES = [
    # 素材・由来を示す語 + Ivory（Genuine Ivory・Carved Ivory・Mammoth Ivory・Faux Ivory 等。Vegetable Ivory は植物なので Tagua Nut に言い換える）
    ("象牙の記載", re.compile(
        r"\b(?:genuine|real|natural|authentic|solid|pure|carved|hand[ \t-]*carved|antique|"
        r"faux|fake|imitation|simulated|synthetic|artificial|resin|celluloid|"
        + _ANIMALS + r")[ \t-]+ivory\b", re.I)),
    # Ivory + 象牙製品・模造を示す語（Ivory Carving・Ivory Netsuke・Ivory Motif 等。Ivory-like は色の説明に多いので対象外）
    ("象牙の記載", re.compile(
        r"\bivory[ \t-]+(?:carvings?|carved|figurines?|statues?|statuettes?|sculptures?|okimono|netsuke|"
        r"tusks?|tooth|teeth|bones?|material|substitute|imitation|motif|"
        r"inlays?|inlaid|chopsticks?|hanko|inro|ojime|piano[ \t-]+keys?)\b", re.I)),
    ("象牙の記載", re.compile(
        # made of ivory・Material: Ivory は、直後に white・color/colored/tone/shade/hue が付いて色と明らかな時だけ対象外
        # （「made of ivory and beige leather」「made of ivory leather」も、象牙と革でできた商品の可能性があるので止める）
        r"\b(?:made[ \t]+(?:of|from)|carved[ \t]+(?:from|of|in)|crafted[ \t]+from)[ \t]+"
        r"(?:(?:genuine|real|natural)[ \t]+)?ivory\b" + _NOT_COLOR_OR_PLANT +
        # 素材の行（Material: Leather × Ivory・**Material:** Ivory 等）に Ivory があれば止める（Color の後は対象外）
        r"|\bmaterials?[ \t*]*[:：](?:(?!colou?r|<br)[^\n.;])*?(?<!vegetable[ \t-])\bivory\b" + _NOT_COLOR_OR_PLANT,
        re.I)),
    # 動物 + 牙・歯・骨（Walrus Tusk・Whale Tooth・Elephant Bone 等）
    ("動物の牙・歯・骨", re.compile(
        _ANIMALS.replace("(?:", r"\b(?:", 1) + r"[ \t-]+(?:tusks?|tooth|teeth|bones?|hair)\b", re.I)),
    ("動物の牙・歯・骨", re.compile(r"\bscrimshaw\b", re.I)),
    ("サイの角", re.compile(r"\brhino(?:ceros)?[ \t-]+horn\b", re.I)),
    ("タイマイ", re.compile(r"\bhawksbill\b|\b(?:genuine|real|natural)[ \t-]+tortoise[ \t-]*shell\b", re.I)),
]


# 色として書かれた「Natural Ivory」（エルメスのナタ）・「antique ivory color」・「colors include solid ivory」は対象外。
# Genuine・Real・Authentic Ivory と、動物名の付いた表現（Mammoth Ivory 等）は色の文脈でも止める
_ADJ_ONLY = re.compile(r"^(?:natural|solid|pure|antique)\b", re.I)
_COLOR_BEFORE = re.compile(r"\b(?:colou?rs?|shades?|hues?|tones?)\b[^.\n<]{0,25}$", re.I)
_COLOR_AFTER = re.compile(r"^[ \t-]*" + _COLOR_WORDS, re.I)
# 「not real tortoiseshell」等の否定（タイマイだけ）
_NEGATION_BEFORE = re.compile(r"\b(?:not|no|non|without|never)[ \t-]+(?:an?[ \t]+|made[ \t]+(?:of|from)[ \t]+|use[ \t]+)?$", re.I)


def _line_before(text: str, pos: int, n: int = 40) -> str:
    s = text[max(0, pos - n):pos]
    cut = max(s.rfind("\n"), s.rfind("<br"))
    return s[cut + 1:] if cut >= 0 else s


def english_material_reason(title_en: str, description_en: str = "") -> Optional[str]:
    """英語タイトル・説明文に規制素材の表現があれば理由を返す（色の Ivory は対象外）。"""
    for where, text in (("英語タイトル", title_en or ""), ("英語の説明文", description_en or "")):
        for label, rx in _EN_RULES:
            for m in rx.finditer(text):
                before = _line_before(text, m.start())
                # 否定（not real tortoiseshell）はべっ甲調の商品の説明なので止めない。
                # 象牙の否定（not real ivory）は模造象牙なので止める
                if label == "タイマイ" and _NEGATION_BEFORE.search(before):
                    continue
                if _ADJ_ONLY.match(m.group(0)) and (
                        _COLOR_BEFORE.search(before) or _COLOR_AFTER.search(text[m.end():m.end() + 15])):
                    continue
                s, e = max(0, m.start() - 30), min(len(text), m.end() + 30)
                ctx = text[s:e].replace("\n", " ")
                return f"{where}に{label}: 「{m.group(0)}」 … {ctx}"
    return None


# ------------------------------------------------------------------
# 色の Ivory → Cream
# ------------------------------------------------------------------
# Ivory White・Ivory Color・Ivory Tone・Ivory系 は全体を1語に置き換える
_IVORY_COLOR_RE = re.compile(
    r"(?<![A-Za-z])ivory(?:[ \t-]+(?:white|colou?r(?:ed)?|tone[ds]?)(?![A-Za-z])|系(?:色|カラー)?)?(?![A-Za-z])",
    re.I,
)
# コロゾ（象牙ヤシの実。植物）の英語名。Vegetable Ivory・Ivory Palm・Ivory Nut は Tagua Nut にする
_PLANT_IVORY_RE = re.compile(r"\bvegetable[ \t-]+ivory\b|\bivory[ \t-]+(?:palm|nut)s?\b", re.I)
_ARTICLE_RE = re.compile(r"\b(a)n(\s+)(?=ivory\b)", re.I)  # an ivory → a cream
_DUP_RE = re.compile(rf"\b({COLOR_WORD})(?:[ \t]*(?:/|,|&|and|x|×|-)?[ \t]*{COLOR_WORD}\b)+", re.I)


def _case_like(src: str, word: str) -> str:
    w = src.split()[0] if src.split() else src
    if w.isupper() and len(w) > 1:
        return word.upper()
    if w.islower():
        return word.lower()
    return word


def replace_ivory_color(text: str) -> str:
    """
    色の Ivory を Cream にする。english_material_reason を通った（規制素材の表現が無い）文だけに使う。
    コロゾ（象牙ヤシ）の Ivory Palm・Vegetable Ivory は Tagua Nut にする（植物。日本語の象牙ヤシも素材判定の対象外）。
    改行はそのまま残す（説明文にも使う）。
    """
    if not text or not re.search(r"ivory", text, re.I):
        return text or ""
    s = _PLANT_IVORY_RE.sub("Tagua Nut", text)
    s = _ARTICLE_RE.sub(r"\1\2", s)
    s = _IVORY_COLOR_RE.sub(lambda m: _case_like(m.group(0), COLOR_WORD), s)
    return _DUP_RE.sub(lambda m: m.group(1), s)


# ------------------------------------------------------------------
# GUCCI Marmont の誤訳（マーモント・マンモート → "Mammoth"）
# ------------------------------------------------------------------
_MARMONT_JP = re.compile(r"マー?モン[トド]|マンモート|marmont", re.I)


def fix_marmont(text_en: str, title_jp: str = "", description_jp: str = "") -> str:
    """日本語にマーモント（マンモート等）があり、マンモスが無い時、英語の Mammoth を Marmont にする。"""
    if not text_en or not re.search(r"mammoth", text_en, re.I):
        return text_en or ""
    jp = f"{title_jp or ''}\n{description_jp or ''}"
    if "マンモス" in jp or not _MARMONT_JP.search(jp):
        return text_en
    return re.sub(r"\bmammoth\b", lambda m: _case_like(m.group(0), "Marmont"), text_en, flags=re.I)
