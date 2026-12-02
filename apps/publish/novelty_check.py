# -*- coding: utf-8 -*-
"""
novelty_check.py — ノベルティ・非売品を出品しない（2026-12-02、全アカウント・全仕入先）。

背景: 高級ブランドのノベルティ（顧客向けの贈答品・購入特典・販促品）は、通常販売のブランド製品と性質が違い、
      真贋の裏付けが取りにくく、商品の種類もプリセットのカテゴリーと違うことが多い（茶器・USBメモリ・ライター等が
      腕時計・財布のプリセットで出ていた）。ユーザーの方針で、ブランド公式の物でも取り扱わない。
      付属品だけがノベルティの場合（「ノベルティのポーチ付き」等）も出品しない（安全側）。

判定（NFKC・大文字小文字を区別しない）:
  1) 日本語の商品名: ノベルティ・非売品・顧客限定・販促品・社員配布・株主優待 などの語があれば NG。
  2) 説明文: 同じ語が、この商品（または付属品）について書かれていれば NG。次は対象外:
     - ショップ全体の説明（「ノベルティ品や非売品アイテムも含みます」「非売品など幅広く取り扱って」
       「小物、ノベルティ多数ございます 順次出品予定」）
     - 顧客限定のセール・特招会（売っている物は通常の製品）
     - 「非売品として展示」（店頭で展示用に売らなかった、という経歴で、物は通常の製品）
     - 付属のショップ袋が非売品（「紙袋は非売品です」）
     - 出品者の他の商品の列挙（「他 … 非売品ボールペン … など出品しています」。12/02 バーバリー）
     - 撮影用の小物が非売品（「バッグチャームは写真用です。非売品です」。「ノベルティ」と書かれていれば対象。12/02 シャネル）
     - 否定（「ノベルティではありません」）
     - 検索用の語の羅列（「文具 ノベルティ グッズ」「メンズ レディース」と並ぶ所。ハッシュタグ「#ノベルティ」は対象）
  3) トレカ（card_listing_check.CARD_CATEGORY_GROUPS）: 正式なプロモカードは「非売品」「NOT FOR SALE」「特典」と
     書かれる（型番やレアリティだけで「カード」と書かないことも多い）ので、商品名だけで判定し、
     「ノベルティ」「顧客限定」「販促品」はそのまま止め、「非売品」等はカード以外のグッズ（プレイマット・ポスター・
     スリーブ・デッキケース・コイン等）と書かれている時だけ止める。
  通常の限定販売品（「限定」「限定モデル」「記念モデル」「記念品」）は対象外。
  「粗品」は対象外（説明文では出品者のおまけの意味で使われ、ブランドのノベルティではない。12/02 Dior・Gucci で確認）。
"""
from __future__ import annotations

import re
import unicodedata
from typing import Optional

# どのカテゴリーでも止める語
_STRONG = (
    r"ノベルティー?|ノベルテイ|ノベリティー?|novelty|顧客(?:様)?限定(?!(?:の)?(?:特招|セール|販売|招待|会|イベント|フェア))"
    r"|販促品|販促用|promotional\s+items?"
)
# トレカのプロモカードにも書かれる語（トレカでは、カード以外のグッズと書かれている時だけ止める）
_WEAK = r"非売品|非売|社員配布|関係者配布|配布品|株主優待|株主限定|not\s*for\s*sale|non[\s\-]?sale"
_TITLE_RE = re.compile(f"(?:{_STRONG}|{_WEAK})", re.IGNORECASE)
_TITLE_STRONG_RE = re.compile(_STRONG, re.IGNORECASE)
_CARD_GOODS_RE = re.compile(
    r"マット|ポスター|のぼり|スリーブ|デッキケース|プロテクター|コイン|マウスパッド|クリアファイル"
    r"|タオル|アクリル|フィギュア|コースター|ぬいぐるみ|キーホルダー|ストラップ|バッジ|Tシャツ|トートバッグ",
    re.IGNORECASE)

_DESC_RE = re.compile(f"(?:{_STRONG}|{_WEAK})", re.IGNORECASE)
_WEAK_RE = re.compile(_WEAK, re.IGNORECASE)
# ショップ全体の説明（直後の同じ文の中に「含みます」「取り扱って」「多数ございます」等）
_SHOP_WIDE_AFTER = re.compile(
    r"^[^。\n]{0,60}?(?:含み|含ま|含ん|取り?扱|扱って|扱い|出品して(?:い|お)|多数|取引実績|出品予定|順次出品)")
# 出品者の他の商品の列挙（「他 リバティ / 非売品ボールペン / ポロラルフローレン / など出品しています」。改行をまたぐ）
_SHOP_LIST_AFTER = re.compile(r"^[^。]{0,80}?(?:など|等)\s*(?:も)?\s*出品")
# 撮影用の小物（「バッグチャームは写真用です。非売品です」。出品者の小物で、ブランドのノベルティではない）
_PROP_BEFORE = re.compile(r"(?:写真用|撮影用|撮影小物|ディスプレイ用)[^\n]{0,15}$")
_NEGATION_AFTER = re.compile(r"^(?:品|商品|製品)?(?:では|じゃ)(?:ありません|ない|御座いません|ございません)")
_DISPLAY_AFTER = re.compile(r"^として展示")
# 付属のショップ袋が非売品（袋は商品ではない）
_BAG_BEFORE = re.compile(r"(?:紙袋|ショッパー|ショップ袋|ショップバッグ|ショッピングバッグ)(?:は|も)?\s*$")
# 検索用の語の羅列（句読点が無く、よくある検索語と並んでいる）
_SEO_WORDS = re.compile(r"メンズ|レディース|ユニセックス|グッズ|文具|文房具|ビンテージ|ヴィンテージ|アンティーク|vintage",
                        re.IGNORECASE)
_SENTENCE_MARK = re.compile(r"[。、！!？?:：「」()（）]")


def _norm(s: Optional[str]) -> str:
    return unicodedata.normalize("NFKC", s or "")


def _is_seo_list(text: str, start: int, end: int) -> bool:
    if start > 0 and text[start - 1] in "#♯":
        return False  # ハッシュタグは出品者がこの商品に付けたもの
    window = text[max(0, start - 30):start] + " " + text[end:end + 30]
    if _SENTENCE_MARK.search(window):
        return False
    if not (start == 0 or text[start - 1].isspace()) or not (end >= len(text) or text[end].isspace()):
        return False
    return bool(_SEO_WORDS.search(window))


def _desc_hit(desc: str) -> Optional[str]:
    for m in _DESC_RE.finditer(desc):
        after = desc[m.end():m.end() + 80]
        if (_SHOP_WIDE_AFTER.search(after) or _SHOP_LIST_AFTER.search(after) or _NEGATION_AFTER.search(after)
                or _DISPLAY_AFTER.search(after)):
            continue
        if _WEAK_RE.fullmatch(m.group(0)) and _PROP_BEFORE.search(desc[max(0, m.start() - 30):m.start()]):
            continue
        if _BAG_BEFORE.search(desc[max(0, m.start() - 12):m.start()]):
            continue
        if _is_seo_list(desc, m.start(), m.end()):
            continue
        return desc[max(0, m.start() - 20):m.end() + 20].replace("\n", " ").replace("\r", " ").strip()
    return None


def novelty_reason(title_jp: str, description: str, category_group: Optional[str] = None) -> Optional[str]:
    """ノベルティ・非売品なら理由（出品状況詳細に残す文字列）、違えば None。"""
    from apps.publish.card_listing_check import CARD_CATEGORY_GROUPS
    t = _norm(title_jp)
    if category_group in CARD_CATEGORY_GROUPS:
        m = _TITLE_STRONG_RE.search(t)
        if m:
            return f"日本語の商品名に「{m.group(0)}」"
        m = _TITLE_RE.search(t)
        if m and _CARD_GOODS_RE.search(t):
            return f"日本語の商品名に「{m.group(0)}」（カード以外のグッズ）"
        return None
    m = _TITLE_RE.search(t)
    if m:
        return f"日本語の商品名に「{m.group(0)}」"
    hit = _desc_hit(_norm(description))
    if hit:
        return f"説明文に「{hit}」"
    return None
