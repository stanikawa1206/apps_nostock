# -*- coding: utf-8 -*-
"""
腕時計・懐中時計カテゴリー（category_group='腕時計'。eBay 31387 Wristwatches・3937 Pocket Watches）の判定と英語表現
（2026-12-03 Clock in Watches 対策。全アカウント・全仕入先）。

eBay は腕時計カテゴリーのタイトルに "Clock" があると LP_KWS_ClockinWatches（25019）で出品を拒否する
（2026-11-07〜12-01 の26件: 電波時計 → Radio-Controlled/Radio Wave Clock、世界時計 → World Clock、
鉄道時計 → Railway Clock 等の誤訳24件、本物の置時計・テーブルクロック2件）。

出品前の判定（publish_ebay.heavy_check_detail。翻訳・英語の言い換えより前）:
  1) 置時計・掛時計・目覚まし時計・テーブルクロック等（clock_reason_jp / 英語は翻訳の後に clock_reason_en）→ 出品しない
  2) ペンダントウォッチ・指輪時計（pendant_reason）→ 出品しない（対応するカテゴリーが無い）
  3) 時計本体を含まない部品・付属品（non_watch_reason・non_watch_reason_desc。以前は Yahoo!フリマだけ）→ 出品しない
     故障品・ジャンク品・部品取りでも本体があれば、この判定では除外しない（ジャンクは別の判定）
  4) 懐中時計（pocket_route）→ 仕入先で腕時計カテゴリーでも eBay 3937・Type=Pocket Watch で出品する
英語の表現（判定を通った商品だけ）:
  - タイトル: mst.title_replace_rules（category_id_ebay=31387/3937。Radio Clock → Radio-Controlled Watch 等）の後に
    fix_watch_title（Pocket Watch の重複・単独の Clock）
  - 説明文: fix_watch_description（Radio-controlled clock → Radio-controlled watch・World clock → World time 等）
  - 翻訳・説明文生成のプロンプトに WATCH_PROMPT_RULE を加える
  単独の Clock を無条件に Watch にはしない（日本語が「時計」でクロックの記載が無い腕時計のタイトルだけ）。
"""
from __future__ import annotations

import re
import unicodedata
from typing import Optional, Tuple

WATCH_CATEGORY_GROUP = "腕時計"
WRIST_CATEGORY_ID = "31387"
POCKET_CATEGORY_ID = "3937"
WATCH_CATEGORY_IDS = (WRIST_CATEGORY_ID, POCKET_CATEGORY_ID)
POCKET_TYPE = "Pocket Watch"
SMARTWATCH_CATEGORY_ID = 40976   # Yahoo!フリマのスマートウォッチ

NG_HEAD = "NG(腕時計以外)"
CODE_CLOCK = "置時計等"
CODE_PENDANT = "ペンダント・指輪時計"
CODE_PARTS = "部品・付属品"

KATA = "ァ-ヶー"


def _norm(s: Optional[str]) -> str:
    return unicodedata.normalize("NFKC", s or "").lower()


_HASHTAG = re.compile(r"#\S+")


def _norm_desc(s: Optional[str]) -> str:
    """説明文はハッシュタグ（「#壁掛け時計 #懐中時計」等の出品者の商品一覧のタグ）を除いて判定する。"""
    return _HASHTAG.sub(" ", _norm(s))


# ------------------------------------------------------------------
# 1) 置時計・掛時計など
# ------------------------------------------------------------------
_CLOCK_JP = re.compile(
    r"(?:置き?|掛け?|壁掛け?|柱|鳩|からくり|振り?子|卓上|目覚まし|目覚し|目ざまし|めざまし|電波置き?|電波掛け?)時計"
    rf"|(?<![{KATA}])(?:テーブル|デスク|トラベル|ウォール|アラーム|置き|掛け|ホール|マントル|カッコー|カッコウ)クロック"
)
# 商品名が腕時計だと分かる語（説明文だけに置時計等の語がある時、商品名にこれがあれば腕時計とする）
_WRIST_TITLE = re.compile(r"腕時計|ウォッチ|watch|腕")
_CLOCK_EN = re.compile(
    r"\b(?:desk|table|tabletop|wall|alarm|travel|mantel|mantle|cuckoo|grandfather|carriage|shelf|bedside|pendulum)"
    r"[ \t-]+clocks?\b(?![ \t-]*(?:function|feature|mode|setting))",
    re.I,
)


def clock_reason_jp(title: Optional[str], description: Optional[str] = None) -> Optional[str]:
    """日本語の商品名・説明文から置時計・掛時計・目覚まし時計・テーブルクロック等と分かればその理由。"""
    t = _norm(title)
    m = _CLOCK_JP.search(t)
    if m:
        return f"商品名に「{m.group(0)}」"
    if description and not _WRIST_TITLE.search(t):
        for m in _CLOCK_JP.finditer(_norm_desc(description)):
            if m.group(0) == "アラームクロック":   # 腕時計の機能名（「アラームクロック：1 デイリーアラーム」）
                continue
            return f"説明文に「{m.group(0)}」"
    return None


def clock_reason_en(title_en: Optional[str], description_en: Optional[str] = None) -> Optional[str]:
    """翻訳後の英語タイトル・説明文に Desk/Table/Wall/Alarm Clock 等があればその理由（言い換えより前に使う）。"""
    for where, text in (("英語タイトル", title_en), ("英語の説明文", description_en)):
        m = _CLOCK_EN.search(text or "")
        if m:
            return f"{where}に「{m.group(0)}」"
    return None


# ------------------------------------------------------------------
# 2) ペンダントウォッチ・指輪時計 / 4) 懐中時計
# ------------------------------------------------------------------
_PENDANT = re.compile(
    rf"(?<![{KATA}])(?:ペンダント|ネックレス)(?:ウォッチ|時計)|(?<![{KATA}])リングウォッチ|指輪型?時計"
    r"|\b(?:ring|pendant|necklace)[ -]?watch"
)
_PENDANT_DESC = re.compile(rf"(?<![{KATA}])ペンダントヘッド|" + _PENDANT.pattern)
_POCKET = re.compile(r"懐中|ポケットウォッチ|pocket[ -]?watch|鉄道時計|国鉄時計")
_WRISTWATCH_WORD = re.compile(r"腕時計|wrist ?watch")


def pendant_reason(title: Optional[str], description: Optional[str] = None) -> Optional[str]:
    """ペンダントウォッチ・ネックレスウォッチ・指輪時計ならその理由（懐中時計と両方の記載があってもこちら）。"""
    t = _norm(title)
    m = _PENDANT.search(t)
    if m:
        return f"商品名に「{m.group(0)}」"
    # 説明文だけの記載は、商品名が腕時計・懐中時計でない時だけ（「ペンダントウォッチ（懐中時計）」の懐中時計は 3937 で出品する）
    if description and not _WRISTWATCH_WORD.search(t) and not _POCKET.search(t):
        m = _PENDANT_DESC.search(_norm_desc(description))
        if m:
            return f"説明文に「{m.group(0)}」"
    return None


_WOMEN = re.compile(r"レディース|レディス|ladies|lady's|ウィメンズ|women|婦人|女性")
_MEN = re.compile(r"メンズ|(?<!wo)men'?s\b|紳士|男性")


def pocket_route(title: Optional[str]) -> Optional[Tuple[str, str, str]]:
    """
    商品名が懐中時計・鉄道用懐中時計なら (3937, 'Pocket Watch', Department)。腕時計の記載があれば None（鉄道用の腕時計等）。
    Department は商品名にメンズ・レディースの片方だけがあればそれ、それ以外は Unisex Adults（3937 の既存の設定と同じ）。
    """
    t = _norm(title)
    if not _POCKET.search(t) or _WRISTWATCH_WORD.search(t):
        return None
    women, men = bool(_WOMEN.search(t)), bool(_MEN.search(t))
    dept = "Women" if women and not men else "Men" if men and not women else "Unisex Adults"
    return POCKET_CATEGORY_ID, POCKET_TYPE, dept


# ------------------------------------------------------------------
# 3) 部品・付属品（時計本体を含まない商品）
# 2026-11-11 Yahoo!フリマ用に作った判定（apps/adapters/yahoo_fleamarket.py）を移して全仕入先に使う。
# 2026-12-03 の改善（出品中の腕時計 8,260件で見つかった誤判定）:
#   - カタカナ語の一部（G-SHOCK の「クロスバンド」・「レザーベルト」・「マルチマテリアルバンド」）は付属品の語にしない
#   - 「新品風防」「ベルト社外品」「専用BOX入」のように本体の状態・付属の説明になっている語は数えない
#   - 型番（PRW-51Y-1JF・DW-6900RGM-5JR 等。「〜用」が続くものは除く）と、説明文の稼働・電池・運針等は本体の印
#   - 「本体とベルトのみの出品」「本体、ケースのみ」は本体の商品
#   - 部品取り・修理用・補修用・純正部品は本体がある（故障品）ので、この判定では除外しない（ジャンクは別の判定）
# ------------------------------------------------------------------
_NON_WATCH_EXPLICIT = re.compile(
    r"空箱|(箱|ボックス|box|ケース|冊子|説明書|取説|保証書|ギャランティ|タグ|ベルト|バンド|ブレス|ストラップ|コマ|駒|文字盤"
    r"|ムーブメント|モジュール|尾錠|バックル|ベゼル|ガラス|部品|パーツ|リューズ|竜頭|チェーン)(だけ|のみ)"
    r"|(ジェネリック|互換|社外)パーツ"
    # ムーブメントだけの部品取り・単体（「Cal.712 クォーツムーブメント 部品取り用」。時計本体の部品取りは除外しない）
    r"|(ムーブメント|movement|モジュール)[^。]{0,20}?(部品取り|単体|単品)|(部品取り|単体|単品)[^。]{0,10}?(ムーブメント|movement)"
)
_ACCESSORY_PHRASE = re.compile(r"(時計|ウォッチ)\s*保護|保護\s*(ケース|カバー)|(ベゼル|リューズ)\s*ガード")
# 部品・付属品であることがはっきりした語（商品名の稼働・電池等の本体の記載が無ければ除外）
_STRICT_PART_WORDS = [
    "部品", "パーツ", "エンドピース", "弓カン", "弓菅", "バネ棒", "巻き芯", "巻芯", "パッキン",
    "交換用", "替えベルト", "替えバンド", "時計ベルト", "時計バンド", "腕時計ベルト", "時計用", "ウォッチ用", "watch用", "専用",
    "工具", "ツール", "ドライバー", "ウォッチスタンド", "時計スタンド", "ディスプレイスタンド", "ワインディング", "巻き上げ機",
    "図鑑", "ムック", "ウォレット", "財布",
]
# 本体に付いてくることもある語（コマ・尾錠・風防・保証書 等）。説明文に稼働・電池等の記載があれば本体の付属
_SOFT_PART_WORDS = [
    "コマ", "駒", "尾錠", "バックル", "中留", "クラスプ", "風防",
    "ギャランティ", "ギャランティー", "ギャランティカード", "ギャランティーカード", "保証書", "冊子", "プライスタグ",
    "巾着", "ポーチ", "保存袋",
]
# 書類・袋（保証書だけの商品にも型番・「時計」の語が書かれるので、説明文の本体の記載だけを本体の印にする）
_DOC_WORDS = {"ギャランティ", "ギャランティー", "ギャランティカード", "ギャランティーカード", "保証書", "冊子", "プライスタグ",
              "巾着", "ポーチ", "保存袋"}
_AMBIGUOUS_WORDS = [
    "ベルト", "バンド", "ブレスレット", "ブレス", "ストラップ", "箱", "ボックス", "box", "ケース", "収納", "スタンド",
    "充電器", "ケーブル", "リューズ", "竜頭", "りゅうず", "ガード", "プロテクター", "説明書", "取説",
]


def _word_re(words):
    return re.compile("(" + "|".join(sorted(map(re.escape, words), key=len, reverse=True)) + ")")


_STRICT_PART_RE = _word_re(_STRICT_PART_WORDS)
_SOFT_PART_RE = _word_re(_SOFT_PART_WORDS)
_AMBIGUOUS_RE = _word_re(_AMBIGUOUS_WORDS)
# 型番 + 用（MSG-W200CG用メタルバンド・6217-8000 8001用）は部品
_MODEL_FOR = re.compile(r"(?<![a-z0-9])[a-z0-9]{1,5}-?[a-z0-9]*\d[a-z0-9\-]*\s?用(?!途)")
_FOLLOWED_BY_EXTRA = re.compile(
    r"^[^。、]{0,10}?(付き|付属|付|つき|あり|有り|有|無し|なし|欠品|交換済|交換|セット|式|タイプ|社外|新品|入り|入|仕様|調整|取り|詰め|無傷|傷|キズ|綺麗|きれい|割れ|曇り)")
_KATAKANA_WORD = re.compile(rf"^[{KATA}]+$")
_KATAKANA_CHAR = re.compile(rf"[{KATA}]")
_LIVE_BODY = re.compile(r"本体|稼働|稼動|動作|完品")
_STRONG_BODY = re.compile(
    r"本体|bt\d+%|バッテリー|稼働|稼動|動作|電池|クォーツ|クオーツ|quartz|(?<![a-z])qz(?![a-z])|自動巻|オートマチック"
    r"|オート(?!バイ)|automatic|手巻|ソーラー|solar|電波|メカニカル|スマートウォッチ|apple ?watch|series ?\d|シリーズ ?\d"
    r"|セルラー|cellular|日差|約\d+秒|不動"
)
_WEAK_BODY = re.compile(
    r"(腕?時計|ウォッチ|watch)(?!\s*(用|ベルト|バンド|ケース|ボックス|box|箱|スタンド|尾錠|付属品|工具|ツール|ギャランティ"
    r"|保証書|冊子|ポーチ|巾着|バックル|コマ|駒|携帯))|文字盤|ダイヤル|ダイアル|アナログ|デジタル|クロノグラフ|chronograph"
)
# 型番（PRW-51Y-1JF・DW-6900RGM-5JR・SBTM325・ケース番号 7933-799887 等。後ろに「用」が続くものは除く）
_MODEL_NUMBER = re.compile(
    r"(?<![a-z0-9])(?:[a-z]{1,5}-?\d{2,}[a-z0-9\-]*|\d[0-9a-z]{3}-[0-9a-z]{4,6})(?![a-z0-9\-]*\s?用)")
# 「純正ベルト」「純正 ステンレス メタルバンド」等（ベルト等の単品に多い。型番は本体の印にしない）
# 時計のケース番号・キャリバー番号（5E31-6010・7933-799887。「〜用」が続くものは除く）
_CASE_NUMBER = re.compile(r"(?<![0-9a-z])\d[0-9a-z]{3}-[0-9a-z]{4,6}(?![0-9a-z\-]*\s?用)(?![0-9a-z])")
_NEW_ITEM = re.compile(r"新品|未使用|未開封|国内正規")
_BOX_WORD = re.compile(r"箱|ボックス|box")   # 「GM-2100CL 箱 保証書」（本体と箱・保証書）
_JEWELS = re.compile(r"(?<![0-9])\d{1,2}\s?石")
_GENUINE_ACCESSORY = re.compile(r"純正[^。\n]{0,14}?(ベルト|バンド|ブレス|ストラップ|ケース|箱|ボックス|box)")
# 説明文の本体の印（「付属品：本体のみ」はベルト等の単品の説明にも使われるので数えない。「腕時計本体」は数える）
_DESC_BODY = re.compile(
    r"稼働|稼動|動作(確認|品|良好|して|中|問題|は)|電池|日差|運針|時刻合わせ|(腕?時計)本体"
    r"|(?<!時計)本体(?!のみ|だけ|は付|は含|なし|無し)")
# 「専用」は後ろにベルト・ケース等が続く時だけ部品の語（専用レザーベルト・専用工具。シャア専用 G-SHOCK・サウナ専用腕時計は違う）
_DEDICATED_PART = re.compile(r"\S{0,4}?(ベルト|バンド|ブレス|ケース|ボックス|box|箱|工具|ツール|ストラップ|カバー|充電器|尾錠|バックル)")


def _part_hits(regex, t: str):
    out = []
    for m in regex.finditer(t):
        word = m.group(0)
        # カタカナの語のすぐ後ろにカタカナが続く場合は別の語の一部（コマンダー・バンドル 等）
        if _KATAKANA_WORD.match(word) and _KATAKANA_CHAR.match(t, m.end()):
            continue
        if _FOLLOWED_BY_EXTRA.match(t[m.end():m.end() + 14]):
            continue
        before = t[max(0, m.start() - 3):m.start()]
        if "新品" in before or "余り" in before:   # 新品風防・新品ベルト（本体の整備の説明）・余りコマ（本体の付属）
            continue
        if word == "専用" and (not _DEDICATED_PART.match(t, m.end()) or t[m.start() - 1:m.start()] == "様"):
            continue
        out.append(word)
    return out


def non_watch_reason(title: Optional[str], category_id: Optional[int] = None,
                     description: Optional[str] = None) -> Optional[str]:
    """
    商品名（と説明文の本体の記載）から時計本体ではない（部品・付属品だけ）と明確に分かる場合はその理由、それ以外は None。
      1) 本体以外の明記（〜のみ・空箱・ムーブメントの部品取り）
      2) 部品であることがはっきりした語（部品・パーツ・〜用・替えベルト 等）: 商品名に稼働・電池等の本体の記載が無ければ
      3) コマ・尾錠・風防・保証書 等: 2) に加え、説明文に稼働・電池等の記載も無ければ
      4) ベルト・バンド・箱・ケース 等: 商品名に時計の語・型番も無く、説明文に本体の記載も無ければ
         （「純正ベルト」等の純正の付属品は型番を本体の印にしない）
    """
    t = _norm(title)
    for m in _NON_WATCH_EXPLICIT.finditer(t):
        if "本体" in t[max(0, m.start() - 8):m.start()]:   # 「本体とベルトのみ」は本体の商品
            continue
        return f"本体以外の明記「{m.group(0)}」"
    # 石数（17石・24石）は本体の印。リューズ・竜頭の部品（「クロノメーター31石Cマークリューズ」）は除く
    strong = bool(_STRONG_BODY.search(t)) or bool(_JEWELS.search(t) and not re.search(r"リューズ|竜頭|りゅうず", t))
    desc_body = bool(description) and bool(_DESC_BODY.search(_norm_desc(description)))
    m = _ACCESSORY_PHRASE.search(t)
    if m and not strong and not desc_body:
        return f"付属品「{m.group(0)}」"
    m = _MODEL_FOR.search(t)
    if m and not strong:
        return f"部品・付属品「{m.group(0)}」"
    parts = _part_hits(_STRICT_PART_RE, t)
    if parts and not strong:
        return f"部品・付属品「{parts[0]}」"
    soft = _part_hits(_SOFT_PART_RE, t)
    if soft:
        # 冊子だけの場合は、商品名の AUTOMATIC 等ではなく稼働・本体の記載だけを本体の印にする
        body = _LIVE_BODY.search(t) if set(soft) == {"冊子"} else strong
        if not body and set(soft) <= _DOC_WORDS:
            # 保証書等だけ: 型番があり新品・未開封等の商品は本体（「新品・未開封・保証書】GA-2100SSH-4AJR」）。
            # 型番だけでは本体の印にしない（「CHANEL J12 H0683 時計 国際保証書」は保証書だけ）
            body = _MODEL_NUMBER.search(t) and (_NEW_ITEM.search(t) or _BOX_WORD.search(t))
        if not body and not desc_body:
            return f"部品・付属品「{soft[0]}」"
    if category_id != SMARTWATCH_CATEGORY_ID:
        amb = _part_hits(_AMBIGUOUS_RE, t)
        if amb:
            # 型番は本体の印。ただし「純正ベルト」等の純正の付属品の型番は除く（時計のケース番号 5E31-6010 等は除かない）
            model = bool(_CASE_NUMBER.search(t)) or (
                bool(_MODEL_NUMBER.search(t)) and not _GENUINE_ACCESSORY.search(t))
            if not (strong or _WEAK_BODY.search(t) or model or desc_body):
                return f"付属品のみ「{amb[0]}」"
    return None


# 説明文: 本体が無いことの明記・「〜のみの出品」
_DESC_NO_BODY = re.compile(
    r"(時計)?本体(は|が)?(付属|含まれ|ついて|付いて|入って|ござい)(い)?(ません|おりません|ない)|本体(なし|無し)"
    r"|本体は(含み|付き|つき)ません|時計本体ではありません|(?<![一-龥ァ-ヶー])時計ではありません"   # 「電波時計ではありません」は除く
)
_DESC_ONLY = re.compile(
    r"(ベルト|バンド|ブレス|ブレスレット|ストラップ|革ヒモ|コマ|駒|部品|パーツ|箱|ケース|ボックス|box|保証書|ギャランティ|冊子"
    r"|説明書|取扱説明書|尾錠|バックル|ベゼル|リューズ|竜頭|風防|文字盤|ムーブメント|モジュール)(部分)?(のみ|だけ)(の)?"
    r"(出品|販売|お取引|お取り引き|です|となります|になります)"
)


def non_watch_reason_desc(description: Optional[str], title: Optional[str] = None) -> Optional[str]:
    """
    説明文に本体が無いことが明記されていればその理由。「付属品は箱のみです」「本体とベルトのみの出品」は本体の商品。
    「〜のみの出品」は、商品名に稼働・本体等の記載があれば本体の商品とする（「ORIENT … 稼働 新電池」の説明文の「ケースのみの販売」）。
    """
    t = _norm_desc(description)
    m = _DESC_NO_BODY.search(t)
    if m:
        return f"説明文「{m.group(0)}」"
    if title and _LIVE_BODY.search(_norm(title)):
        return None
    for m in _DESC_ONLY.finditer(t):
        before = t[max(0, m.start() - 12):m.start()]
        if "付属" in before or "本体" in before:
            continue
        return f"説明文「{m.group(0)}」"
    return None


def precheck(title_jp: Optional[str], description_jp: Optional[str] = None,
             category_id: Optional[int] = None) -> Optional[Tuple[str, str]]:
    """
    腕時計グループの商品を出品しない理由 (code, 理由)。出品してよければ None。
    置時計等 → ペンダント・指輪時計 → 部品・付属品 の順（懐中時計は出品する。pocket_route で 3937 にする）。
    """
    r = clock_reason_jp(title_jp, description_jp)
    if r:
        return CODE_CLOCK, f"置時計・掛時計等: {r}"
    r = pendant_reason(title_jp, description_jp)
    if r:
        return CODE_PENDANT, f"ペンダントウォッチ・指輪時計: {r}"
    r = non_watch_reason(title_jp, category_id, description_jp) or (
        non_watch_reason_desc(description_jp, title_jp) if description_jp else None)
    if r:
        return CODE_PARTS, f"時計本体を含まない部品・付属品: {r}"
    return None


# ------------------------------------------------------------------
# 英語の表現（判定を通った腕時計・懐中時計だけ）
# ------------------------------------------------------------------
# 翻訳・説明文生成のプロンプトに加える（腕時計グループの商品だけ）
WATCH_PROMPT_RULE = """
### WATCH RULE
- This item is a watch (wristwatch or pocket watch), not a clock. Translate 時計 as "Watch". Never use the word "Clock" (except in "o'clock").
- 電波時計 / 電波ソーラー = "Radio-Controlled Watch" / "Solar Radio-Controlled" (not "Radio Clock", "Radio Wave Clock", "Electric Wave Clock").
- 世界時計 / ワールドタイム = "World Time" (not "World Clock").
- 鉄道時計 (懐中時計) = "Railroad Pocket Watch" (not "Railway Clock").
""".strip()

# 説明文の言い換え（タイトルは mst.title_replace_rules に同じ規則がある）。長い表現から順に
_DESC_RULES = [
    # (表現, 単数, 複数)
    (re.compile(r"\bradio[ \t-]+controlled[ \t]+clock(s?)\b", re.I), "radio-controlled watch", "radio-controlled watches"),
    (re.compile(r"\b(?:radio|electric)[ \t]+wave[ \t]+clock(s?)\b", re.I), "radio-controlled watch", "radio-controlled watches"),
    (re.compile(r"\bradio[ \t]+clock(s?)\b", re.I), "radio-controlled watch", "radio-controlled watches"),
    (re.compile(r"\bworld[ \t]+clock(s?)\b", re.I), "world time", "world time"),
]
_RAIL_RE = re.compile(r"\brail(?:way|road)s?[ \t]+clock(s?)\b", re.I)
_POCKET_WORD = re.compile(r"(?<!Railroad )\bpocket[ \t]+watch\b", re.I)


def _case_like(src: str, out: str) -> str:
    """
    元の表現の大文字・小文字に合わせる。
    Radio Clock → Radio-Controlled Watch、Radio-controlled clock → Radio-controlled watch、radio clock → radio-controlled watch
    """
    if src.isupper() and len(src) > 3:
        return out.upper()
    last = re.findall(r"[A-Za-z]+", src)[-1]
    if last[:1].isupper():   # 各語が大文字始まり（タイトル・見出しの書き方）
        return re.sub(r"(^|[\s-])([a-z])", lambda m: m.group(1) + m.group(2).upper(), out)
    return out[:1].upper() + out[1:] if src[:1].isupper() else out


def fix_watch_description(text: Optional[str], category_id_ebay: Optional[str]) -> str:
    """腕時計・懐中時計カテゴリーの英語説明文の Clock の誤訳を直す（atomic clock・o'clock・単独の clock はそのまま）。"""
    s = text or ""
    if str(category_id_ebay or "") not in WATCH_CATEGORY_IDS or not re.search(r"clock", s, re.I):
        return s
    for rx, one, many in _DESC_RULES:
        s = rx.sub(lambda m, one=one, many=many: _case_like(m.group(0), many if m.group(1) else one), s)
    pocket = str(category_id_ebay) == POCKET_CATEGORY_ID
    one, many = ("railroad pocket watch", "railroad pocket watches") if pocket else ("railroad watch", "railroad watches")
    return _RAIL_RE.sub(lambda m: _case_like(m.group(0), many if m.group(1) else one), s)


_BARE_CLOCK = re.compile(r"(?<!o')(?<!o’)(?<![A-Za-z-])clock(?![A-Za-z-])", re.I)


def fix_watch_title(title_en: Optional[str], title_jp: Optional[str], category_id_ebay: Optional[str]) -> str:
    """
    腕時計・懐中時計カテゴリーの英語タイトルの仕上げ（title_replace_rules の後）。
      - 「Railroad Pocket Watch」と別に「Pocket Watch」があれば重複を消す
      - 単独の Clock: 日本語の商品名が「時計・ウォッチ」でクロックの記載が無い時だけ、Watch にする
        （タイトルに Watch が既にあれば Clock を消す）。置時計等（clock_reason_en・clock_reason_jp）は変えない
    """
    s = title_en or ""
    if str(category_id_ebay or "") not in WATCH_CATEGORY_IDS:
        return s
    if re.search(r"\bRailroad Pocket Watch\b", s, re.I) and _POCKET_WORD.search(s):
        s = _POCKET_WORD.sub("", s)
    jp = _norm(title_jp)
    if (_BARE_CLOCK.search(s) and not clock_reason_en(s) and not clock_reason_jp(title_jp)
            and re.search(r"時計|ウォッチ", jp) and "クロック" not in jp):
        if re.search(r"\bwatch(es)?\b", _BARE_CLOCK.sub("", s), re.I):
            s = _BARE_CLOCK.sub("", s)
        else:
            s = _BARE_CLOCK.sub(lambda m: "WATCH" if m.group(0).isupper() else "Watch", s)
    s = re.sub(r"\s+", " ", s).strip()
    return re.sub(r" ([,.;:!?])", r"\1", s)


# ------------------------------------------------------------------
# 5) スマートウォッチ（2026-12-07。谷川④ の米国向け新規自動出品だけ）
# ------------------------------------------------------------------
# 谷川④ の腕時計グループでスマートウォッチと分かる商品は、通常の腕時計（31387）では出品しない。
# eBay Smart Watches（178893）で出品できるのは、その SKU の正確な機種（型番）・地域版が確認済みで、
# その機種・地域版の FCC ID が確認済みの時だけ（Item Specifics に FCC ID と 178893 の必須項目を入れる）。
# 確認済みでなければ「保留(FCC ID未確認)」にして出品しない（出品不可flg は立てない。他のアカウントには影響しない）。
#
# スマートウォッチの識別（出品しない方向にだけ使う）:
#   - 仕入先のスマートウォッチのカテゴリー（Yahoo!フリマ 40976。プリセットの mst.presets_lookup.category_id か
#     商品詳細の categoryList の最下層）。候補の取得（publish_ebay.TAKE_ONE_SQL）でも同じプリセットを外す
#   - 日本語の商品名のスマートウォッチ・Apple Watch 等の語（SMARTWATCH_TITLE_RE）
# 仕入先の商品名・説明文の型番・FCC ID・「〜と同じ機種」は未確認の値なので、FCC ID・機種の決定には使わない。
#
# 登録（コードの変更として登録する。DB には入れない）:
#   VERIFIED_SMARTWATCH_MODELS: (ブランド, 正確な型番, 地域版) → FCC ID と 178893 の必須項目。
#     FCC の公式の記録（https://apps.fcc.gov/ 等 fcc.gov の Grant）で、その型番・地域版の FCC ID と人が確認したものだけ。
#   VERIFIED_SMARTWATCH_SKUS: (仕入先, 商品ID) → 確認済みの機種のキー・バンドの素材。
#     商品の実物（裏蓋・本体の刻印・設定画面の型番等）で、その SKU の型番・地域版を人が確認したものだけ。
#   推測・類似機種・仕入先ページの記載だけの値は登録しない。書式・出典・確認日の欠けた行は使わない（verified_smartwatch_errors）。
SMARTWATCH_EBAY_CATEGORY_ID = "178893"    # eBay Smart Watches（米国。leaf）
SMARTWATCH_ACCOUNTS = frozenset({"谷川④"})  # この判定をするアカウント（他のアカウントは従来どおり）
SMARTWATCH_MARKETPLACE = "EBAY_US"        # apps/adapters/ebay_api.create_offer の marketplaceId
SMARTWATCH_SOURCE_CATEGORIES = {"ＰａｙＰａｙフリマ": (SMARTWATCH_CATEGORY_ID,)}   # 仕入先 → スマートウォッチのカテゴリーID
SMARTWATCH_HOLD_HEAD = "保留(FCC ID未確認)"

SMARTWATCH_TITLE_RE = re.compile(
    r"スマートウォッチ|スマートウオッチ|smart ?watch|apple ?watch|アップル ?ウォッチ|galaxy ?watch|ギャラクシー ?ウォッチ"
    r"|pixel ?watch|ピクセル ?ウォッチ|fitbit|フィットビット|wear ?os|amazfit|アマズフィット|huawei ?watch|ファーウェイ ?ウォッチ"
    r"|xiaomi ?(?:smart ?band|watch)|mi ?band|redmi ?watch|ticwatch"
)

# (ブランド, 正確な型番, 地域版) → 確認済みの値。例（値は架空。この形で登録する）:
#   ("Brand", "MODEL-123", "US"): {
#       "fcc_id": "XXX-MODEL123", "model": "Brand Watch 1", "case_size": "41 mm",
#       "compatible_os": ["iOS - Apple"], "source": "https://apps.fcc.gov/oetcf/eas/reports/GenericSearch.cfm",
#       "verified_by": "確認者", "verified_at": "2026-12-07"},
VERIFIED_SMARTWATCH_MODELS: dict = {}
# (仕入先, 商品ID) → 確認済みの機種。例:
#   ("ＰａｙＰａｙフリマ", "z000000000"): {
#       "model_key": ("Brand", "MODEL-123", "US"), "band_material": "Fluoroelastomer",
#       "evidence": "裏蓋の刻印の写真で型番を確認", "verified_by": "確認者", "verified_at": "2026-12-07"},
VERIFIED_SMARTWATCH_SKUS: dict = {}

_FCC_ID_RE = re.compile(r"^(?:[A-Z0-9]{3}|2[A-Z0-9]{4})-?[A-Z0-9][A-Z0-9\-]{0,13}$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_FCC_SOURCE_RE = re.compile(r"^https://(?:[a-z0-9-]+\.)*fcc\.gov/", re.I)
_MODEL_REQUIRED = ("fcc_id", "model", "case_size", "compatible_os", "source", "verified_by", "verified_at")
_SKU_REQUIRED = ("model_key", "band_material", "evidence", "verified_by", "verified_at")


def _blank(v) -> bool:
    if isinstance(v, (list, tuple)):
        return not v or any(_blank(x) for x in v)
    return not str(v or "").strip()


def _model_entry_error(key, e) -> Optional[str]:
    if not (isinstance(key, tuple) and len(key) == 3 and not _blank(key)):
        return "キーは (ブランド, 正確な型番, 地域版)"
    if not isinstance(e, dict):
        return "値が dict でない"
    missing = [k for k in _MODEL_REQUIRED if _blank(e.get(k))]
    if missing:
        return f"未入力 {missing}"
    if not _FCC_ID_RE.match(str(e["fcc_id"]).strip().upper()):
        return f"FCC ID の書式でない {e['fcc_id']!r}"
    if not _FCC_SOURCE_RE.match(str(e["source"])):
        return f"出典が fcc.gov でない {e['source']!r}"
    if not _DATE_RE.match(str(e["verified_at"])):
        return f"確認日が YYYY-MM-DD でない {e['verified_at']!r}"
    return None


def _sku_entry_error(key, e, models) -> Optional[str]:
    if not (isinstance(key, tuple) and len(key) == 2 and not _blank(key)):
        return "キーは (仕入先, 商品ID)"
    if not isinstance(e, dict):
        return "値が dict でない"
    missing = [k for k in _SKU_REQUIRED if _blank(e.get(k))]
    if missing:
        return f"未入力 {missing}"
    if not _DATE_RE.match(str(e["verified_at"])):
        return f"確認日が YYYY-MM-DD でない {e['verified_at']!r}"
    mk = e["model_key"]
    if not isinstance(mk, tuple) or mk not in models:
        return f"機種 {mk!r} が VERIFIED_SMARTWATCH_MODELS に無い"
    m_err = _model_entry_error(mk, models[mk])
    if m_err:
        return f"機種 {mk!r} の登録が不完全: {m_err}"
    return None


def verified_smartwatch_errors(models=None, skus=None):
    """登録の書式の誤り [(表, キー, 理由)]。誤りのある行は resolve_smartwatch で使わない。"""
    models = VERIFIED_SMARTWATCH_MODELS if models is None else models
    skus = VERIFIED_SMARTWATCH_SKUS if skus is None else skus
    out = [("models", k, r) for k, v in models.items() for r in [_model_entry_error(k, v)] if r]
    out += [("skus", k, r) for k, v in skus.items() for r in [_sku_entry_error(k, v, models)] if r]
    return out


def smartwatch_applies(account: Optional[str]) -> bool:
    """スマートウォッチの判定をするアカウント（谷川④）か。"""
    return (account or "") in SMARTWATCH_ACCOUNTS


def smartwatch_reason(vendor_name: Optional[str], preset_category_id=None, vendor_category_id=None,
                      title_jp: Optional[str] = None) -> Optional[str]:
    """
    スマートウォッチと分かればその理由（出品を止める・178893 にする方向にだけ使う）。
    仕入先のスマートウォッチのカテゴリー（プリセット・商品詳細）か、日本語の商品名のスマートウォッチの語。
    """
    cats = {str(c) for c in SMARTWATCH_SOURCE_CATEGORIES.get(vendor_name or "", ())}
    if cats and str(preset_category_id or "") in cats:
        return f"仕入先のスマートウォッチのプリセット（カテゴリー {preset_category_id}）"
    if cats and str(vendor_category_id or "") in cats:
        return f"仕入先のスマートウォッチのカテゴリー（{vendor_category_id}）"
    m = SMARTWATCH_TITLE_RE.search(_norm(title_jp))
    if m:
        return f"商品名に「{m.group(0)}」"
    return None


def _brand_key(s: Optional[str]) -> str:
    return re.sub(r"[\s\-_.]+", "", unicodedata.normalize("NFKC", s or "")).lower()


def resolve_smartwatch(vendor_name: Optional[str], vendor_item_id: Optional[str], brand_en: Optional[str],
                       models=None, skus=None):
    """
    確認済みの SKU → 機種 → FCC ID を引く。(specifics, None) か (None, 保留の理由)。
    specifics は 178893 の Item Specifics（Brand はプリセットのブランドのまま。登録のブランドと一致する時だけ）。
    """
    models = VERIFIED_SMARTWATCH_MODELS if models is None else models
    skus = VERIFIED_SMARTWATCH_SKUS if skus is None else skus
    key = (vendor_name or "", vendor_item_id or "")
    e = skus.get(key)
    if e is None:
        return None, "この SKU の機種（型番・地域版）と FCC ID が確認済みとして登録されていない"
    err = _sku_entry_error(key, e, models)
    if err:
        return None, f"確認済みの登録が不完全: {err}"
    mk = e["model_key"]
    m = models[mk]
    if _brand_key(mk[0]) != _brand_key(brand_en):
        return None, f"登録のブランド {mk[0]!r} がプリセットのブランド {brand_en!r} と違う"
    os_list = m["compatible_os"]
    return {
        "fcc_id": str(m["fcc_id"]).strip().upper(),
        "model": str(m["model"]).strip(),
        "model_number": mk[1],
        "region": mk[2],
        "case_size": str(m["case_size"]).strip(),
        "band_material": str(e["band_material"]).strip(),
        "compatible_os": [str(x).strip() for x in (os_list if isinstance(os_list, (list, tuple)) else [os_list])],
    }, None


# mst.title_replace_rules に登録する規則（2026-12-03。apps/publish/sql/clock_in_watches_title_rules_20261203.sql）
TITLE_RULES = [
    ("Radio-Controlled Clock", "Radio-Controlled Watch", None),
    ("Radio Controlled Clock", "Radio-Controlled Watch", None),
    ("Radio Wave Clock", "Radio-Controlled Watch", None),
    ("Electric Wave Clock", "Radio-Controlled Watch", None),
    ("Radio Clock", "Radio-Controlled Watch", None),
    ("World Clock", "World Time", None),
    ("Railway Clock", "Railroad Pocket Watch", POCKET_CATEGORY_ID),
    ("Railroad Clock", "Railroad Pocket Watch", POCKET_CATEGORY_ID),
    ("Railway Clock", "Railroad Watch", WRIST_CATEGORY_ID),
    ("Railroad Clock", "Railroad Watch", WRIST_CATEGORY_ID),
]


def title_rule_rows():
    """(pattern, replacement, category_id_ebay) の行。None は 31387・3937 の両方。"""
    out = []
    for pat, rep, cat in TITLE_RULES:
        for c in ([cat] if cat else list(WATCH_CATEGORY_IDS)):
            out.append((pat, rep, c))
    return out
