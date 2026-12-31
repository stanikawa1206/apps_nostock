# -*- coding: utf-8 -*-
from __future__ import annotations

# =========================
# DB接続（SQL Server）
# 方針:
# - pyodbc に統一
# - SQLAlchemy / Engine は使用しない
#   （ODBC18 の SSL 検証差異で VPS で事故るため）
# =========================

"""
共通ユーティリティ集（Keepa以外）

重要な設計方針:
- import 時に外部API(OpenAI)の初期化で落ちないようにする
  → OpenAI は get_openai_client() 呼び出し時にのみ初期化（遅延初期化）
"""

import os
import re
import sys
import time
import logging
import unicodedata
import smtplib
from pathlib import Path
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional, Tuple, Dict, List

import requests
import pyodbc
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email import encoders

from apps.common.watch_check import WATCH_CATEGORY_GROUP, WATCH_PROMPT_RULE


# ------------------------------------------------------------
# .env 読み込み（ここは import 時にやってOK）
# ------------------------------------------------------------
load_dotenv()


# =========================
# 価格計算（GA用の想定値）
# =========================
USD_JPY_RATE = 155.0   # 為替レート
PROFIT_RATE = 0.10     # 利益率
EBAY_FEE_RATE = 0.17   # eBay手数料
DOMESTIC_SHIPPING_JPY = 380   # 国内GAセンターまで送料
INTL_SHIPPING_JPY = 3300      # 国際送料
DUTY_RATE = 0.15              # 関税


from decimal import Decimal, ROUND_HALF_UP
from typing import Optional, Tuple


def compute_cost_range_jpy_from_usd_range(
    mode: str,
    low_usd_target: float,
    high_usd_target: float
) -> Optional[Tuple[int, int]]:
    """
    USDレンジから許容仕入原価レンジ(JPY)を逆算する。

    ルール:
        mode == "DDP" → 常にDDP計算
        mode == "GA"  → USD >= 500 は GA
                         USD < 500  は DDP
    """

    mode_up = mode.upper()
    bag = mode_up == "DDP_BAG"
    if bag:
        mode_up = "DDP"

    rate = Decimal(str(USD_JPY_RATE))
    p = Decimal(str(PROFIT_RATE))
    f = Decimal(str(EBAY_FEE_RATE))

    low = Decimal(str(low_usd_target))
    high = Decimal(str(high_usd_target))

    if low > high:
        raise ValueError("low_usd_target > high_usd_target")

    def calc_cost(usd: Decimal, effective_mode: str) -> Decimal:
        if effective_mode == "GA":
            ship = Decimal(DOMESTIC_SHIPPING_JPY)
            duty = Decimal("0")
            # duty = Decimal(str(DUTY_RATE))
        elif effective_mode == "DDP":
            ship = Decimal(4000 if bag else INTL_SHIPPING_JPY)
            duty = Decimal(str(DUTY_RATE))
        else:
            raise ValueError(f"未知のmodeです: {effective_mode}")

        denom = Decimal("1") - p - f - duty
        if denom <= 0:
            raise ValueError("利益率＋手数料率＋関税率の合計が1.0以上です。")

        return usd * rate * denom - ship

    # --- effective_mode 決定ロジック ---
    def effective_mode_by_usd(usd: Decimal) -> str:
        if mode_up == "DDP":
            return "DDP"
        elif mode_up == "GA":
            return "GA" if usd >= Decimal("500") else "DDP"
        else:
            raise ValueError(f"未知のmodeです: {mode}")

    # low と high をそれぞれ計算
    min_cost = calc_cost(low, effective_mode_by_usd(low))
    max_cost = calc_cost(high, effective_mode_by_usd(high))

    # 円単位に丸め
    min_cost_jpy = int(min_cost.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    max_cost_jpy = int(max_cost.quantize(Decimal("1"), rounding=ROUND_HALF_UP))

    if min_cost_jpy < 0:
        min_cost_jpy = 0

    return min_cost_jpy, max_cost_jpy

from decimal import ROUND_UP

# -------------------------
# 価格の心理調整（ここ追加）
# -------------------------
def adjust_price(price: Decimal) -> Decimal:
    """
    例:
    315.27 → 320 → 319.99
    """
    rounded = (price / Decimal("10")).to_integral_value(rounding=ROUND_UP) * Decimal("10")
    adjusted = rounded - Decimal("0.01")
    return adjusted

def compute_start_price_usd(
    cost_jpy: int,
    mode: str,
    low_usd_target: Optional[float] = None,
    high_usd_target: Optional[float] = None,
    *, bag_shipping_jpy: int = 4000,
) -> Optional[str]:
    """
    新ロジック版 start price 計算

    ■ 基本思想
    mode="GA" は「GA対象の可能性がある」という意味に変更。
    そのため GA計算 と DDP計算 の両方を行い、
    より有利（＝安い）方を採用する。

    ■ 挙動まとめ

    mode="DDP":
        - DDP方式のみで計算
        - レンジ外なら None

    mode="GA":
        - GA方式で計算
        - DDP方式で計算
        - レンジ内のものだけを候補とする
        - 両方有効なら安い方を採用
        - GA計算を採用し、価格が 450〜525 の場合は 525 に引き上げ
        - 両方レンジ外なら None

    ※ GA強制525ロジックは戦略的価格ジャンプ
    """

    cost = Decimal(cost_jpy)
    mode_up = mode.upper()

    rate = Decimal(str(USD_JPY_RATE))
    p = Decimal(str(PROFIT_RATE))
    f = Decimal(str(EBAY_FEE_RATE))

    # レンジは optional
    low = Decimal(str(low_usd_target)) if low_usd_target is not None else None
    high = Decimal(str(high_usd_target)) if high_usd_target is not None else None

    # ---------------------------------------------------------
    # 内部ヘルパー：計算ロジック本体
    # ---------------------------------------------------------
    def calc_usd(ship_jpy: Decimal, duty_rate: Decimal) -> Decimal:
        """
        共通価格計算式

        売価 = (cost + ship) / (1 - 利益率 - 手数料率 - 関税率)
        """
        denom = Decimal("1") - p - f - duty_rate
        if denom <= 0:
            raise ValueError("利益率＋手数料率＋関税率の合計が1.0以上です。")

        base = cost + ship_jpy
        jpy_total = base / denom
        usd = (jpy_total / rate).quantize(
            Decimal("0.01"),
            rounding=ROUND_HALF_UP
        )
        return usd

    # =========================================================
    # mode = DDP の場合（従来通り）
    # =========================================================
    if mode_up in ("DDP", "DDP_BAG"):

        if mode_up == "DDP_BAG" and bag_shipping_jpy not in (4000, 5000, 7000):
            raise ValueError("バッグ送料区分が不正です")
        ship = Decimal(bag_shipping_jpy if mode_up == "DDP_BAG" else INTL_SHIPPING_JPY)
        duty = Decimal(str(DUTY_RATE))

        usd_ddp = calc_usd(ship, duty)
        final_price = usd_ddp
 
    # =========================================================
    # mode = GA の場合（新ロジック）
    # =========================================================
    elif mode_up == "GA":

        ship_ga = Decimal(DOMESTIC_SHIPPING_JPY)
        duty_ga = Decimal("0")
        # duty_ga = Decimal(str(DUTY_RATE)) # 26/07/22 変更
        usd_ga = calc_usd(ship_ga, duty_ga)

        ship_ddp = Decimal(INTL_SHIPPING_JPY)
        duty_ddp = Decimal(str(DUTY_RATE))
        usd_ddp = calc_usd(ship_ddp, duty_ddp)

        GA_THRESHOLD = Decimal("450.00")
        GA_FORCE_PRICE = Decimal("525.00")

        # -------------------------
        # ① usd_ddp < 450
        # -------------------------
        if usd_ddp < GA_THRESHOLD:
            final_price = usd_ddp

        # -------------------------
        # ② GAゾーン強制525
        # -------------------------
        elif usd_ga <= GA_FORCE_PRICE:
            final_price = GA_FORCE_PRICE

        # -------------------------
        # ③ usd_ga > 525
        # -------------------------
        else:
            final_price = usd_ga

    # -------------------------
    # 最終レンジチェック
    # -------------------------
    # apps/common/utils.py の 234行目付近

    # --- 診断用コードの挿入 ---
    if 'final_price' not in locals():
        print(f"!!! CRITICAL BUG !!!")
        print(f"Variable 'final_price' was NEVER assigned.")
        print(f"Input Data -> mode: '{mode}', jpy_price: {cost_jpy}")
        # 他にも計算に使っている変数があればここに並べる
        # print(f"Context -> rate: {rate}, fee: {fee}")
        final_price = 0 # 一時的にエラー回避して続行させる
    # -------------------------


    if low is not None and high is not None:
        if final_price < low or final_price > high:
            return None
        # ここにあった return を外に出す

    # low, high が None の場合でも、ここを通るようにする
    final_price = adjust_price(final_price)
    return f"{final_price:.2f}"


# ============================================================
# OpenAI（遅延初期化）
# - import 時に OpenAI を初期化しない（DB接続だけ欲しい処理で落ちない）
# ============================================================
_openai_client = None

def get_openai_client():
    """
    OpenAI を使う関数だけが呼ぶ。
    import 時点では例外を出さない。
    """
    global _openai_client
    if _openai_client is not None:
        return _openai_client

    # ここで初めて import（環境差があってもDB用途の import を壊さない）
    from openai import OpenAI  # openai が無いなら、翻訳を呼んだ瞬間に分かりやすく落ちる

    key = os.getenv("OPENAI_API_KEY")
    if not key:
        raise RuntimeError("OPENAI_API_KEY が未設定です（.env を確認）")

    _openai_client = OpenAI(api_key=key)
    return _openai_client


# 危険ワード
_RISKY_KEYWORDS = [
    "クロコダイル", "ワニ", "カイマン", "かいまん",
    "パイソン", "ヘビ", "蛇", "リザード", "トカゲ",
    "オーストリッチ", "ダチョウ", "ミンク", "フォックス", "セーブル",
    "crocodile", "alligator", "caiman",
    "python", "lizard", "ostrich", "mink", "fox fur", "sable","アリゲーター","クロコ",
]

def _norm_for_match(s: str) -> str:
    """
    リスキー判定用の正規化:
    - NFKC（全角英数などの揺れを潰す）
    - lower
    - 記号はスペースに寄せて連結検知を安定させる
    """
    s = unicodedata.normalize("NFKC", s or "")
    s = s.lower()
    s = re.sub(r"[\u3000\s]+", " ", s)          # 全角/半角スペース整理
    s = re.sub(r"[^0-9a-z\u3040-\u30ff\u4e00-\u9fff ]+", " ", s)  # 記号を空白化
    s = re.sub(r"\s+", " ", s).strip()
    return s

def contains_risky_word(*texts: str) -> bool:
    """
    texts の中に危険ワード（エキゾチック素材など）が含まれていれば True
    """
    text = " ".join(t for t in texts if t)
    norm_text = _norm_for_match(text)

    for kw in _RISKY_KEYWORDS:
        if _norm_for_match(kw) in norm_text:
            return True

    return False



# ============================================================
#  eBay タイトル翻訳 — Premium → gpt-4o、それ以外 → gpt-4o-mini
# ============================================================
_PREMIUM_BRANDS_EN = {"HERMES", "LOUIS VUITTON", "CHANEL"}


def is_premium_brand(jp_title: str, description_jp: str | None, fixed_brand_en: str | None = None) -> bool:
    if fixed_brand_en:
        return fixed_brand_en in _PREMIUM_BRANDS_EN
    return False

def apply_hermes_stole_rules(title: str, jp_title: str, desc: str) -> str:
    jp_all = (jp_title or "") + (desc or "")

    is_hermes = "HERMES" in title.upper()
    is_carre = any(k in jp_all for k in ["カレ90", "カレ140", "カレ45"])


    stole_words = ("ストール", "ショール", "スカーフ", "マフラー")
    has_stole_word = any(w in jp_all for w in stole_words)
    has_size_cross = bool(re.search(r"\d+\s*[×x]\s*\d+", jp_all))

    is_stole = has_stole_word or has_size_cross

    if not (is_hermes and is_stole and not is_carre):
        return title

    remove_words = [
        r"\bFringe\b",
        r"\bElephant\b",
        r"\bHorse\b",
        r"\bAnimal\b",
        r"\bMade in France\b",
        r"\bFrance\b",
    ]

    t = title
    for pat in remove_words:
        t = re.sub(pat, "", t, flags=re.IGNORECASE)

    t = re.sub(r"\s{2,}", " ", t).strip(" -|/")
    return t

def _norm_spaces(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").strip())

def remove_hashtags(text: str) -> str:
    return re.sub(r"#\S+", "", text).strip()

def translate_to_english(
    jp_title: str,
    description_jp: str | None = None,
    expected_brand_en: str | None = None,
    category_group: str | None = None,
) -> str:
    jp_title = (jp_title or "").strip()
    if not jp_title:
        return ""
    # 腕時計グループは「時計」を Clock と訳さない（eBay LP_KWS_ClockinWatches。2026-12-03 apps/common/watch_check.py）
    watch_rule = WATCH_PROMPT_RULE if category_group == WATCH_CATEGORY_GROUP else ""

    description_jp = description_jp or ""

    # ハッシュタグ除去
    description_jp = remove_hashtags(description_jp)

    desc_block = description_jp if description_jp.strip() else "(no description)"

    # モデル選択
    if is_premium_brand(jp_title, description_jp, fixed_brand_en=expected_brand_en) or contains_risky_word(jp_title, description_jp):
        use_model = "gpt-4o"
    else:
        use_model = "gpt-4o-mini"

    # ブランドは元の商品情報（日本語の商品名・説明文）に書かれているものだけを正しい英語表記で書く（2026-12-04）。
    # 経緯: 初回は「ブランドは必ず expected_brand_en」をプロンプトに入れていた。2026-02-27 の書き換えで差し込みが外れ、
    # 12/02 に文言だけ直したが差し込まれていなかった（効果なし）。プリセットのブランドを強制すると、別ブランドの
    # 商品や無名の商品が混ざった時に実物と違うブランドになる（偽物ポリシー）ため、強制はしない。
    # 検索に使ったブランドは、カナ表記の正しい英語表記（ヴァンドーム青山 → Vendome Aoyama 等）を示すためだけに渡す。
    # プリセットのブランドと違う場合は、出品前のブランド不一致の判定（apps/publish/brand_check.py）で出品しない。
    brand_rule = ""
    if expected_brand_en:
        brand_rule = f"""
### BRAND RULE
- Write a brand ONLY if the Japanese title or description names it. Use its official English spelling.
- This item was found by searching for "{expected_brand_en}". If the Japanese text names this brand
  (in any spelling, e.g. katakana), write it as "{expected_brand_en}".
- If the Japanese text names a different brand, write that brand. NEVER replace it with "{expected_brand_en}".
- If the Japanese text names no brand, do NOT write "{expected_brand_en}" or any other brand.
""".strip()

    prompt = f"""
You are translating a Japanese product title for eBay.

Translate the Japanese title into simple factual English.

STRICT RULES:
- You must NOT add any information.
- You must NOT infer missing details.
- You must NOT guess missing attributes.
- Do NOT add color unless explicitly written in Japanese.
- Do NOT add model names, materials, accessories, or size unless explicitly written in Japanese.
- If information is not present in the Japanese title, you must omit it.
- If you violate these rules, the output is invalid.
- Output only words directly supported by the Japanese title.
- If translation is possible, you must output something. Do not return empty.

- Do NOT use promotional words.
- Forbidden words:
  Rare
  Beautiful
  Gorgeous
  Amazing
  Stunning
  Luxury
  Mint
  Authentic
  Guaranteed
  Elegant
  Classic
  Chic
  Lovely
  Cute
  Stylish
  Fashionable

Keep the title simple and factual.
Use only information explicitly written in Japanese.
{brand_rule}
{watch_rule}

Output only the final English title (max 80 characters).
No quotes. No explanations.

Japanese title:
{jp_title}

Japanese description:
{desc_block}
""".strip()

    try:
        client = get_openai_client()
        resp = client.responses.create(
            model=use_model,
            input=[{"role": "user", "content": prompt}],
            temperature=0,
        )

        text = ""
        if getattr(resp, "output_text", None):
            text = resp.output_text
        else:
            try:
                text = resp.output[0].content[0].text
            except Exception:
                text = ""
        title_en = _norm_spaces(text)

        if not title_en:
            return ""

        title_en = apply_hermes_stole_rules(title_en, jp_title, desc_block)

        title_en = re.sub(
            r"\b(Rare|Beautiful|Gorgeous|Amazing|Stunning|Luxury|Mint|Authentic|Guaranteed)\b",
            "",
            title_en,
            flags=re.IGNORECASE
        )

        title_en = re.sub(r"\s{2,}", " ", title_en).strip()


        if len(title_en) > 80:
            cut = title_en[:80]
            if " " in cut:
                cut = cut[:cut.rfind(" ")]
            title_en = cut.strip()

        return title_en
    except Exception as e:
        print(f"[WARN] translate_to_english failed: {e}")
        return ""

# =========================
# eBay外連絡誘導の除去（Offering to Buy or Sell Outside of eBay Policy対策）
# =========================
# 単純な電話番号・メールアドレス・URLはここでルールベースに除去する。
# 住所・SNSアカウント・「店舗へお問い合わせください」等の文章による外部連絡誘導と、
# 仕入先独自の取引条件・免責事項は strip_seller_terms_and_contact() でAI判定して除去する。
# 2026-12-04: 以前の strip_authenticity_doubt・strip_no_return_policy は英語の文言を翻訳前の日本語にかけていたため
# 初回から何も消していなかった（削除）。返品不可等の取引条件は strip_seller_terms_and_contact で除く。
# 真贋の不確実性（正規店購入ではない等）は商品の事実として残す（偽物疑いの判定は元の日本語で別に行う）。

_URL_CUT_PATTERNS = [
    r"https?://\S+",
    r"\bwww\.\S+",
]

_EMAIL_CUT_PATTERN = r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"

# 日本の電話番号表記（携帯 090/080/070、市外局番付き固定電話、0120等のフリーダイヤル）
_PHONE_CUT_PATTERNS = [
    r"(?<!\d)0\d{1,4}-\d{1,4}-\d{3,4}(?!\d)",
    r"(?<!\d)0\d{9,10}(?!\d)",
]

def strip_contact_info(text: str) -> str:
    """
    電話番号・メールアドレス・URLをルールベースで除去する。
    （住所・SNS・問い合わせ誘導文・取引条件はAI判定側 strip_seller_terms_and_contact で対応）
    """
    t = text or ""
    for pat in [_EMAIL_CUT_PATTERN, *_URL_CUT_PATTERNS, *_PHONE_CUT_PATTERNS]:
        t = re.sub(pat, "", t, flags=re.IGNORECASE)
    t = re.sub(r"[ \t]{2,}", " ", t)
    t = re.sub(r"\n{2,}", "\n\n", t).strip()
    return t


def strip_seller_terms_and_contact(description_jp: str) -> str:
    """
    商品説明（日本語）から、英語の説明文に載せてはいけない記載を GPT で除去する（英訳の「前」に1回）。
      1) eBay 外での連絡につながる記載（店舗名・住所・営業時間・SNS・問い合わせ誘導など）
      2) 仕入先独自の取引条件・免責事項（2026-12-04 追加。eBay の SR_Responsibilty_disclaimers 等で出品が拒否された）
         送料・配送方法・梱包・保険/補償・返品/返金/キャンセル・免責（配送事故・見落とし等）・支払い・評価・コメント・
         値下げ交渉・落札/購入手続き、「神経質な方はご遠慮ください」等の購入者への要求
    商品の状態・傷・欠陥・動作・付属品・サイズ・素材・真贋に関する事実や不確実性は残す。
    失敗した時は元の文を返す（説明文生成の指示でも取引条件は書かせない）。
    """
    text = (description_jp or "").strip()
    if not text:
        return text

    client = get_openai_client()

    prompt = f"""
You are cleaning a Japanese secondhand-marketplace product description that will be rewritten into an eBay listing description.
On eBay, shipping, payment, returns and buyer protection are set by eBay and the eBay seller, NOT by this text.

Remove these parts:
A) Anything that directs the buyer to contact the seller outside of eBay:
- store name / shop name / seller or business name, physical address or location, business hours
- phone number, contact person, requests like "please mention this number/code when inquiring"
- SNS or messaging accounts (LINE, Instagram, X, Facebook, etc.) and requests to follow/add/DM them
- invitations to visit the store, call, email, or otherwise contact the seller outside eBay
B) The original seller's own transaction terms and disclaimers:
- shipping fee, shipping method or carrier, packaging, shipping days, anonymous shipping, combined shipping
- insurance, compensation, tracking for an extra fee, who is responsible for loss or damage in delivery
- returns, refunds, exchanges, cancellations, "no claims / no returns" (ノークレーム・ノーリターン)
- disclaimers of responsibility (e.g. 責任を負いかねます, 見落としがあってもご容赦ください, 自己責任で)
- payment methods and deadlines, bidding/auction/purchase procedures, receipt confirmation, ratings/reviews
- price negotiation / discount requests, comments/questions policy, bundle requests, "immediate purchase OK"
- requests or warnings to buyers such as 神経質な方はご遠慮ください, 完璧を求める方は購入をお控えください,
  ご理解のある方のみ, 購入前にプロフィールをご確認ください
- greetings and thanks to the buyer (ご覧いただきありがとうございます, よろしくお願いします)

Keep everything about the product itself exactly as-is, including:
- condition, scratches, stains, defects, flaws, repairs, odor, wear, missing parts
- whether it works, was tested or not tested, battery status, junk/for-parts status
- included accessories, box, manual, warranty card, size, measurements, model number, material, color, brand
- authenticity facts or uncertainty (where/how it was bought, appraised or not, guarantee card, cannot confirm authenticity)
- "photos are part of the description", color differences due to monitors, used item notes about the item's condition

Rules:
- Do not translate or paraphrase. Only delete the parts above, keep the rest of the Japanese text unchanged.
- If a sentence mixes product facts and terms, keep the product facts and delete only the terms.
- Do not invent or add anything.
- If nothing needs to be removed, return the original text unchanged.
- Return plain text only. No JSON, no markdown, no explanation, no quotes.

Japanese text:
{text}
""".strip()

    try:
        resp = client.responses.create(
            model="gpt-4o-mini",
            input=prompt,
            temperature=0,
        )
        cleaned = (resp.output_text or "").strip()
        return cleaned or text
    except Exception as e:
        print(f"[WARN] strip_seller_terms_and_contact failed: {e}")
        return text


# 翻訳後の安全網（2026-12-04）: 日本語の段階で消し切れなかった仕入先の取引条件・免責の文を、英語の説明文から
# 文単位で取り除く。過去の拒否13件と通常の説明文30件で、AI の除去と説明文生成の指示だけでは「配送事故の責任は
# 負いかねます」「返品・返金不可」「神経質な方はご遠慮ください」「送料無料・匿名配送」が残ったため。
# 商品そのものの事実（傷・欠陥・動作・付属品・梱包箱の傷・見落としの可能性など状態の不確実性）は対象にしない。
# 取引条件・免責（文ごと消す）
_SELLER_TERM_RE = re.compile(
    r"not (?:be )?(?:held )?(?:responsible|liable)|(?:cannot|can't|can not|do not|don't|will not|won't) (?:take|accept|bear|assume) "
    r"(?:any )?(?:responsibility|liability)|no (?:responsibility|liability)|at (?:your|the buyer'?s) own risk"
    r"|buyer'?s (?:own )?responsibility|insurance|compensat"
    r"|no[- ]?claims?\b|no complaints?"
    r"|refrain from|if you are (?:sensitive|nervous|particular|concerned|not familiar)|not sensitive to|(?:sensitive|nervous) (?:people|buyers)"
    r"|(?:seek|seeking|looking for|want) (?:a |an )?(?:perfect|perfection|flawless)|perfectionists?"
    r"|\bbid(?:s|ding|der|ders)?\b|after (?:winning|the auction ends)"
    r"|payment|leav(?:e|ing) (?:a |positive )?(?:rating|feedback)|(?:price|discount) (?:negotiation|reduction|request)s?",
    re.IGNORECASE,
)
# 返品・返金・交換・キャンセルの条件（"Return to Tiffany" 等の商品名は対象にしない）
_SELLER_RETURN_RE = re.compile(
    r"\b(?:returns?|refunds?|exchanges?|cancell?ations?|cancel)\b(?![ \-]to tiffany)",
    re.IGNORECASE,
)
_RETURN_CONDITION_RE = re.compile(
    r"\bnot\b|\bno\b|cannot|can't|accept|allow|possible|within|policy|provided|issued|guarantee|full refund|after (?:purchase|delivery|receipt)",
    re.IGNORECASE,
)
# 仕入先の配送方法・送料（付属品・箱・ケース・傷など商品の事実に触れる文は残す）
_SELLER_SHIPPING_RE = re.compile(
    r"free shipping|anonymous(?:ly)? (?:shipping|delivery)|combined shipping|shipping (?:fee|cost|charge|method)s?"
    r"|ship(?:ped|s)? (?:via|by|within|using|with)\b|deliver(?:y|ed) (?:is expected|within|will)|additional fee"
    r"|yamato|japan post|nekopos|neko ?posu|yu-?packet|yu-?pack|click ?post|letter ?pack|sagawa"
    r"|packaged (?:with|in) [^.]*for shipping|tracking",
    re.IGNORECASE,
)
_PRODUCT_FACT_RE = re.compile(
    r"\b(?:included|includes|including|comes with|accessor(?:y|ies)|box(?:es)?|dust ?bag|case|wear|scratch(?:es)?|stain|damage[sd]?|condition)\b",
    re.IGNORECASE,
)
_HEADING_RE = re.compile(r"^\s*(?:[-*•]\s*)?(?:\*\*|#+\s*)?[^:*.]{1,60}:\s*(?:\*\*)?\s*$|^\s*\*\*[^*]{1,60}\*\*\s*:?\s*$")


def _is_seller_term(sentence: str) -> bool:
    if _SELLER_TERM_RE.search(sentence):
        return True
    if _SELLER_RETURN_RE.search(sentence) and _RETURN_CONDITION_RE.search(sentence):
        return True
    return bool(_SELLER_SHIPPING_RE.search(sentence) and not _PRODUCT_FACT_RE.search(sentence))


def strip_seller_terms_en(text: str) -> str:
    """
    英語の説明文から、仕入先の取引条件・免責の文だけを文単位で取り除く。
    タイトルの行（**Title:**）は対象にしない。見出しは、その下の文を全部取り除いた時だけ消す。
    """
    rows = []   # (行, この関数で文を取り除いた行か)
    for line in (text or "").split("\n"):
        if re.match(r"^\s*\**\s*title\s*:", line, re.IGNORECASE):
            rows.append((line, False))
            continue
        parts = re.split(r"(?<=[.!?])\s+", line)
        kept = [p for p in parts if not _is_seller_term(p)]
        if len(kept) == len(parts):
            rows.append((line, False))
            continue
        new = " ".join(kept).strip()
        if new and re.sub(r"[-*•\s]", "", new):
            bullet = re.match(r"^\s*(?:[-*•]\s+)?", line).group(0)
            rows.append((new if new.startswith(bullet.strip() or "\0") else bullet + new.lstrip("-*• "), True))
        else:
            rows.append((None, True))
    out = []
    for i, (line, _) in enumerate(rows):
        if line is None:
            continue
        if _HEADING_RE.match(line):
            body = []
            for nxt, removed in rows[i + 1:]:
                if nxt is not None and (_HEADING_RE.match(nxt) or (not nxt.strip() and body)):
                    break   # 次の見出し・空行（段落の終わり）まで
                if nxt is None or nxt.strip():
                    body.append((nxt, removed))
            if body and all(n is None for n, _ in body):
                continue   # 見出しの下の文を全部取り除いた
        out.append(line)
    return re.sub(r"\n{3,}", "\n\n", "\n".join(out)).strip()


_IMPORT_NOTICE = (
    "<hr>\n"
    "<b>⚠️ International Buyers:</b><br>\n"
    "Please refer to the import fees information displayed by eBay at checkout.<br>\n"
    'If eBay shows "Includes import fees", no additional payment is normally required.<br>\n'
    "Import duties, taxes, and customs-related charges are determined by eBay, customs authorities, and/or shipping carriers, not by the seller."
)

def generate_ebay_description(
    title_en: str,
    description_jp: str,
    expected_brand_en: str | None = None,
    model_jp: str = "",
    model_us: str = "",
    category_group: str | None = None,
) -> str:
    """
    eBay用 英語説明文生成
    - ブランドは推定しない（expected_brand_en を使う）
    - expected_brand_en がある場合は、そのブランドとして説明するよう指示する
    """
    title_en = (title_en or "").strip()
    description_jp = (description_jp or "").strip()

    description_jp = strip_contact_info(description_jp)
    description_jp = strip_seller_terms_and_contact(description_jp)

    _regional_note = ""
    if model_jp and model_us and model_jp != model_us:
        _regional_note = (
            f"\n\nThis camera is sold in Japan as {model_jp}"
            f" and internationally as {model_us}."
        )

    if not description_jp:
        fb = (
            f"{title_en}\n\n"
            "Please contact us via eBay messages for details.\n"
            "Ships from Japan with tracking."
        )
        return (fb + "\n\n" + _IMPORT_NOTICE + _regional_note).replace("\n", "<br>")

    # 2026-12-04: 以前は「The brand is X. Do not describe it as any other brand.」でプリセットのブランドを
    # 強制していた（Tory Burch の財布の説明文が "Brand: Tory Burch" のまま、タイトルは別ブランド 等）。
    # タイトルと同じく、元の商品情報に書かれたブランドだけを書く。
    brand_rule = ""
    if expected_brand_en:
        brand_rule = f"""
Brand rule:
- Mention a brand ONLY if the Japanese title or description names it. Use its official English spelling.
- This item was found by searching for "{expected_brand_en}". If the Japanese text names this brand
  (in any spelling, e.g. katakana), write it as "{expected_brand_en}".
- If the Japanese text names a different brand, use that brand. NEVER replace it with "{expected_brand_en}".
- If the Japanese text names no brand, do not state any brand.
""".strip()

    system_prompt = f"""
You are a professional eBay listing writer.

Rewrite the Japanese product description into clear English.
- Use short sentences.
- Do not invent facts.
- If details are missing, say so briefly.
- Never include the seller's store name, address, phone number, email, URL, SNS/messaging account, business hours, or any other way to contact the seller outside of eBay. Only describe the product itself.
- Never include the original Japanese seller's own transaction terms or disclaimers: shipping fees, shipping methods or carriers,
  packaging, insurance, compensation, who is responsible for shipping loss or damage, returns, refunds, cancellations,
  "no claims", payment methods or deadlines, bidding or purchase procedures, ratings, price negotiation, or requests to
  buyers such as "please refrain from buying if you are sensitive". eBay's own policies apply to this listing.
- Keep every fact about the item: condition, scratches, defects, whether it works or was tested, accessories, size,
  material, and any authenticity facts or uncertainty.

{brand_rule}
{WATCH_PROMPT_RULE if category_group == WATCH_CATEGORY_GROUP else ""}
""".strip()

    user_content = f"""
Title:
{title_en}

Japanese description:
{description_jp}
""".strip()

    try:
        client = get_openai_client()
        response = client.responses.create(
            model="gpt-4o-mini",
            input=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_content},
            ],
            temperature=0.3,
        )

        desc = (response.output_text or "").replace("\r\n", "\n").strip()
        desc = re.sub(r"\n{3,}", "\n\n", desc).strip()
        desc = strip_contact_info(desc)
        desc = strip_seller_terms_en(desc)

        return (desc + "\n\n" + _IMPORT_NOTICE + _regional_note).replace("\n", "<br>")

    except Exception as e:
        print(f"[WARN] generate_ebay_description failed: {e}")

        fb = (
            f"{title_en}\n\n"
            "Please contact us via eBay messages for details.\n"
            "Ships from Japan with tracking."
        )

        return (fb + "\n\n" + _IMPORT_NOTICE + _regional_note).replace("\n", "<br>")


# =========================
# trx.listings 更新ログ（INSERT / 論理削除 / 復活を一元記録）
# =========================
_TRX_LISTINGS_LOG_PATH = Path(__file__).resolve().parents[2] / "logs" / "trx_listings_changes.log"
_trx_listings_change_logger = logging.getLogger("trx_listings_changes")
if not _trx_listings_change_logger.handlers:
    _trx_listings_change_logger.setLevel(logging.INFO)
    _trx_listings_change_handler = logging.FileHandler(_TRX_LISTINGS_LOG_PATH, encoding="utf-8")
    _trx_listings_change_handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
    _trx_listings_change_logger.addHandler(_trx_listings_change_handler)
    _trx_listings_change_logger.propagate = False


def log_listings_change(action: str, account, listing_id, vendor_item_id, delete_reason=None) -> None:
    """
    trx.listings への INSERT / 論理削除(is_deleted=1) / 復活(is_deleted=0) を
    logs/trx_listings_changes.log に一元記録する（プログラム別ではなく共通ログ）。

    action: "INSERT" | "DELETE" | "RESTORE"
    delete_reason は action="DELETE" のときのみ出力する。
    Program名は呼び出し元スクリプトを自動判定する（sys.argv[0]のファイル名）。
    """
    program_name = Path(sys.argv[0]).name if sys.argv and sys.argv[0] else "?"

    msg = (
        f"Program={program_name} Action={action} "
        f"Account={account} ListingID={listing_id} VendorItemID={vendor_item_id}"
    )
    if action == "DELETE":
        msg += f" DeleteReason={delete_reason}"

    _trx_listings_change_logger.info(msg)


# =========================
# DB接続（SQL Server）
# =========================
def get_sql_server_connection():
    conn_str = (
        f"DRIVER={os.getenv('DB_DRIVER')};"
        f"SERVER={os.getenv('DB_SERVER')};"
        f"DATABASE={os.getenv('DB_NAME')};"
        f"UID={os.getenv('DB_USER')};"
        f"PWD={os.getenv('DB_PASS')};"
        "Encrypt=no;"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(conn_str)


def active_execute_pcs(*, for_publish=False):
    """専用巡回の端末も出品できる。通常の在庫確認からは引き続き除外する。"""
    from apps.inventory import rakuma_lane as lane
    exclusion = "" if for_publish else f" AND NOT (execute_pc IN ({lane.HOST_SQL}) AND {lane.ENABLED})"
    conn = get_sql_server_connection()
    try:
        return conn.cursor().execute(
            "SELECT execute_pc, os_type, connect_host FROM mst.execute_pcs "
            f"WHERE is_active=1{exclusion} ORDER BY execute_pc"
        ).fetchall()
    finally:
        conn.close()


def request_windows_worker(pc, kind):
    """共有には固定の工程名と起動世代だけを渡す。"""
    from uuid import uuid4
    if kind not in ("remaining", "publish") or not re.fullmatch(r"[\w-]+", pc):
        raise ValueError(f"Invalid Windows worker: {pc!r}, {kind!r}")
    folder = Path(__file__).resolve().parents[2] / "logs" / "worker_requests" / pc.lower()
    folder.mkdir(parents=True, exist_ok=True)
    request_id = uuid4().hex
    # 旧版Windowsは32桁以外を受理しない。専用巡回中だけ、更新済みの端末に限定する。
    from apps.inventory import rakuma_lane as lane
    conn = get_sql_server_connection()
    try:
        if conn.cursor().execute(f"SELECT 1 WHERE {lane.ENABLED}").fetchone():
            request_id = "r1-" + request_id
    finally:
        conn.close()
    temporary = folder / f"{request_id}.tmp"
    temporary.write_text(request_id, encoding="ascii")
    temporary.replace(folder / f"{kind}.request")
    print(f"[WORKER REQUEST] pc={pc} kind={kind} id={request_id}", flush=True)


def run_requested_windows_worker(kind, shared_root):
    """依頼を受けたWindows端末で、登録状態を再確認して固定のworkerを起動する。"""
    import socket
    import subprocess
    from dotenv import dotenv_values

    modules = {"remaining": "apps.inventory.check_remaining_ebay", "publish": "apps.publish.publish_ebay"}
    module = modules[kind]
    name = socket.gethostname().casefold()
    root = Path(__file__).resolve().parents[2]
    request = Path(shared_root) / "logs" / "worker_requests" / name / f"{kind}.request"
    receipt = root / "logs" / f"worker_{kind}_last_request.txt"
    request_id = request.read_text(encoding="ascii").strip()
    if (not re.fullmatch("(?:r1-)?[0-9a-f]{32}", request_id) or time.time() - request.stat().st_mtime > 600
            or (receipt.exists() and receipt.read_text(encoding="ascii") == request_id)):
        return

    def enabled():
        return any(pc.casefold() == name and system == "windows"
                   for pc, system, _ in active_execute_pcs())

    if not enabled():
        return
    env = os.environ.copy()
    keys = ["EBAY_TAKAFUMI_CLIENT_ID", "EBAY_TAKAFUMI_CLIENT_SECRET"]
    if kind == "publish":
        keys += ["OPENAI_API_KEY", "DEEPL_API_KEY_JOOM", "R2_ENDPOINT", "R2_ACCESS_KEY_ID",
                 "R2_SECRET_ACCESS_KEY", "R2_BUCKET", "R2_PUBLIC_BASE"]
    if any(not env.get(k) for k in keys):
        shared = dotenv_values(Path(shared_root) / ".env")
        for key in keys:
            if not env.get(key):
                if not shared.get(key):
                    raise RuntimeError(f"Missing worker setting: {key}")
                env[key] = shared[key]
    env["PYTHONIOENCODING"] = "utf-8"
    if kind == "publish":
        env["PUBLISH_EBAY_LOG_PATH"] = str(root / "logs" / time.strftime("publish_ebay_local_%Y%m%d.log"))
    temporary = receipt.with_suffix(".tmp")
    temporary.write_text(request_id, encoding="ascii")
    temporary.replace(receipt)
    failures = 0
    while True:
        started = time.monotonic()
        code = subprocess.run([sys.executable, "-u", "-m", module], cwd=root, env=env).returncode
        if code == 0 or (kind == "publish" and code == 10):
            return
        # remainingは100件ごとのメモリ解放でも再起動する。起動直後の連続異常だけ打ち切る。
        failures = failures + 1 if time.monotonic() - started < 60 else 0
        if failures >= 3:
            raise RuntimeError(f"{module} exited repeatedly: {code}")
        time.sleep(15)
        if not enabled():
            return


def notify_windows_worker(shared_root, subject, body):
    """Windows workerの異常通知。端末側にメール設定が無ければ共有.envの値だけを補う。"""
    keys = ("GMAIL_SENDER_EMAIL", "GMAIL_APP_PASSWORD")
    if any(not os.getenv(k) for k in keys):
        try:
            from dotenv import dotenv_values
            shared = dotenv_values(Path(shared_root) / ".env")
            for key in keys:
                if not os.getenv(key) and shared.get(key):
                    os.environ[key] = shared[key]
        except OSError:
            pass
    if not send_mail(subject, body):
        raise SystemExit(1)


from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from webdriver_manager.chrome import ChromeDriverManager


def build_driver(
    *,
    headless: bool = True,
    page_load_strategy: str = "eager",
):
    import os
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from webdriver_manager.chrome import ChromeDriverManager

def build_driver(
    *,
    headless: bool = True,
    page_load_strategy: str = "eager",
):
    import os
    import time
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.chrome.service import Service
    from webdriver_manager.chrome import ChromeDriverManager

    last_error = None

    for attempt in range(2):  # 最大2回（= retry 1回）
        try:
            opts = Options()

            if headless:
                opts.add_argument("--headless=new")

            opts.add_argument("--no-sandbox")
            opts.add_argument("--disable-dev-shm-usage")
            opts.add_argument("--disable-notifications")
            opts.add_argument("--lang=ja-JP,ja")
            opts.add_argument("--blink-settings=imagesEnabled=false")
            opts.add_argument("--disable-gpu")
            opts.add_argument("--disable-software-rasterizer")
            opts.add_argument("--disable-blink-features=AutomationControlled")

            opts.add_argument(
                "--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/145.0.0.0 Safari/537.36"
            )

            opts.page_load_strategy = page_load_strategy

            if os.name == "posix":
                service = Service("/usr/bin/chromedriver")
            else:
                opts.binary_location = os.getenv(
                    "CHROME_BINARY",
                    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                )
                service = Service(ChromeDriverManager().install())

            driver = webdriver.Chrome(service=service, options=opts)

            driver.set_window_size(1400, 1000)
            driver.set_page_load_timeout(30)
            driver.set_script_timeout(30)

            return driver

        except Exception as e:
            last_error = e
            if attempt == 0:
                time.sleep(0.5)  # Windows初期化競合対策
            else:
                raise last_error



DEEPL_ENDPOINT = "https://api-free.deepl.com/v2/translate"

def translate_ja_to_en_deepl(
    text: str,
    *,
    api_key: Optional[str] = None,
) -> str:
    """
    DeepL API (Free) を使って 日本語 → 英語 に翻訳する
    - text は空でない str 前提
    - 失敗時は例外をそのまま投げる（握りつぶさない）
    """

    if not text or not text.strip():
        return ""

    key = api_key or os.getenv("DEEPL_API_KEY_JOOM")
    if not key:
        raise RuntimeError("DEEPL_API_KEY_JOOM is not set")

    resp = requests.post(
        DEEPL_ENDPOINT,
        data={
            "auth_key": key,
            "text": text,
            "source_lang": "JA",
            "target_lang": "EN-US",
        },
        timeout=20,
    )

    if resp.status_code != 200:
        raise RuntimeError(
            f"DeepL API error: {resp.status_code} {resp.text}"
        )

    data = resp.json()
    translations = data.get("translations")
    if not translations:
        raise RuntimeError(f"DeepL response invalid: {data}")

    return translations[0]["text"].strip()

# =========================
# メール送信（Gmail）
# =========================
def send_mail(
    subject: str,
    body: str,
    sender_email: str | None = None,
    receiver_email: str | None = None,
    password: str | None = None,
    attachments: list[str] | None = None,
    html: str | None = None,
) -> bool:
    """
    シンプルなテキストメール送信（添付対応）。
    - attachments: 添付したいファイルパスのリスト。未指定(None)なら本文のみ。
    - html: 指定するとHTML版の本文も付ける（表示できないメールソフトでは body のテキストを表示）。

    戻り値: 送信に成功したら True、失敗したら False。
    認証情報未設定・SMTP通信失敗など、どの理由であっても例外は投げず、
    呼び出し元を巻き込んでクラッシュさせないようにしている
    （タイムアウトも設定し、通信不調時に無期限にハングしないようにしている）。
    """

    sender_email = sender_email or os.getenv("GMAIL_SENDER_EMAIL")
    receiver_email = receiver_email or sender_email
    password = password or os.getenv("GMAIL_APP_PASSWORD")

    if not sender_email or not password:
        print("❌ メール送信失敗: GMAIL_SENDER_EMAIL / GMAIL_APP_PASSWORD が未設定です", flush=True)
        return False

    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = receiver_email
    msg["Subject"] = subject
    if html is None:
        msg.attach(MIMEText(body, "plain", "utf-8"))
    else:
        alternative = MIMEMultipart("alternative")
        alternative.attach(MIMEText(body, "plain", "utf-8"))
        alternative.attach(MIMEText(html, "html", "utf-8"))
        msg.attach(alternative)

    # 添付（あれば）
    if attachments:
        for path in attachments:
            if not path:
                continue
            if not os.path.isfile(path):
                print(f"[WARN] 添付ファイルが見つかりません: {path}", flush=True)
                continue

            filename = os.path.basename(path)

            with open(path, "rb") as f:
                part = MIMEBase("application", "octet-stream")
                part.set_payload(f.read())

            encoders.encode_base64(part)
            part.add_header(
                "Content-Disposition",
                f'attachment; filename="{filename}"'
            )
            msg.attach(part)

    try:
        # timeoutを指定し、通信不調時に無期限にハングしないようにする
        with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
            server.starttls()
            server.login(sender_email, password)
            server.send_message(msg)
        print("📧 完了通知メールを送信しました", flush=True)
        return True
    except Exception as e:
        print(f"❌ メール送信失敗: {e}", flush=True)
        return False




# =========================
# SKU → 元サイト在庫判定（ラクマ/ヤフオク）
# =========================
def check_status_from_sku(sku: str) -> Tuple[str, Optional[str]]:
    """
    戻り値: (status, category_path or None)
      status: "販売中" / "売り切れ" / "削除" / "未処理"
    """
    if sku.startswith("rkm_"):
        url = "https://item.fril.jp/" + sku[4:]
    elif sku.startswith("yha_"):
        url = "https://auctions.yahoo.co.jp/jp/auction/" + sku[4:]
    else:
        print(f"❓ 未対応のSKU形式: {sku}")
        return "未処理", None

    try:
        headers = {"User-Agent": "Mozilla/5.0"}
        res = requests.get(url, headers=headers, timeout=10)
        if res.status_code == 404:
            print(f"📄 {url} → 削除（HTTP 404）")
            return "削除", None

        soup = BeautifulSoup(res.text, "html.parser")

        if "fril.jp" in url:
            if soup.find(string="SOLD OUT") or soup.find("div", class_="item-sold-out-label"):
                status = "売り切れ"
            elif soup.select_one("div.item_detail"):
                status = "販売中"
            else:
                return "未処理", None

            category_path = None
            for th in soup.find_all("th"):
                if "カテゴリ" in th.get_text(strip=True):
                    td = th.find_next_sibling("td")
                    if td:
                        category_list = [a.text.strip() for a in td.find_all("a")]
                        if category_list:
                            category_path = " > ".join(category_list)
                    break
            return status, category_path

        elif "auctions.yahoo.co.jp" in url:
            text_all = soup.get_text()
            if "このオークションは終了しています" in text_all or "開催終了" in text_all:
                status = "売り切れ"
            elif "ページが見つかりません" in text_all:
                return "削除", None
            else:
                status = "販売中"

            category_path = None
            category_dt = soup.find("dt", string="カテゴリ")
            category_dd = category_dt.find_next_sibling("dd") if category_dt else None
            if category_dd:
                category_links = category_dd.select('a[href*="category"]')
                category_list = [a.text.strip() for a in category_links if a.text.strip()]
                if category_list:
                    category_path = " > ".join(category_list)
            return status, category_path

        else:
            return "未処理", None

    except Exception as e:
        print(f"❌ URLチェックエラー: {url} → {e}")
        return "未処理", None
