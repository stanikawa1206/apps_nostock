"""
説明文の eBay 外への誘導の文を取り除く（2026-12-17。eBay の Offering to buy or sell outside of eBay 対策）。

対象（文ごと消す）:
  - SNS・メッセージアプリのアカウント・URL（instagram.com/…・@アカウント名・LINE ID 等）
  - SNS でのフォロー・DM・投稿・掲載・紹介などの案内（「インスタもやってます」「Instagram でも紹介中」）
  - インスタライブ・ライブ配信での紹介（「インスタライブでご紹介した商品です」）
  - 電話・メール・LINE・自社サイト・店頭など eBay の外での連絡・購入の案内（「お電話でお問い合わせください」）
対象にしない（誤検出の防止）:
  - Instagram 等の通知の転送・連携などの機能の説明（スマートウォッチ等）
  - インスタ映え・SNS映え・instax（チェキ）・@cosme（アットコスメ）
  - カナの「ライン」は SNS とみなさない（ネックライン・ラインストーン・ボディライン 等）。英字の LINE は案内の語と一緒の時だけ
  - eBay のメッセージでの連絡（"Please contact us via eBay messages"）

商品の状態・欠陥・サイズ・付属品などの記載を含む文を消すことになる場合と、消すと説明文が空になる場合は、
自動では消さずに保留（hold_reason）を返す。呼び出し側は 出品状況=HOLD_HEAD にして出品しない。

改行（\n・<br>）と HTML のタグはそのまま残し、消した文の行だけを詰める。外部に通信しない（ルールのみ）。
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import List

HOLD_HEAD = "保留(外部誘導確認)"

# --- 誤検出を防ぐため、判定の前に消しておく表現 ---
_MASK_RE = re.compile(
    r"[@＠]\s?cosme|アットコスメ"
    r"|(?:インスタグラム|インスタ|ＳＮＳ|SNS)映え"
    r"|(?i:instagrammable|insta(?:gram)?[- ]?worthy|instax)"
)

# SNS・メッセージアプリ（英字の LINE は大文字だけ。カナのライン単独は対象にしない）
_PLATFORM_RE = re.compile(
    r"(?i:instagram|insta(?![a-z])|twitter|tiktok|facebook|youtube|threads|whatsapp|wechat|kakaotalk|telegram"
    r"|pinterest|social media)"
    r"|インスタグラム|インスタ|ツイッター|ティックトック|フェイスブック|ユーチューブ|スレッズ|ピンタレスト"
    r"|ＳＮＳ|SNS|(?<![A-Za-z])LINE(?![A-Za-z])|公式ライン|ライン公式|ライン@|ラインＩＤ|ラインID|(?<![A-Za-z])IG(?![A-Za-z])"
)

# SNS の名前と一緒に出たら案内とみなす語
_PLATFORM_CONTEXT_JP = re.compile(
    r"フォロー|ＤＭ|DM|ダイレクトメッセージ|メッセージ|アカウント|ＩＤ|ID|プロフィール|ライブ|ＬＩＶＥ|LIVE|配信"
    r"|紹介|掲載|投稿|更新|公開|発信|検索|チェック|ご覧|見て|ストーリー|リール|友だち|友達|追加|登録"
    r"|問い?合わ?せ|連絡|相談|やっています|やってます|運営|開設|載せ|アップ|お待ち|こちら|注文|承り|承ります|受付"
)
_PLATFORM_CONTEXT_EN = re.compile(
    r"\b(?:follow|dm|direct message|message|account|profile|live|stream\w*|featured|post(?:ed|s)?|check(?:ing)? out"
    r"|visit|find us|search|handle|page|channel|subscribe|contact|reach|update[sd]?|introduced|showcased|shared)\b",
    re.IGNORECASE,
)
# 機能の説明（通知の転送・連携など）。アカウント名・URL が無ければ案内ではない
_FEATURE_RE = re.compile(
    r"通知|転送|着信|連携|対応アプリ|アプリ対応|機能"
    r"|(?i:\bnotifications?\b|\bforward\w*|\balerts?\b|\bcompatib\w+|\bsync\w*|\bfunctions?\b|\bfeatures?\b)"
)

# アカウント名・URL・メール（これがあれば文ごと消す）
_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9._%+\-])[@＠][A-Za-z0-9_](?:[A-Za-z0-9_.]{1,29})")
_HANDLE_CONTEXT = re.compile(r"アカウント|ＩＤ|ID|フォロー|(?i:\baccount\b|\bfollow\b|\bhandle\b)")
_LINK_RE = re.compile(
    r"https?://|\bwww\.|[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}"
    r"|(?i:\b(?:instagram|twitter|x|tiktok|facebook|fb|youtube|line|threads)\.(?:com|me|net)\b|\byoutu\.be\b|\blin\.ee\b|\blinktr\.ee\b)"
)

# ライブ配信での紹介
_LIVE_RE = re.compile(
    r"(?:インスタグラム|インスタ|(?i:instagram|insta(?![a-z])|tiktok|youtube|facebook)|(?<![A-Za-z])IG(?![A-Za-z]))\s*(?:の)?\s*(?:ライブ|ＬＩＶＥ|(?i:live))"
    r"|ライブ配信|生配信|ライブ(?:で|にて)(?:ご)?紹介"
    r"|(?i:\blive[- ]?stream(?:s|ed|ing)?\b|\blive (?:broadcast|sale|show|session)\b)"
)

# eBay の外での連絡・購入の案内（SNS の名前が無くても消す）
_CONTACT_JP = re.compile(
    r"(?:お電話|電話|メール|Ｅメール|Eメール|ＤＭ|DM|ダイレクトメッセージ|LINE|公式ライン)\s*(?:で|にて|から|より|へ|まで)?(?:も)?\s*(?:の)?\s*(?:お気軽に)?\s*"
    r"(?:お問い?合わ?せ|問い?合わ?せ|ご?連絡|ご?相談|ご?注文|ご?予約)"
    r"|ライン\s*(?:で|にて|から|より)\s*(?:の)?\s*(?:お問い?合わ?せ|ご?連絡|ご?相談|ご?注文)"
    r"|(?:ホームページ|ＨＰ|HP|公式サイト|自社サイト|ウェブサイト|(?i:web)サイト|オンラインストア|オンラインショップ|ネットショップ|公式ショップ|当店サイト)"
    r"\s*(?:で|にて|に|も|から|より|を|へ)[^。！？!?\n]{0,15}?(?:販売|掲載|公開|ご覧|チェック|ご確認|問い?合わ?せ|ご?注文|検索|お越し)"
    r"|(?:店頭|実店舗|店舗|ショールーム)\s*(?:で|にて|へ|に)[^。！？!?\n]{0,12}?(?:販売|お越し|来店|ご覧|問い?合わ?せ|お待ち|お試し)"
    r"|ご来店|直接(?:お)?(?:取引|取り引き|購入|ご購入|ご連絡|連絡|やり取り|お問い?合わ?せ)"
)
_CONTACT_EN = re.compile(
    r"\b(?:contact|message|reach|text) (?:us|me)\b[^.!?]{0,25}\b(?:by|via|through|on|at) (?:phone|telephone|e-?mail|line|our (?:website|store|shop))\b"
    r"|\b(?:call|e-?mail|dm|follow) us\b|\bvisit (?:us|our (?:physical |retail )?(?:store|shop|website|showroom|boutique))\b"
    r"|\bour (?:website|homepage|online (?:store|shop)|official (?:site|website|store|shop)|physical store|retail store)\b"
    r"|\boutside (?:of )?ebay\b|\b(?:in|at) our (?:physical |retail )?(?:store|shop)\b",
    re.IGNORECASE,
)
_EBAY_RE = re.compile(r"(?i)\bebay\b")
# 誘導の文の直後の呼びかけ（それだけでは誘導と言えないので、直前の文を消した時だけ）
_FOLLOWUP_RE = re.compile(
    r"^[\s　]*(?:ぜひ|是非)?[\s　]*(?:フォロー|ＤＭ|DM|ダイレクトメッセージ|友だち追加|友達追加|チェック|ご覧|お気軽に|よろしく)"
    r"|^\s*(?:please\s+)?(?:follow|dm|check (?:it|us) out|subscribe|feel free)\b",
    re.IGNORECASE,
)

# 消す文にこれがあれば保留（商品の状態・欠陥・サイズ・付属品の記載を消す恐れ）
_FACT_JP = re.compile(
    r"傷|キズ|きず|汚れ|ヨゴレ|シミ|しみ|ほつれ|破れ|やぶれ|欠け|割れ|ひび|ヒビ|へこみ|凹み|剥がれ|はがれ|使用感|劣化|変色"
    r"|色褪せ|色あせ|退色|動作|不具合|故障|ジャンク|難あり|訳あり|欠品|欠損|破損|補修|修理|臭い|におい|ニオイ|状態"
    r"|サイズ|寸法|付属"
)
_FACT_EN = re.compile(
    r"\b(?:scratch\w*|scuff\w*|stain\w*|defect\w*|damage\w*|wear|worn|crack\w*|chip(?:s|ped)?|tear|torn|fad\w+"
    r"|discolo\w+|malfunction\w*|junk|missing|flaw\w*|condition|repair\w*|odou?r|smell\w*|size|measure\w*"
    r"|not work\w*|accessor\w+)\b",
    re.IGNORECASE,
)

_LINE_SPLIT_RE = re.compile(r"(<br\s*/?>|\r?\n)", re.IGNORECASE)
# 文の区切り: 。！？!? の後・全角空白・英文の ". " の後（次が大文字・数字・記号）
_SENT_SPLIT_RE = re.compile(r"((?<=[。！？!?])[ \t　]*|[ \t]*　[ \t　]*|(?<=[.])[ \t]+(?=[A-Z0-9\"'(*\-]))")
_TAG_RE = re.compile(r"<[^>]+>")


@dataclass
class Result:
    text: str                                   # 誘導の文を除いた文（保留の時は元の文）
    removed: List[str] = field(default_factory=list)   # 除いた文
    hold_reason: str = ""                      # 空でなければ保留（自動では消さない）


def is_external_sentence(sentence: str, english: bool = False) -> bool:
    """1文が eBay 外への誘導か。"""
    t = _MASK_RE.sub(" ", sentence or "")
    if not t.strip():
        return False
    if _LINK_RE.search(t) or _LIVE_RE.search(t):
        return True
    if (_CONTACT_EN if english else _CONTACT_JP).search(t):
        return True
    if english and _CONTACT_JP.search(t):
        return True
    handle = _HANDLE_RE.search(t)
    plat = _PLATFORM_RE.search(t)
    if handle:
        rest = _HANDLE_RE.sub("", t)
        if plat or _HANDLE_CONTEXT.search(t) or not re.sub(r"[\s:：・/|()（）\-\[\]【】]", "", rest):
            return True
    if plat:
        if _FEATURE_RE.search(t):
            return False   # Instagram 等の通知の転送などの機能
        if english and _EBAY_RE.search(t):
            return False
        ctx = _PLATFORM_CONTEXT_EN if english else _PLATFORM_CONTEXT_JP
        if ctx.search(t) or (not english and _PLATFORM_CONTEXT_EN.search(t)):
            return True
    return False


def _clean(text: str, english: bool):
    parts = _LINE_SPLIT_RE.split(text)
    lines, seps = parts[0::2], parts[1::2]
    removed: List[str] = []
    new_lines = []
    for line in lines:
        segs = _SENT_SPLIT_RE.split(line)
        sents, ssep = segs[0::2], segs[1::2]
        keep, changed, prev_removed = [], False, False
        for j, s in enumerate(sents):
            plain = _TAG_RE.sub(" ", s)
            # 誘導の文の直後に同じ行で続く「フォローしてね」等の呼びかけも一緒に除く
            if s.strip() and (is_external_sentence(plain, english) or (prev_removed and _FOLLOWUP_RE.search(plain))):
                removed.append(s.strip())
                changed = prev_removed = True
                continue
            if s.strip():
                prev_removed = False
            keep.append(s + (ssep[j] if j < len(ssep) else ""))
        if not changed:
            new_lines.append(line)
        else:
            nl = "".join(keep).rstrip(" \t　")
            # 文を消して空になった行（タグだけ残った行を含む）は行ごと詰める
            new_lines.append(nl if _TAG_RE.sub("", nl).strip(" \t　") else None)
    if not removed:
        return text, removed
    out = []   # (行, 後ろの区切り)
    i, n = 0, len(new_lines)
    while i < n:
        line = new_lines[i]
        sep = seps[i] if i < len(seps) else ""
        if line is None:
            # 前後が空行なら、空行が続かないように後ろの空行も詰める
            if out and not out[-1][0].strip() and i + 1 < n and new_lines[i + 1] is not None and not new_lines[i + 1].strip():
                i += 1
            i += 1
            continue
        out.append((line, sep))
        i += 1
    if out and out[-1][1] and (len(out) < n):
        # 最後の行を消した時は、残った最後の行の後ろの区切りを元の末尾に合わせる
        last_sep = seps[n - 1] if n - 1 < len(seps) else ""
        out[-1] = (out[-1][0], last_sep)
    return "".join(line + sep for line, sep in out), removed


def _body(text: str) -> str:
    """HTML の <hr> より前（説明文の本文）からタグを除いた文字。"""
    body = re.split(r"(?i)<hr\s*/?>", text or "", maxsplit=1)[0]
    return _TAG_RE.sub("", body)


def review_text(text: str, english: bool = False) -> Result:
    """
    説明文（日本語 or 英語。改行は \\n または <br>）から eBay 外への誘導の文を除く。
    消す文に状態・欠陥等の記載がある時・消すと本文が空になる時は hold_reason を返し、text は元のまま。
    """
    src = text or ""
    if not src.strip():
        return Result(src)
    cleaned, removed = _clean(src, english)
    if not removed:
        return Result(src)
    fact = _FACT_EN if english else _FACT_JP
    facts = [s for s in removed if fact.search(_MASK_RE.sub(" ", s)) or (not english and _FACT_EN.search(s))]
    if facts:
        return Result(src, removed, ("外部誘導の文に商品の状態等の記載: " + " / ".join(f[:80] for f in facts))[:200])
    if _body(src).strip() and not re.sub(r"[\s　・\-*•:：]", "", _body(cleaned)):
        return Result(src, removed, ("外部誘導の文を除くと説明文が空: " + " / ".join(r[:80] for r in removed))[:200])
    return Result(cleaned, removed)
