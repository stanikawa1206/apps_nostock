# -*- coding: utf-8 -*-
"""
偽物ポリシー（eBay Counterfeit items policy）対策（2026-11-08）。

背景: 2026-10-30〜11-05 に「Fake Pearl」（シャネル）・「FAKE NOT」（グッチ）の出品3件が
eBay に偽物ポリシー違反として削除された。英語タイトル・説明文の "Fake" は素材を表していても
偽ブランド品の表記と区別されない。

1) fix_faux_material_en: 素材を表す Fake 表現を正確な英語にする（Fake Pearl → Faux Pearl など）。
   フェイクパール・フェイクレザー等は「模造の素材」で、商品自体の真贋とは関係がない。
2) counterfeit_reason: 偽ブランド品の疑いがある商品を出品しない。
   - 日本語タイトル・説明文に、出品者自身が真贋を保証しない・本物ではないと書いている
     （「万一偽物の場合は返金」などの定型文は対象外）
   - 商品名に FAKE/NOT（グッチのコレクション名。eBay が同型番を2件偽物として削除した）
   - 素材の言い換え後も英語タイトルに fake / replica / counterfeit / knockoff が残る
   単語を消して出品することはしない（規制の回避になるため）。

2026-12-02 追加（policy_event の Counterfeit items 31件の調査。素材・書類の表現と、商品が偽物という表現を分ける）:
   - 素材: Imitation Pearl → Faux Pearl、Pearl Imitation → Faux Pearl、Imitation Stone → Simulated Stone、
           Diamond Style / Emerald Style → Simulated Diamond / Emerald、Pearl-like / Pearl Style → Faux Pearl、
           Fake Mabe Pearl → Faux Mabe Pearl（"Like New" は対象外）
   - 書類: Invoice Copy / Receipt Copy / Copy of the warranty card → Photocopied Invoice 等（コピーが付く事実は残す）
   - 素材の言い換え後も英語タイトルに Imitation が残れば偽物の疑い。日本語の「シャネル風」「ロレックスタイプ」も偽物の疑い。
   - 腕時計の他社モデル名・ブランド不一致は apps/publish/brand_check.py。
"""

from __future__ import annotations

import re
from typing import Optional

# 素材を表す Fake（Fake の直後が素材名のものだけ。区切りの空白・ハイフン・スラッシュは許す）
_FAUX_MATERIALS = (
    r"(?:mabe|baroque|cotton|freshwater)[\s\-]+pearls?|pearls?|leather|fur|suede|feathers?|shearling|mouton|"
    r"crocodile|croc|alligator|python|snake(?:skin)?|ostrich|lizard|"
    r"wood|tortoise(?:shell)?"
)
# 2026-12-02: Imitation（イミテーションパール等）も素材の言い換えにする（BUZZ のシャネル Imitation Pearl が 11/29 に削除された）
_FAUX_RE = re.compile(r"\b(?:fake|imitation)[\s\-]*(" + _FAUX_MATERIALS + r")\b", re.IGNORECASE)
# 素材名の後ろに付いた Imitation（"Faux Pearl Imitation"・"Pearl Imitation"）
_FAUX_AFTER_RE = re.compile(r"\b(" + _FAUX_MATERIALS + r")[\s\-]+imitation\b", re.IGNORECASE)
# 宝石・貴石の Fake / Imitation は Simulated（FTC の宝飾品ガイドの表記）
_GEMS = r"diamonds?|gems?|gemstones?|stones?|rub(?:y|ies)|emeralds?|sapphires?|crystals?|jewels?"
_SIMULATED_RE = re.compile(r"\b(?:fake|imitation)[\s\-]*(" + _GEMS + r")\b", re.IGNORECASE)
# 「ダイヤモンド風」「パール調」の英訳（Diamond Style・Pearl Style・Pearl-like）。
# 宝石の "-like" は使い方が広い（diamond-like carbon = DLC コーティング等）ので Style だけ。"Like New" は対象外。
_GEM_STYLE_RE = re.compile(
    r"\b(?:(diamonds?|rub(?:y|ies)|emeralds?|sapphires?|crystals?|pearls?)[\s\-]*style"
    r"|(pearls?)[\s\-]*like(?![\s\-]*new\b))\b",
    re.IGNORECASE,
)
_FAUX_DUP_RE = re.compile(r"\b(faux|simulated)(?:\s+\1)+\b", re.IGNORECASE)
# 「インボイスコピー可」等: 書類のコピーが付くという事実は残し、Copy の語を使わない表現にする（Photocopied Invoice）
_DOC = r"invoices?|receipts?|warranty(?:\s+cards?)?|guarantee(?:\s+cards?)?|certificates?"
_DOC_COPY_RE = re.compile(r"\b(" + _DOC + r")[\s\-]+cop(?:y|ies)\b", re.IGNORECASE)
_COPY_OF_DOC_RE = re.compile(r"\bcop(?:y|ies)\s+of\s+(?:the\s+|a\s+)?(" + _DOC + r")\b", re.IGNORECASE)
# 言い換え後に残っていれば偽物の疑いとする語（英語タイトル）。素材・宝石の Imitation は上で Faux / Simulated にしてある。
# Copy は書類以外（製図用品の「コピーダウン」等）にも使うので対象にしない（日本語の「コピー品」は _JP_TITLE_RE で判定）。
_EN_COUNTERFEIT_RE = re.compile(
    r"\b(?:fake|replica|counterfeit|knock[\s\-]?offs?|bootleg|imitation)\b", re.IGNORECASE)


# ポケモンカード「にせオーキドはかせ」（英語名 Imposter Professor Oak）・「にせオーキドの逆襲」（Imposter Oak's Revenge）。
# 翻訳が "Fake Professor Oak"・"Fake Oakido's Counterattack" にし、偽物の疑いとして出品不可になっていた（2026-12-02）。
# 日本語の商品名にカード名がある時だけ、英語の正式名にする。
_JP_IMPOSTER_OAK_RE = re.compile(r"にせ\s*オーキド")
_EN_FAKE_OAK_RE = re.compile(
    r"\b(?:fake|false|imitation|phony|bogus)[\s\-]+((?:professor|prof\.?|dr\.?|doctor)[\s\-]+)?(?:oak|okido|oakido)\b",
    re.IGNORECASE,
)
_EN_OAK_REVENGE_RE = re.compile(r"\bImposter Oak's (?:Counterattack|Counter[\s\-]Attack|Revenge)\b", re.IGNORECASE)


def _imposter_oak_en(s: str) -> str:
    s = _EN_FAKE_OAK_RE.sub(lambda m: "Imposter " + ("Professor " if m.group(1) else "") + "Oak", s)
    return _EN_OAK_REVENGE_RE.sub("Imposter Oak's Revenge", s)


def _keep_case(word: str, src: str) -> str:
    if src.isupper():
        return word.upper()
    if src.islower():
        return word.lower()
    return word


# 80文字で切られて末尾が "Fake" だけになった保存済みタイトル用（日本語の素材名から補う）
_JP_FAUX = [
    (re.compile(r"フェイク\s*パール|フェイクパール"), "Pearl"),
    (re.compile(r"フェイク\s*レザー"), "Leather"),
    (re.compile(r"フェイク\s*ファー"), "Fur"),
    (re.compile(r"フェイク\s*スエード|フェイク\s*スウェード"), "Suede"),
]
_TRAILING_FAKE_RE = re.compile(r"\bfake\s*$", re.IGNORECASE)


def fix_faux_material_en(text: str, title_jp: str = "") -> str:
    """
    素材を表す Fake を Faux / Simulated にする（Fake Pearl → Faux Pearl、Fake Diamond → Simulated Diamond）。
    title_jp を渡すと、末尾で切れた "... Metal Fake" も日本語の素材名（フェイクパール等）から Faux Pearl にする。
    """
    if not text:
        return text or ""
    s = _FAUX_RE.sub(lambda m: _keep_case("Faux", m.group(0)[:4]) + " " + m.group(1), text)
    s = _FAUX_AFTER_RE.sub(lambda m: _keep_case("Faux", m.group(1)) + " " + m.group(1), s)
    s = _SIMULATED_RE.sub(lambda m: _keep_case("Simulated", m.group(0)[:4]) + " " + m.group(1), s)
    s = _GEM_STYLE_RE.sub(
        lambda m: _keep_case("Faux" if (m.group(1) or m.group(2)).lower().startswith("pearl") else "Simulated",
                             m.group(1) or m.group(2))
        + " " + (m.group(1) or m.group(2)), s)
    s = _FAUX_DUP_RE.sub(lambda m: m.group(1), s)
    if title_jp and _JP_IMPOSTER_OAK_RE.search(title_jp):
        s = _imposter_oak_en(s)
    s = _DOC_COPY_RE.sub(lambda m: _keep_case("Photocopied", m.group(1)) + " " + m.group(1), s)
    s = _COPY_OF_DOC_RE.sub(lambda m: _keep_case("Photocopied", m.group(1)) + " " + m.group(1), s)
    if title_jp and _TRAILING_FAKE_RE.search(s):
        for rx, mat in _JP_FAUX:
            if rx.search(title_jp):
                s = _TRAILING_FAKE_RE.sub(lambda m: _keep_case("Faux", m.group(0)[:4]) + " " + mat, s)
                break
    return s


# 日本語: 出品者自身が真贋を保証しない・本物ではないと書いている表現
_JP_ADMISSION_RE = re.compile(
    r"(?:本物|正規品|真贋|真偽)(?:か|かどうか)?(?:は|も)?"
    r"(?:わかりません|分かりません|わからない|分からない|不明です|不明の|不明な|"
    r"保証(?:は)?(?:できません|致しかねます|いたしかねます|しかねます|出来ません)|"
    r"確認(?:できて|出来て|して)(?:い|お)?(?:ません|りません))"
    r"|(?:偽物|コピー品|スーパーコピー|レプリカ)(?:の可能性|かもしれ|かも知れ|です|となります|になります)"
    r"|(?:本物|正規品)では(?:ありません|ない|御座いません|ございません)"
    r"|スーパーコピー|N級品"
)
# 「鑑定はしておりません」は鑑定に出していないという断り書きで、真贋不明の表明ではない
# （2026-11-08 miumiu カードケース: 直営アウトレット購入・正規品の特徴と矛盾なし）。それだけでは NG にしない。
# 「鑑定していないので真贋不明」「本物か分かりません」のように真贋そのものを否定・不明とする記載は上の表現で NG のまま。
# 直前にあれば仮定の話（「万一偽物の場合は返金」等）として対象外にする語
_JP_CONDITIONAL_BEFORE = re.compile(r"(?:万が一|万一|もし|仮に)[、,\s　]*[^。！]{0,12}$")
# 直後が仮定・否定の続きなら対象外（「本物ではない場合」「正規品ではないと判断された場合」）
_JP_CONDITIONAL_AFTER = re.compile(r"^[^。！]{0,20}?(?:場合|際|とき|時|なら|であれば|と判断|と判明|と鑑定)")
# 2026-12-02: 主要ブランド名＋風・タイプ・調（「シャネル風」等。他社ブランドに似せた商品）も追加
_JP_TITLE_RE = re.compile(
    r"偽物|コピー品|スーパーコピー|レプリカ品|N級|ブランド風"
    r"|(?:シャネル|エルメス|ヴィトン|グッチ|ディオール|プラダ|セリーヌ|カルティエ|ティファニー|ロレックス|オメガ|ブルガリ)"
    r"\s*(?:風|タイプ|調|ライク)(?!ー|ラ|ン)")
_FAKE_NOT_RE = re.compile(r"FAKE\s*[/／]?\s*NOT", re.IGNORECASE)


def _jp_admission(text: str) -> Optional[str]:
    for m in _JP_ADMISSION_RE.finditer(text or ""):
        before = text[max(0, m.start() - 20):m.start()]
        after = text[m.end():m.end() + 30]
        if _JP_CONDITIONAL_BEFORE.search(before) or _JP_CONDITIONAL_AFTER.search(after):
            continue
        return text[max(0, m.start() - 15):m.end() + 10].replace("\n", " ").strip()
    return None


def counterfeit_reason(title_jp: str, description: str, title_en: str = "") -> Optional[str]:
    """偽ブランド品の疑いがあれば理由（出品状況詳細に残す文字列）、無ければ None。"""
    title_jp = title_jp or ""
    description = description or ""
    if _FAKE_NOT_RE.search(title_jp) or _FAKE_NOT_RE.search(title_en or ""):
        return "商品名に FAKE/NOT（eBay が同型番を偽物ポリシー違反として削除済み）"
    m = _JP_TITLE_RE.search(title_jp)
    if m:
        return f"日本語タイトルに「{m.group(0)}」"
    hit = _jp_admission(title_jp + "\n" + description)
    if hit:
        return f"説明文に真贋を保証しない記載「{hit}」"
    m = _EN_COUNTERFEIT_RE.search(fix_faux_material_en(title_en or "", title_jp))
    if m:
        return f"英語タイトルに「{m.group(0)}」"
    return None

# 真贋を自動判定しない。仕入れ証明等を人が確認するまで新規出品を保留する。
AUTH_HOLD = "保留(真贋確認)"
_ACCESSORY = {"アクセサリー", "アクセサリーメンズ"}
_PART_TITLE = re.compile(
    r"チャーム|ペンダント(?:の)?トップ|ネックレス(?:の)?トップ|トップ(?:のみ|単体)|"
    r"ヘッドのみ|部品|パーツ|キャッチのみ|チェーンのみ|片耳|片方のみ|"
    r"\b(?:charms?|pendant top|pendant only|parts? only|chain only|single earring)\b", re.I)
_NON_ORIGINAL = re.compile(
    r"社外(?:品|製|の|キャッチ|チェーン|パーツ)|非純正|純正(?:品)?(?:では|じゃ)(?:ない|ありません)|"
    r"純正以外|他社製|ノーブランド(?:製)?の?(?:チェーン|キャッチ)|"
    r"\b(?:aftermarket|non[ -]?original|not (?:the )?original|third[ -]party)\b", re.I)


def authenticity_hold(account, category, brand, title, description="", title_en=""):
    import unicodedata
    if account not in ("BUZZ", "川島"):
        return None
    def norm(value):
        return unicodedata.normalize("NFKC", str(value or ""))
    name = norm(title) + " " + norm(title_en)
    if account == "BUZZ" and re.search(r"シャネル|CHANEL", norm(brand) + " " + name, re.I):
        return "BUZZ CHANEL 新規停止"
    if _NON_ORIGINAL.search(name + " " + norm(description)):
        return "社外品・非純正の記載を確認"
    if category in _ACCESSORY and _PART_TITLE.search(name):
        return "チャーム・部品・片耳の真贋確認"
    if account == "川島" and category == "アクセサリーメンズ":
        return "川島 メンズアクセサリーの真贋確認"
    return None
