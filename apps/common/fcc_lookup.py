# -*- coding: utf-8 -*-
"""
マスター（mst.fcc_id）に無い型番の FCC ID の自動確認（2026-12-17 → 2026-12-18 実用化。fcc_id.resolve から呼ぶ）。

マスターの完全一致は従来どおり即出品（このモジュールは呼ばれない）。マスターに無い時だけ、次の「現物表示の経路」で決める:
  1) 候補: 説明文に明記された「FCC ID: …」と、商品画像の現物の FCC 表示（OpenAI vision。既存モデル VISION_MODEL）。
  2) 使う条件（すべて満たす時だけ）:
     - 画像の同じ表示（裏蓋の刻印・本体のラベル・本体の規制情報の画面）に、型番と FCC ID が両方とも明瞭に読める
       （箱・説明書・充電器・バンド・スマホ・カタログ画像・読み切れない文字は使わない）
     - その型番が、この商品の商品名・説明文の型番（商品が1つに決まること）と完全一致する
     - FCC ID の申請者コードがブランドのもの（GRANTEE_CODES。Apple BCG・Garmin IPH・CASIO BBQ）
     - 現物表示の FCC ID が1つだけ。説明文に FCC ID があれば1つだけで、現物表示と同じ
     - 公開の認証記録（fccid.io）で矛盾しない: 記録が無い（404/410）・申請者が違う時は使わない。
       403/429・タイムアウト等で確認できないだけの時は、現物表示を根拠に使う（取得できないことだけで落とさない）
  3) 使い方:
     - 認証型番が FCC ID を1つに決めるブランド（MASTER_BRANDS: Apple A番号・Garmin A0番号）は、型番単位でマスターに
       登録して使う。根拠URL（source_url）は表示が写っている商品画像の URL（https のものだけ。それ以外はこの商品だけ）。
     - それ以外（CASIO のベース型番等。地域・モジュールで変わりうる）は、この商品だけに使い、マスターには入れない。
  説明文の FCC ID だけ・AI の推測・外部サイトの Model 欄（FCC ID の末尾の転記の場合があり独立した根拠でない）
  だけでは決めない。メーカー公式資料の自動探索は未実装（MAKER_DOC_ROUTE_ENABLED=False）なので、現物表示が無ければ保留。

無効にした経路（2026-12-18。実際の証拠で成立を確かめられないため）:
  - A番号 → BCG-A番号 → fccid.io の Model 欄（循環した確認。model_is_fcc_suffix）
  - 説明文の FCC ID → fccid.io の Model 欄に商品名の型番（実例 BBQGB6900 で成立せず）

認証記録の取得: FCC_RECORD_URL（https://fccid.io/<FCC ID>）を普通の HTTPS で1商品1回だけ（矛盾の確認だけに使う）。
  - タイムアウト FETCH_TIMEOUT 秒。同じ FCC ID はプロセス内で1回だけ（結果を覚える）。
  - 403・429 は尊重し、COOLDOWN_SEC の間は取得しない（回避しない）。連続 MAX_CONSECUTIVE_ERRORS 回の失敗でも同じ。
登録: パラメータ化した INSERT … WHERE NOT EXISTS（UPDLOCK, HOLDLOCK）。同じ brand + model に別の FCC ID が
  既にあれば上書きせず保留（並列の出品処理が同時に登録しても主キーで1行だけ）。
機能フラグ（既定はどちらも OFF）:
  - FCC_AUTO_LOOKUP=1: この経路を使う。FCC_AUTO_LOOKUP=dryrun: 判定だけして、使える場合も保留にして理由
    （「試行:使用可 …」）を出品状況詳細に残す（登録しない。本番投入前の確認用）。
  - FCC_VISION=1: 画像の読み取り（1商品1回・最大 VISION_MAX_IMAGES 枚）。OFF なら現物表示が無いので全て保留。
"""
from __future__ import annotations

import json
import os
import re
import time
import unicodedata
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from apps.common import fcc_id as fcc

def enabled() -> bool:
    """
    自動確認の機能フラグ（FCC_AUTO_LOOKUP=1 または dryrun の時だけ。既定は OFF）。
    OFF の時は確認済みマスターの照合だけ（マスターに無い無線対応の腕時計は保留）で、通信も登録もしない。
    """
    return os.getenv("FCC_AUTO_LOOKUP", "0") in ("1", "dryrun")


def dry_run() -> bool:
    """FCC_AUTO_LOOKUP=dryrun: 判定だけ（使える場合も保留にして理由を残す。登録しない）。"""
    return os.getenv("FCC_AUTO_LOOKUP", "0") == "dryrun"


FCC_RECORD_URL = "https://fccid.io/{fcc_id}"
FETCH_TIMEOUT = 10
MAX_CONSECUTIVE_ERRORS = 3
COOLDOWN_SEC = 30 * 60
USER_AGENT = "Mozilla/5.0 (compatible; listing-check/1.0)"
VISION_MODEL = "gpt-4.1-mini"     # 既存のモデルのまま
VISION_MAX_IMAGES = 8             # 裏蓋・規制情報の写真は後ろの方にあることが多い

# 認証記録の申請者（記録の申請者の欄にこの語があること）
GRANTEES = {"APPLE": ("APPLE INC",), "GARMIN": ("GARMIN",), "CASIO": ("CASIO COMPUTER",)}
# 機器の説明の欄にこの語があること（Apple の A番号は iPhone 等にもあるので腕時計の記録に限る）
DEVICE_WORDS = {"APPLE": ("WATCH",)}
# ブランドの FCC の申請者コード（FCC ID の先頭。これ以外のブランドは自動確認しない）
GRANTEE_CODES = {"APPLE": ("BCG",), "GARMIN": ("IPH",), "CASIO": ("BBQ",)}
# 認証型番が FCC ID を1つに決めるブランド（型番単位でマスターに登録してよい）と、その型番の形
MASTER_BRANDS = {"APPLE": re.compile(r"^A\d{4}$"), "GARMIN": re.compile(r"^A0\d{4}$")}
# 現物表示として認める場所（本体の裏蓋の刻印・本体のラベル・本体の規制情報の画面）
LABEL_SOURCES = ("caseback", "label", "screen")
SOURCE_URL_MAX = 500              # mst.fcc_id.source_url の長さ（fcc_id_master_20261217.sql）
# メーカー公式資料の自動探索（未実装。実際の資料で成立を確かめるまで OFF）
MAKER_DOC_ROUTE_ENABLED = False
_SELLER_FCC = re.compile(r"FCC\s*-?\s*ID\s*[:：]?\s*([A-Z0-9][A-Z0-9\-]{3,18})")

FOUND, NOT_FOUND, UNAVAILABLE = "FOUND", "NOT_FOUND", "UNAVAILABLE"

# 記録のページの表の欄（ラベルは NFKC・大文字・末尾の「:」と「*」を除いた形）
_FIELD_LABELS = {
    "FCC ID": "fcc_id", "FCC IDENTIFIER": "fcc_id",
    "MODEL": "model",
    "DEVICE DESCRIPTION": "device",
    "APPLICANT BUSINESS": "grantee", "NAME OF GRANTEE": "grantee",
}


@dataclass
class Record:
    state: str
    fcc_id: str
    url: str
    text: str = ""
    why: str = ""
    fields: Dict[str, List[str]] = None
    code: Optional[int] = None    # HTTP ステータス（取得の失敗は None）


class _State:
    cache: Dict[str, Record] = {}
    errors = 0
    disabled_until = 0.0


def reset_state():
    """テスト用。プロセス内の取得結果と停止状態を消す。"""
    _State.cache = {}
    _State.errors = 0
    _State.disabled_until = 0.0


def _http_get(url: str):
    import requests
    return requests.get(url, timeout=FETCH_TIMEOUT, headers={"User-Agent": USER_AGENT}, allow_redirects=True)


def _norm(s: str) -> str:
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", s or "")).strip().upper()


def _page_text(html: str) -> str:
    try:
        from bs4 import BeautifulSoup
        t = BeautifulSoup(html, "html.parser").get_text(" ")
    except Exception:  # noqa: BLE001
        t = re.sub(r"<[^>]+>", " ", html)
    return _norm(t)


def record_fields(html: str) -> Dict[str, List[str]]:
    """
    記録のページの表（2つのセルの行「ラベル | 値」）から FCC ID・Model・Device Description・申請者の欄。
    {"fcc_id": [...], "model": [...], "device": [...], "grantee": [...]}（値は正規化・重複なし）。解析できなければ {}。
    """
    try:
        from bs4 import BeautifulSoup
    except Exception:  # noqa: BLE001  解析できなければ記録なし扱い（保留）
        return {}
    out: Dict[str, List[str]] = {}
    for tr in BeautifulSoup(html or "", "html.parser").find_all("tr"):
        cells = tr.find_all(["td", "th"], recursive=False)
        if len(cells) < 2:
            continue
        label = re.sub(r"\s+", " ", re.sub(r"[*:]", "", _norm(cells[0].get_text(" ")))).strip()
        key = _FIELD_LABELS.get(label)
        val = _norm(cells[1].get_text(" "))
        if key and val and val not in out.setdefault(key, []):
            out[key].append(val)
    return out


def fetch_record(fcc_id: str, http_get: Callable = None) -> Record:
    """
    FCC ID の認証記録。同じ ID はプロセス内で1回だけ取得する。403/429・連続の失敗で一定時間止める。
    記録の表の FCC ID 欄がその ID の時だけ FOUND（検索結果・別の記録のページは NOT_FOUND）。
    """
    fid = fcc.normalize_fcc_id(fcc_id)
    url = FCC_RECORD_URL.format(fcc_id=fid)
    if not fid:
        return Record(NOT_FOUND, fcc_id or "", url, why="FCC ID の書式でない")
    if fid in _State.cache:
        return _State.cache[fid]
    if time.time() < _State.disabled_until:
        return Record(UNAVAILABLE, fid, url, why="取得を一時停止中（403/429 または連続の失敗）")
    try:
        r = (http_get or _http_get)(url)
        code = getattr(r, "status_code", 0)
    except Exception as e:  # noqa: BLE001
        code, r = None, None
        why = f"取得の失敗 {type(e).__name__}"
    if code == 200:
        _State.errors = 0
        html = getattr(r, "text", "") or ""
        fields = record_fields(html)
        ids = {v.replace(" ", "").replace("-", "") for v in fields.get("fcc_id", [])}
        if fid.replace("-", "") not in ids:
            rec = Record(NOT_FOUND, fid, url, why="ページの表に FCC ID の記録が無い", code=code)
        else:
            rec = Record(FOUND, fid, url, _page_text(html), fields=fields, code=code)
        _State.cache[fid] = rec
        return rec
    if code == 300:   # fccid.io は ID が1つの記録に決まらない時 300（複数の候補）を返す。決めずに保留
        _State.errors = 0
        rec = Record(NOT_FOUND, fid, url, why="HTTP 300（記録が1つに決まらない）", code=code)
        _State.cache[fid] = rec
        return rec
    if code in (404, 410):
        _State.errors = 0
        rec = Record(NOT_FOUND, fid, url, why=f"HTTP {code}", code=code)
        _State.cache[fid] = rec
        return rec
    if code in (403, 429):
        _State.disabled_until = time.time() + COOLDOWN_SEC
        return Record(UNAVAILABLE, fid, url, why=f"HTTP {code}（{COOLDOWN_SEC // 60}分 取得しない）", code=code)
    _State.errors += 1
    if _State.errors >= MAX_CONSECUTIVE_ERRORS:
        _State.disabled_until = time.time() + COOLDOWN_SEC
        _State.errors = 0
    return Record(UNAVAILABLE, fid, url, why=f"HTTP {code}" if code is not None else why, code=code)


def _has_token(text: str, token: str) -> bool:
    return bool(token) and re.search(rf"(?<![A-Z0-9]){re.escape(token)}(?![A-Z0-9])", text) is not None


def product_codes(fcc_id: str) -> List[str]:
    """
    FCC ID の申請者コード（3文字、または「2」で始まる5文字）を除いた残り（Product Code）。ハイフンは除く。
    例 BCG-A2980 → ["A2980"]、BBQGB6900 → ["GB6900"]。「2」で始まる ID は両方の切り方を返す（取り違えない側に倒す）。
    """
    s = (fcc.normalize_fcc_id(fcc_id) or "").replace("-", "")
    if not s:
        return []
    out = [s[3:]]
    if s.startswith("2") and len(s) > 5:
        out.append(s[5:])
    return [c for c in out if c]


def model_is_fcc_suffix(fcc_id: str, model: str) -> bool:
    """
    型番が FCC ID の Product Code と同じ（ハイフンを除いて比較）か。2026-12-18 の調査で、fccid.io の Model 欄は
    Product Code（FCC ID の末尾）を転記している場合があると分かったので、この一致は機種の独立した根拠にしない
    （A番号 → BCG-A番号 → Model 欄の A番号 は循環した確認になる）。
    """
    m = (fcc.normalize_model(model) or "").replace("-", "")
    return bool(m) and m in product_codes(fcc_id)


def record_proves(rec: Record, brand: str, model: str) -> bool:
    """
    1つの認証記録の表の欄に、申請者（ブランド）と型番が明示されているか。
    型番は Model 欄の完全一致（区切り「,」「/」「;」・空白で分けた語のどれか）。Product Code 欄・本文は数えない。
    DEVICE_WORDS のあるブランドは機器の説明の欄にその語があること（Apple は Watch）。
    型番が FCC ID の Product Code と同じ時は確かめたことにしない（Model 欄が FCC ID の末尾の転記の場合があり、
    独立した根拠ではない。model_is_fcc_suffix）。明示的な認証資料・ラベル・添付書類の名前等の独立した根拠を
    このモジュールは読み取らないので、その場合は自動で登録・使用せず保留する。
    """
    if rec.state != FOUND or not rec.fields:
        return False
    if model_is_fcc_suffix(rec.fcc_id, model):
        return False
    names = GRANTEES.get(brand)
    grantee = " ".join(rec.fields.get("grantee", []))
    if not names or not any(n in grantee for n in names):
        return False
    words = DEVICE_WORDS.get(brand)
    device = " ".join(rec.fields.get("device", []))
    if words and not any(_has_token(device, w) for w in words):
        return False
    m = fcc.normalize_model(model)
    toks = {t for v in rec.fields.get("model", []) for t in re.split(r"[\s,/;]+", v) if t}
    return bool(m) and m in toks


# ------------------------------------------------------------------
# マスターへの登録（パラメータ化。既存の行は上書きしない）
# ------------------------------------------------------------------
REGISTER_SQL = """
INSERT INTO mst.fcc_id (brand, model, fcc_id, source_url)
SELECT ?, ?, ?, ?
WHERE NOT EXISTS (SELECT 1 FROM mst.fcc_id WITH (UPDLOCK, HOLDLOCK) WHERE brand = ? AND model = ?)
"""
READ_SQL = "SELECT fcc_id FROM mst.fcc_id WHERE brand = ? AND model = ?"


def register_master(conn, brand: str, model: str, fcc_id: str, source_url: str) -> Tuple[bool, str]:
    """(登録できた/同じ値が既にある, 登録済みの FCC ID)。別の FCC ID が既にあれば (False, その ID)。"""
    err = fcc.master_row_error(brand, model, fcc_id, source_url)
    if err:
        raise ValueError(err)
    conn.commit()   # それまでの書き込みを確定（登録の失敗で巻き込んで取り消さない）
    try:
        with conn.cursor() as cur:
            cur.execute(REGISTER_SQL, brand, model, fcc_id, source_url, brand, model)
        conn.commit()
    except Exception:  # noqa: BLE001  並列で同じ行が入った（主キー）等。読み直して判断する
        conn.rollback()
    with conn.cursor() as cur:
        cur.execute(READ_SQL, brand, model)
        row = cur.fetchone()
    conn.commit()
    if row is None:
        raise RuntimeError("mst.fcc_id に登録できなかった")
    return row[0] == fcc_id, row[0]


# ------------------------------------------------------------------
# FCC ID の候補（説明文・画像）。候補だけで決めない
# ------------------------------------------------------------------
def seller_fcc_candidates(title: Optional[str], description: Optional[str]) -> List[str]:
    t = unicodedata.normalize("NFKC", f"{title or ''}\n{description or ''}").upper()
    out = []
    for m in _SELLER_FCC.finditer(t):
        v = fcc.normalize_fcc_id(m.group(1).strip("-"))
        if v and v not in out:
            out.append(v)
    return out


_VISION_PROMPT = (
    "These are photos of one second-hand wristwatch listing, given in order as image_index 0, 1, 2, ... "
    "Find regulatory markings that are physically printed or engraved ON THE WATCH ITSELF (case back engraving, "
    "a label or sticker attached to the watch body) or shown on THE WATCH'S OWN regulatory screen. "
    "Report a marking only when BOTH a model number and an FCC ID are completely and clearly legible together on the "
    "same case back / label / screen. Copy them exactly as shown. Ignore boxes, manuals, chargers, bands, phones, "
    "catalog or stock images, and any text that is blurred, cut off or partly hidden. Do not guess and do not use "
    "your own knowledge. "
    'Return ONLY JSON: {"labels":[{"image_index":0,"source":"caseback|label|screen","model":"...",'
    '"fcc_id":"...","both_legible":true}]} (empty list if none).'
)


def vision_labels(images: Sequence[str]) -> List[dict]:
    """
    画像の現物の FCC 表示（同じ表示の型番と FCC ID）の読み取り（FCC_VISION=1 の時だけ。1商品1回・既存モデル）。
    [{"fcc_id", "model", "source", "image_url", "both_legible"}]。失敗・OFF は空（保留になる）。
    """
    if os.getenv("FCC_VISION", "0") != "1" or not images:
        return []
    try:
        from apps.common.utils import get_openai_client
        from apps.publish.material_check import _image_b64
        content = [{"type": "input_text", "text": _VISION_PROMPT}]
        sent: List[str] = []           # image_index → 画像 URL（読み込めた画像だけ、送った順）
        for u in list(images)[:VISION_MAX_IMAGES]:
            try:
                content.append({"type": "input_image", "image_url": "data:image/jpeg;base64," + _image_b64(u, 1024),
                                "detail": "high"})
                sent.append(u)
            except Exception:  # noqa: BLE001
                continue
        if not sent:
            return []
        resp = get_openai_client().responses.create(model=VISION_MODEL, input=[{"role": "user", "content": content}],
                                                    temperature=0, timeout=60)
        raw = (resp.output_text or "").strip().strip("`").strip()
        if raw.lower().startswith("json"):
            raw = raw[4:].strip()
        items = json.loads(raw).get("labels") or []
    except Exception as e:  # noqa: BLE001
        print(f"[FCC_VISION] 読み取りの失敗 {type(e).__name__}: {str(e)[:120]}", flush=True)
        return []
    out = []
    for it in items if isinstance(items, list) else []:
        if not isinstance(it, dict):
            continue
        idx = it.get("image_index")
        url = sent[idx] if isinstance(idx, int) and not isinstance(idx, bool) and 0 <= idx < len(sent) else ""
        out.append({"fcc_id": str(it.get("fcc_id") or ""), "model": str(it.get("model") or ""),
                    "source": str(it.get("source") or ""), "image_url": url,
                    "both_legible": it.get("both_legible") is True})
    return out


def valid_labels(items: Sequence[dict]) -> List[dict]:
    """読み取りのうち、本体の表示で型番・FCC ID の両方が明瞭に読め、書式が正しく、画像 URL が分かるものだけ（正規化）。"""
    out = []
    for it in items or ():
        fid = fcc.normalize_fcc_id(it.get("fcc_id"))
        model = fcc.normalize_model(it.get("model"))
        if (it.get("both_legible") is True and it.get("source") in LABEL_SOURCES and fid and model
                and it.get("image_url")):
            lab = {"fcc_id": fid, "model": model, "source": it["source"], "image_url": it["image_url"]}
            if lab not in out:
                out.append(lab)
    return out


def grantee_code_ok(brand: str, fcc_id: str) -> bool:
    """FCC ID の先頭がそのブランドの申請者コードか（GRANTEE_CODES。ハイフンの有無は問わない）。"""
    s = (fcc.normalize_fcc_id(fcc_id) or "").replace("-", "")
    return bool(s) and any(s.startswith(c) and len(s) > len(c) for c in GRANTEE_CODES.get(brand, ()))


# ------------------------------------------------------------------
# 本体（fcc_id.resolve から。マスターに無かった時だけ）
# ------------------------------------------------------------------
def research(conn, cands: "fcc.Candidates", title: Optional[str], description: Optional[str],
             images: Sequence[str] = (), wireless: str = "", http_get: Callable = None,
             vision: Callable = None) -> "fcc.Result":
    """
    現物表示の経路（モジュールの説明）。使えれば OK（MASTER_BRANDS の認証型番はマスターに登録）、それ以外は HOLD。
    登録の DB 障害は例外のまま返す（fcc_id.resolve が CHECK_FAILED にする。fail closed）。
    """
    b = cands.brand

    def hold(why: str) -> "fcc.Result":
        return fcc.Result(fcc.HOLD, "自動確認できない " + why, wireless=wireless)

    if b not in GRANTEE_CODES:
        return hold(f"（{b or 'ブランド不明'} は対象外。マスターへの手での登録が必要）")
    if len(cands.groups) != 1:
        return hold(f"商品の型番が1つに決まらない {cands.models[:4]}")
    models = cands.groups[0]
    desc_ids = seller_fcc_candidates(title, description)
    if len(desc_ids) > 1:
        return hold(f"説明文の FCC ID が複数 {desc_ids[:3]}")
    if desc_ids and not grantee_code_ok(b, desc_ids[0]):
        return hold(f"説明文の FCC ID {desc_ids[0]} が {b} の申請者コードでない")
    only_desc = f"（説明文の {desc_ids[0]} だけでは使わない）" if desc_ids else ""
    if vision is None and os.getenv("FCC_VISION", "0") != "1":
        return hold("画像の読み取りが OFF（FCC_VISION）で現物の FCC 表示を確認できない" + only_desc)

    labels = valid_labels((vision or vision_labels)(images))
    if not labels:
        return hold("現物の FCC 表示（同じ表示の型番と FCC ID）が画像に無い・読めない" + only_desc)
    ids = sorted({x["fcc_id"] for x in labels})
    if len(ids) > 1:
        return hold(f"現物表示の FCC ID が複数 {ids[:3]}")
    shown = sorted({x["model"] for x in labels})
    if len(shown) > 1:
        return hold(f"現物表示の型番が複数 {shown[:3]}")
    if shown[0] not in models:
        return hold(f"現物表示の型番 {shown[0]} が商品の型番 {models} と一致しない（別製品の可能性）")
    lab = labels[0]
    fid, model, url = lab["fcc_id"], lab["model"], lab["image_url"]
    if not grantee_code_ok(b, fid):
        return hold(f"現物表示の FCC ID {fid} が {b} の申請者コード {GRANTEE_CODES[b]} でない")
    if desc_ids and desc_ids[0] != fid:
        return hold(f"説明文の FCC ID {desc_ids[0]} と現物表示 {fid} が違う")

    # 公開の認証記録で矛盾が無いこと（記録が無い・申請者が違う時は使わない。取得できないだけなら現物表示で使う）
    rec = fetch_record(fid, http_get)
    if rec.state == NOT_FOUND and rec.code in (404, 410):
        return hold(f"{fid} の認証記録が無い（HTTP {rec.code}。読み違いの可能性）")
    if rec.state == FOUND:
        grantee = " ".join((rec.fields or {}).get("grantee", []))
        if grantee and not any(n in grantee for n in GRANTEES.get(b, ())):
            return hold(f"{fid} の認証記録の申請者が {b} でない")
        device = " ".join((rec.fields or {}).get("device", []))
        words = DEVICE_WORDS.get(b)
        if device and words and not any(_has_token(device, w) for w in words):
            return hold(f"{fid} の認証記録の機器が腕時計でない（{device[:30]}。別製品の可能性）")
    check = "記録と矛盾なし" if rec.state == FOUND else f"記録は確認できず（{rec.why or rec.state}）"

    rx = MASTER_BRANDS.get(b)
    # 根拠URL は mst.fcc_id.source_url（https・NVARCHAR(500)）に入るものだけマスターに登録する
    to_master = bool(rx and rx.match(model) and url.startswith("https://") and len(url) <= SOURCE_URL_MAX)
    scope = "マスター登録" if to_master else "この商品だけ"
    if dry_run():
        return fcc.Result(fcc.HOLD, f"試行:使用可 {fid} {b} {model} {scope} 現物表示 {url}", wireless=wireless)
    if to_master:
        same, registered = register_master(conn, b, model, fid, url)
        if not same:
            return hold(f"{b} {model}={fid} だがマスターに別の ID {registered}（上書きしない）")
    return fcc.Result(fcc.OK, f"現物表示（{scope}）{b} {model} {check} {url}", fid, model, url, wireless)
