# -*- coding: utf-8 -*-
"""
マスター（mst.fcc_id）に無い型番の FCC ID の自動確認（2026-12-17。apps/common/fcc_id.resolve から呼ぶ）。

決めるのは「FCC の認証記録（1つの記録）に、その FCC ID と型番が明示されている」時だけ。確認できなければ保留（従来どおり）。

  A) マスターに自動登録（Apple・Garmin の認証型番だけ）
     商品名・説明文の A番号（Apple A2999 / Garmin A04452）が1つだけの時、規則で決まる FCC ID
     （Apple: BCG-A2999、Garmin: IPH-04452）の認証記録を取得し、記録に申請者（Apple Inc. / Garmin）と
     その A番号が明示されていれば mst.fcc_id に登録して使う（認証型番は FCC ID が1つに決まる）。
  B) この商品だけに使う（全ブランド。マスターには登録しない）
     FCC ID の候補（説明文の「FCC ID: …」・任意で画像の読み取り）について認証記録を取得し、記録に申請者
     （ブランド）と、この商品の商品名の型番が明示されていればこの商品だけに使う。
     ベース型番は一意か分からない（CASIO の GW-B5600 等）のでマスターには入れない。
  候補（説明文・画像の AI の読み取り）は検索のきっかけにだけ使い、それだけでは決めない。

経路ごとの有効化（2026-12-17 実在の認証記録で確認した結果。確認できなかった経路は無効で、通信もしない）:
  - A の Apple: 有効（MASTER_ROUTE_BRANDS）。fccid.io の記録の表に「Model | A2770」「Device Description | Apple Watch」
    「Name of Grantee | Apple Inc.」があり、Model 欄の完全一致で確かめられた（BCG-A2770 / A2473 / A2980 / A2999）。
  - A の Garmin: 無効。記録の Model 欄は「04714」で A番号（A04714）が記録に無く、完全一致を確かめられない。
    Garmin はマスター（公式の認証資料 static.garmin.com/pumac/ から手で確認した行）だけ。
  - B（CASIO 等・この商品だけ）: 無効（ITEM_ROUTE_ENABLED）。実在の記録（BBQGB6900）の Model 欄は「GB6900」で
    商品名の型番（GB-6900）と完全一致せず、成立する実例を確かめられない。
判定は記録のページの表の欄（Model・Device Description・申請者）だけで行い、ページ全体の文字列では決めない
（Product Code 欄は FCC ID の一部なので型番の根拠にしない）。

取得: FCC_RECORD_URL（既定 https://fccid.io/<FCC ID>。公開の認証記録のページ）を普通の HTTPS で1回だけ。
  FCC 公式（apps.fcc.gov の検索）は 2026-12-17 時点で自動の取得に 403 を返すので使わない（回避しない）。
  fccid.io は利用規約の掲示が無く、robots.txt は記録のページ（/<FCC ID>）を禁止していない（2026-12-17 確認）。
  - タイムアウト FETCH_TIMEOUT 秒。同じ FCC ID はプロセス内で1回だけ（結果を覚える）。1商品で最大 MAX_FETCH_PER_ITEM 件。
  - 403・429 は尊重し、COOLDOWN_SEC の間は取得しない（回避しない）。連続 MAX_CONSECUTIVE_ERRORS 回の失敗でも同じ。
  - 取得できない・記録に明示が無い時は保留（TAKE_ONE_SQL の 7日の保留。マスターに行が増えれば再確認）。
登録: パラメータ化した INSERT … WHERE NOT EXISTS（UPDLOCK, HOLDLOCK）。同じ brand + model に別の FCC ID が
  既にあれば上書きせず保留（並列の出品処理が同時に登録しても主キーで1行だけ）。
画像の読み取り（OpenAI vision）は FCC_VISION=1 の時だけ（既定は使わない。1商品1回・最大 VISION_MAX_IMAGES 枚）。
このモジュール全体が機能フラグ FCC_AUTO_LOOKUP=1 の時だけ使われる（既定 OFF。enabled()）。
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
    自動確認の機能フラグ（環境変数 FCC_AUTO_LOOKUP=1 の時だけ。既定は OFF）。
    OFF の時は確認済みマスターの照合だけ（マスターに無い無線対応の腕時計は保留）で、通信も登録もしない。
    ON にしても有効なのは Apple の認証型番の経路だけ（MASTER_ROUTE_BRANDS・ITEM_ROUTE_ENABLED。上の説明）。
    """
    return os.getenv("FCC_AUTO_LOOKUP", "0") == "1"


FCC_RECORD_URL = "https://fccid.io/{fcc_id}"
FETCH_TIMEOUT = 10
MAX_FETCH_PER_ITEM = 3
MAX_CONSECUTIVE_ERRORS = 3
COOLDOWN_SEC = 30 * 60
USER_AGENT = "Mozilla/5.0 (compatible; listing-check/1.0)"
VISION_MODEL = "gpt-4.1-mini"
VISION_MAX_IMAGES = 4

# 認証記録の申請者（記録の申請者の欄にこの語があること）
GRANTEES = {"APPLE": ("APPLE INC",), "GARMIN": ("GARMIN",), "CASIO": ("CASIO COMPUTER",)}
# 機器の説明の欄にこの語があること（Apple の A番号は iPhone 等にもあるので腕時計の記録に限る）
DEVICE_WORDS = {"APPLE": ("WATCH",)}
# 認証型番 → FCC ID の規則（規則で作った ID も記録で確かめる）
_DERIVE = {
    "APPLE": (re.compile(r"^A\d{4}$"), lambda m: "BCG-" + m),
    "GARMIN": (re.compile(r"^A0\d{4}$"), lambda m: "IPH-" + m[1:]),
}
# A の経路を有効にするブランド（実在の記録で Model 欄の完全一致を確かめられたものだけ。上の説明）
MASTER_ROUTE_BRANDS = ("APPLE",)
# B の経路（説明文・画像の FCC ID の候補 → この商品だけ）。実例で確かめられていないので無効
ITEM_ROUTE_ENABLED = False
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
            rec = Record(NOT_FOUND, fid, url, why="ページの表に FCC ID の記録が無い")
        else:
            rec = Record(FOUND, fid, url, _page_text(html), fields=fields)
        _State.cache[fid] = rec
        return rec
    if code == 300:   # fccid.io は ID が1つの記録に決まらない時 300（複数の候補）を返す。決めずに保留
        _State.errors = 0
        rec = Record(NOT_FOUND, fid, url, why="HTTP 300（記録が1つに決まらない）")
        _State.cache[fid] = rec
        return rec
    if code in (404, 410):
        _State.errors = 0
        rec = Record(NOT_FOUND, fid, url, why=f"HTTP {code}")
        _State.cache[fid] = rec
        return rec
    if code in (403, 429):
        _State.disabled_until = time.time() + COOLDOWN_SEC
        return Record(UNAVAILABLE, fid, url, why=f"HTTP {code}（{COOLDOWN_SEC // 60}分 取得しない）")
    _State.errors += 1
    if _State.errors >= MAX_CONSECUTIVE_ERRORS:
        _State.disabled_until = time.time() + COOLDOWN_SEC
        _State.errors = 0
    return Record(UNAVAILABLE, fid, url, why=f"HTTP {code}" if code is not None else why)


def _has_token(text: str, token: str) -> bool:
    return bool(token) and re.search(rf"(?<![A-Z0-9]){re.escape(token)}(?![A-Z0-9])", text) is not None


def record_proves(rec: Record, brand: str, model: str) -> bool:
    """
    1つの認証記録の表の欄に、申請者（ブランド）と型番が明示されているか。
    型番は Model 欄の完全一致（区切り「,」「/」「;」・空白で分けた語のどれか）。Product Code 欄・本文は数えない。
    DEVICE_WORDS のあるブランドは機器の説明の欄にその語があること（Apple は Watch）。
    """
    if rec.state != FOUND or not rec.fields:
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
    "These are photos of one second-hand wristwatch. Read ONLY text that is physically printed or engraved on the "
    "watch (case back, labels, stickers). If you can read an FCC ID, copy it exactly as printed. Do not guess, do not "
    "use your own knowledge, do not complete partially visible text. "
    'Return ONLY JSON: {"fcc_ids":["..."]} (empty list if none is clearly readable).'
)


def vision_fcc_candidates(images: Sequence[str]) -> List[str]:
    """画像に写っている FCC ID の読み取り（FCC_VISION=1 の時だけ。1商品1回）。失敗は空。"""
    if os.getenv("FCC_VISION", "0") != "1" or not images:
        return []
    try:
        from apps.common.utils import get_openai_client
        from apps.publish.material_check import _image_b64
        content = [{"type": "input_text", "text": _VISION_PROMPT}]
        for u in list(images)[:VISION_MAX_IMAGES]:
            try:
                content.append({"type": "input_image", "image_url": "data:image/jpeg;base64," + _image_b64(u, 1024),
                                "detail": "high"})
            except Exception:  # noqa: BLE001
                continue
        if len(content) == 1:
            return []
        resp = get_openai_client().responses.create(model=VISION_MODEL, input=[{"role": "user", "content": content}],
                                                    temperature=0, timeout=60)
        raw = (resp.output_text or "").strip().strip("`").strip()
        if raw.lower().startswith("json"):
            raw = raw[4:].strip()
        ids = json.loads(raw).get("fcc_ids") or []
    except Exception as e:  # noqa: BLE001
        print(f"[FCC_VISION] 読み取りの失敗 {type(e).__name__}: {str(e)[:120]}", flush=True)
        return []
    out = []
    for v in ids:
        n = fcc.normalize_fcc_id(str(v))
        if n and n not in out:
            out.append(n)
    return out


# ------------------------------------------------------------------
# 本体（fcc_id.resolve から。マスターに無かった時だけ）
# ------------------------------------------------------------------
def research(conn, cands: "fcc.Candidates", title: Optional[str], description: Optional[str],
             images: Sequence[str] = (), wireless: str = "", http_get: Callable = None,
             vision: Callable = None) -> "fcc.Result":
    b = cands.brand
    tried: List[str] = []
    notes: List[str] = []

    def get(fid):
        if fid in tried or len(tried) >= MAX_FETCH_PER_ITEM:
            return None
        tried.append(fid)
        rec = fetch_record(fid, http_get)
        if rec.state != FOUND:
            notes.append(f"{fid}: {rec.why or rec.state}")
        return rec

    # A) Apple・Garmin の認証型番（商品の型番が1つだけの時）→ 記録で確かめてマスターに登録
    if b in _DERIVE and b not in MASTER_ROUTE_BRANDS:
        return fcc.Result(fcc.HOLD, f"自動確認の経路が無効（{b}。マスターへの手での登録が必要）", wireless=wireless)
    if b in _DERIVE and len(cands.groups) == 1:
        model = cands.models[0]
        rx, make = _DERIVE[b]
        if rx.match(model):
            fid = make(model)
            rec = get(fid)
            if rec is not None and record_proves(rec, b, model):
                same, registered = register_master(conn, b, model, fid, rec.url)
                if not same:
                    return fcc.Result(fcc.HOLD, f"自動確認 {b} {model}={fid} だがマスターに別の ID {registered}（上書きしない）",
                                      wireless=wireless)
                return fcc.Result(fcc.OK, f"自動確認（マスター登録）{b} {model} {rec.url}", fid, model, rec.url, wireless)
            if rec is not None and rec.state == FOUND:
                notes.append(f"{fid}: 記録に申請者・{model} の明示が無い")
        # A番号の商品で規則の ID が合わない時は B を試さない（記録の取り違えを避ける）
        return fcc.Result(fcc.HOLD, "自動確認できない " + ("; ".join(notes) or f"{b} {model}"), wireless=wireless)

    # B) この商品だけ: FCC ID の候補 → 記録に申請者と商品名の型番が明示されていれば使う
    if not ITEM_ROUTE_ENABLED:   # 無効の間は候補の読み取り（画像の AI を含む）も取得もしない
        return fcc.Result(fcc.HOLD, f"自動確認の経路が無効（{b or 'ブランド不明'}。マスターへの手での登録が必要）",
                          wireless=wireless)
    title_models = [m for g in cands.groups for m in g] if cands.where == "商品名" else []
    if b in GRANTEES and title_models:
        ids = seller_fcc_candidates(title, description)
        if not ids:
            ids = (vision or vision_fcc_candidates)(images)
        hits = []
        for fid in ids:
            rec = get(fid)
            if rec is None:
                continue
            ms = [m for m in title_models if record_proves(rec, b, m)]
            if ms:
                hits.append((fid, ms[0], rec.url))
            elif rec.state == FOUND:
                notes.append(f"{fid}: 記録に申請者・商品名の型番の明示が無い")
        if len({h[0] for h in hits}) == 1:
            fid, model, url = hits[0]
            return fcc.Result(fcc.OK, f"自動確認（この商品だけ）{b} {model} {url}", fid, model, url, wireless)
        if len({h[0] for h in hits}) > 1:
            return fcc.Result(fcc.HOLD, f"自動確認で FCC ID が複数 {[h[0] for h in hits]}", wireless=wireless)
        if not ids:
            notes.append("FCC ID の候補なし")
    return fcc.Result(fcc.HOLD, "自動確認できない " + ("; ".join(notes) or f"{b} の確認先なし"), wireless=wireless)
