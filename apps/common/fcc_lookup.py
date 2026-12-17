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

取得: FCC_RECORD_URL（既定 https://fccid.io/<FCC ID>。公開の認証記録のページ）を普通の HTTPS で1回だけ。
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
    2026-12-17 時点で実際の認証記録のページでの動作を確かめていないので、初期の本番は OFF
    （確認済みマスターの照合だけ。マスターに無い無線対応の腕時計は保留）。OFF の時は通信も登録もしない。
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

# 認証記録の申請者（記録の本文にこの語があること）
GRANTEES = {"APPLE": ("APPLE INC",), "GARMIN": ("GARMIN",), "CASIO": ("CASIO COMPUTER",)}
# 認証型番 → FCC ID の規則（この2社だけ。規則で作った ID も記録で確かめる）
_DERIVE = {
    "APPLE": (re.compile(r"^A\d{4}$"), lambda m: "BCG-" + m),
    "GARMIN": (re.compile(r"^A0\d{4}$"), lambda m: "IPH-" + m[1:]),
}
_SELLER_FCC = re.compile(r"FCC\s*-?\s*ID\s*[:：]?\s*([A-Z0-9][A-Z0-9\-]{3,18})")

FOUND, NOT_FOUND, UNAVAILABLE = "FOUND", "NOT_FOUND", "UNAVAILABLE"


@dataclass
class Record:
    state: str
    fcc_id: str
    url: str
    text: str = ""
    why: str = ""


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


def _page_text(html: str) -> str:
    try:
        from bs4 import BeautifulSoup
        t = BeautifulSoup(html, "html.parser").get_text(" ")
    except Exception:  # noqa: BLE001
        t = re.sub(r"<[^>]+>", " ", html)
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", t)).upper()


def fetch_record(fcc_id: str, http_get: Callable = None) -> Record:
    """FCC ID の認証記録。同じ ID はプロセス内で1回だけ取得する。403/429・連続の失敗で一定時間止める。"""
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
        text = _page_text(getattr(r, "text", "") or "")
        bare = fid.replace("-", "")
        if fid not in text and bare not in text.replace("-", ""):
            rec = Record(NOT_FOUND, fid, url, why="ページに FCC ID の記録が無い")
        else:
            rec = Record(FOUND, fid, url, text)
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
    """1つの認証記録に、申請者（ブランド）と型番が明示されているか。"""
    if rec.state != FOUND:
        return False
    names = GRANTEES.get(brand)
    # FCC ID の文字列の中の型番（Apple の BCG-A2999 の A2999）は型番の明示に数えない
    text = rec.text.replace(rec.fcc_id, " ").replace(rec.fcc_id.replace("-", ""), " ")
    return bool(names) and any(n in text for n in names) and _has_token(text, model)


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
