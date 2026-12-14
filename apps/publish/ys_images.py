"""
Yahoo!ショッピング（YS）の出品に使う商品画像を、実際に eBay へ渡す URL の画像を取得して実寸で選ぶ（2026-12-15）。

背景（2026-12-15 実測）:
  商品ページ（__NEXT_DATA__ の displayItemImageList）の src は https://item-shopping.c.yimg.jp/i/n/<名前> で、
  width/height は 600 と書かれているが、/i/n/ の実際の画像は 410×410 だった。
  eBay は出品時に通しても、後の価格更新（publish）で
  "25002 The resolution for provided picture(s) ... at least 500 pixels on the longest side" で拒否した
  （貴文 920248442455。画像を /i/l/ に替えて価格更新が通った）。
  同じ名前のサイズ違い: /i/l/=600・/i/n/=410・/i/f/=410・/i/j/=300・/i/g/=146。
  存在しない名前でも HTTP 200 で「画像なし」の代替画像（/i/l/ は 600×600 の GIF、全ての名前で同じ内容）が返る。

選び方（1枚ずつ、ページの順のまま）:
  1. /i/<サイズ>/ の URL は、まず /i/l/ の URL を取得して実寸を測る。
  2. /i/l/ が使えなければ、元の URL を取得して実寸を測る。
  3. どちらも使えなければ、その写真は使わない（代わりの画像は入れない）。
  使える = HTTP 200・画像として最後まで読める・長い辺が YS_IMAGE_MIN_PX 以上・代替画像でない。
  ページの width/height だけでは判定しない（従来の除外条件として、取得の前に絞り込むのには使う）。
"""
from __future__ import annotations

import hashlib
import re
import time
from io import BytesIO
from typing import Callable, List, Optional, Tuple

import requests
from PIL import Image

YS_IMAGE_MIN_PX = 500
YS_IMAGE_TIMEOUT_SEC = 10
YS_IMAGE_TOTAL_SEC = 60
_SIZE_PATH_RE = re.compile(r"^(https://item-shopping\.c\.yimg\.jp/i/)[a-z](/[^/?#]+)$")
# 「画像なし」の代替画像（/i/l/ の 600×600 GIF。2026-12-15 に存在しない名前2件で同じ内容を確認）
_PLACEHOLDER_SHA256 = {"f3276c500d2c8d842e86f93caa275ca2a5a1a2233ed6543f742d9e0e918cbf3f"}
_PLACEHOLDER_PROBE_URL = "https://item-shopping.c.yimg.jp/i/l/zz_nostock_placeholder_probe_0"
_placeholder_probed = False


def large_url(url: str) -> Optional[str]:
    """/i/<サイズ>/<名前> の URL → 同じ名前の /i/l/ の URL。対象外の URL・既に /i/l/ なら None。"""
    m = _SIZE_PATH_RE.match(url or "")
    if not m:
        return None
    big = f"{m.group(1)}l{m.group(2)}"
    return None if big == url else big


def _placeholders(get: Callable) -> set:
    """代替画像の内容（ハッシュ）。プロセスで1回だけ、存在しない名前を取得して既知の値に加える。"""
    global _placeholder_probed
    if not _placeholder_probed:
        _placeholder_probed = True
        try:
            r = get(_PLACEHOLDER_PROBE_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=YS_IMAGE_TIMEOUT_SEC)
            if r.status_code == 200 and r.content:
                _PLACEHOLDER_SHA256.add(hashlib.sha256(r.content).hexdigest())
        except Exception as e:
            print(f"[YS IMAGE] 代替画像の確認に失敗（既知の値だけで判定） {type(e).__name__}", flush=True)
    return _PLACEHOLDER_SHA256


def measure(url: str, get: Optional[Callable] = None) -> Tuple[bool, str]:
    """(使えるか, 理由)。url の画像を取得して実寸を測る。"""
    get = get or requests.get
    try:
        r = get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=YS_IMAGE_TIMEOUT_SEC)
    except Exception as e:
        return False, f"取得失敗 {type(e).__name__}"
    if r.status_code != 200:
        return False, f"HTTP {r.status_code}"
    body = r.content or b""
    if not body:
        return False, "空の応答"
    if hashlib.sha256(body).hexdigest() in _placeholders(get):
        return False, "代替画像（画像なし）"
    try:
        img = Image.open(BytesIO(body))
        img.load()          # 途中で切れた・壊れた画像はここで例外
        w, h = img.size
    except Exception as e:
        return False, f"画像として読めない {type(e).__name__}"
    if max(w, h) < YS_IMAGE_MIN_PX:
        return False, f"{w}x{h}（長い辺 {YS_IMAGE_MIN_PX}px 未満）"
    return True, f"{w}x{h}"


def select_ys_images(srcs: List[str], limit: int, get: Optional[Callable] = None,
                     clock: Callable[[], float] = time.monotonic) -> List[str]:
    """
    出品に使う画像の URL（実際に測った URL）をページの順のまま最大 limit 枚。
    1商品の確認は YS_IMAGE_TOTAL_SEC まで（画像サーバーが遅い時に出品処理を長く止めない）。
    時間切れの後の写真は使わない（使えた写真が無ければ呼び出し元で出品しない）。
    """
    out: List[str] = []
    deadline = clock() + YS_IMAGE_TOTAL_SEC
    for i, src in enumerate(srcs):
        if len(out) >= limit:
            break
        if clock() > deadline:
            print(f"[YS IMAGE] 確認の時間切れ（{YS_IMAGE_TOTAL_SEC}秒）で残り{len(srcs) - i}枚は使わない", flush=True)
            break
        tried = []
        for url in [u for u in (large_url(src), src) if u]:
            ok, why = measure(url, get)
            tried.append(f"{url.rsplit('/', 2)[-2]}:{why}")
            if ok:
                out.append(url)
                break
        else:
            print(f"[YS IMAGE] 使わない {src} ({' / '.join(tried)})", flush=True)
            continue
        if len(tried) > 1:
            print(f"[YS IMAGE] 元の URL を使う {src} ({' / '.join(tried)})", flush=True)
    return out


def repair_image_urls(urls: List[str], get: Optional[Callable] = None,
                      clock: Callable[[], float] = time.monotonic,
                      replaced_map: Optional[dict] = None) -> Tuple[Optional[List[str]], str]:
    """
    出品済みの画像 URL の並びを、価格更新の 25002（画像の解像度不足）後の修復用に作り直す（2026-12-15）。
    戻り値: (新しい並び, 説明)。修復できない・変える必要がない時は (None, 理由)。
    replaced_map を渡すと {元の URL: 置き換えた URL} を入れる（DB の画像 URL を同じく置き換えるため）。
      - 並び順はそのまま。YS の画像（/i/<サイズ>/）だけを select_ys_images と同じ基準（/i/l/ 優先・実寸・
        代替画像でない）で測り、使える URL に置き換える。使える URL が無い写真だけ外す（代わりの画像は入れない）。
      - YS 以外の URL は測らずにそのまま残す。
      - 確認が時間切れになったら何も変えない（時間切れで写真を外さない）。YS の写真が1枚も使えなければ修復しない。
    """
    get = get or requests.get
    deadline = clock() + YS_IMAGE_TOTAL_SEC
    out: List[str] = []
    replaced = dropped = usable_ys = 0
    for src in urls:
        if not _SIZE_PATH_RE.match(src or ""):
            out.append(src)
            continue
        if clock() > deadline:
            return None, f"確認の時間切れ（{YS_IMAGE_TOTAL_SEC}秒）"
        tried = []
        for url in [u for u in (large_url(src), src) if u]:
            ok, why = measure(url, get)
            tried.append(f"{url.rsplit('/', 2)[-2]}:{why}")
            if ok:
                out.append(url)
                usable_ys += 1
                if url != src:
                    replaced += 1
                    if replaced_map is not None:
                        replaced_map[src] = url
                break
        else:
            dropped += 1
            print(f"[YS IMAGE REPAIR] 外す {src} ({' / '.join(tried)})", flush=True)
    if not usable_ys:
        return None, "使える YS の画像なし"
    if not replaced and not dropped:
        return None, "置き換える画像なし"
    return out, f"置換{replaced}枚・除外{dropped}枚"
