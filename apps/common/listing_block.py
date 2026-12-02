# -*- coding: utf-8 -*-
"""
listing_block.py — eBay のポリシー違反で出品できない商品の控え（trx.listing_block、2026-12-02 偽物ポリシー対策）。

背景（policy_event の Counterfeit items 調査）:
  1) 出品不可flg は trx.vendor_item の行にしか無い。9月の vendor_item 整理で、eBay が偽物として削除した
     5商品の行が無くなり、同じ SKU がまた検索で拾われると出品不可の情報が無い新しい行になる。
  2) 出品不可flg は SKU 単位なので、同じ出品者が別の仕入先（メルカリ・ラクマ・Yahoo!フリマ）に出した同じ商品は
     候補に入る（ラクマのシャネル 11A イヤリングが 11/5 に削除された後、同じ商品の Yahoo!フリマ版を 11/23 に出品した）。

この表は vendor_item の整理・アーカイブの対象外で、削除しない（件数は小さい）。
  - 登録: eBay がポリシー違反で削除した出品（GetItem の削除理由・25097）、新規出品のポリシーNG（25019）、
          出品前の偽物疑い（counterfeit_check・他社モデル名・同一商品）。登録時点の商品名・説明文・画像URLを控える。
  - 照合（publish_ebay.heavy_check_detail の最初）:
      a) 同じ仕入先・同じ SKU が登録済み → 出品しない（vendor_item の行が作り直されても止まる）
      b) 偽物関連（is_counterfeit=1）の登録と「同じ商品」→ 出品しない。
         同じ商品 = 商品名がほぼ同じ（一致率 0.9 以上・商品名の数字がすべて同じ）で、1枚目の画像がほぼ同じ
         （dHash の差 10 以下。画像が取れない時だけ説明文の一致率 0.8 以上）。商品名が同じだけでは止めない
         （型番が同じ別の出品者の商品は、説明文 0.11・画像の差 22 で別の商品になる。12/02 実測）。
登録の失敗はログに出すだけで、出品処理は止めない（毎晩の sync が拾い直す）。
OPS_STATS_DISABLED=1（テスト）の時は登録しない。

2026-12-02 追加（ユーザー指示。調査で見つかった問題の対応）:
  - 解除: 行は消さずに released_at（解除日時）・released_reason（解除理由）・released_by を記録する。解除した行は照合に
    使わない。release() が vendor_item（出品不可flg・出品状況）と控えを1回の処理で戻す（共通処理）。
  - 解除した行は毎晩の取り込みで再登録しない（行が残っているので「未登録」にならない）。解除の後に新しい違反
    （policy_event の発生・再発が解除より後、trx.listings の eBayポリシー削除が解除より後、add() の呼び出し）が
    あった時だけ、解除を取り消して再登録する。
  - vendor_item の「ポリシーNG」は、eBay のポリシー違反（25019・javascript・理由なしの過去分）だけを取り込む。
    評価数・ページ取得の失敗・システムエラー・Item Specifics の不足など違反ではない理由は取り込まない
    （12/02 に既存の 419件を解除。vendor_item の出品状況は変えないので、出品状況が残る間は今までどおり出品しない）。
  - 取り込み元に trx.listings の終了理由（eBay削除(…)・eBayポリシー削除(25097)・IP違反・偽物疑い(手動終了)）を追加。
    価格更新の 25097 で記録と登録の両方が失敗しても拾える。
  - 照合の失敗（DB の障害等）は CHECK_FAILED を返し、呼び出し側は出品せずに次回以降に照合し直す（以前は止めずに出品）。
"""
from __future__ import annotations

import difflib
import io
import os
import re
import threading
import time
import unicodedata
from typing import Dict, List, Optional, Tuple

TABLE = "trx.listing_block"
TITLE_RATIO = 0.9
DESC_RATIO = 0.8
DESC_MIN_LEN = 20
DHASH_MAX_DIFF = 10
CACHE_TTL = 600.0
_NUM_RE = re.compile(r"\d+")
CHECK_FAILED = "照合失敗"   # check() の戻り値の先頭: 照合できなかった（出品しないが、出品不可にもしない）

CREATE_TABLE_SQL = """
IF OBJECT_ID(N'trx.listing_block') IS NULL
BEGIN
    CREATE TABLE trx.listing_block (
        block_id       BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_listing_block PRIMARY KEY,
        vendor_name    NVARCHAR(100)  NOT NULL,
        vendor_item_id NVARCHAR(200)  NOT NULL,
        reason         NVARCHAR(300)  NOT NULL,   -- eBay削除(Counterfeit items) / ポリシーNG(規則名) / NG(偽物疑い): 理由
        is_counterfeit BIT            NOT NULL CONSTRAINT DF_listing_block_cf DEFAULT 0,  -- 1 = 同じ商品の照合に使う
        title_jp       NVARCHAR(400)  NULL,
        description    NVARCHAR(MAX)  NULL,
        price          INT            NULL,
        seller_id      NVARCHAR(200)  NULL,
        image_url1     NVARCHAR(1000) NULL,
        image_dhash    BIGINT         NULL,       -- 1枚目の画像の dHash（照合の時に初めて計算して保存）
        account        NVARCHAR(100)  NULL,
        listing_id     NVARCHAR(128)  NULL,
        source         NVARCHAR(20)   NOT NULL CONSTRAINT DF_listing_block_source DEFAULT N'記録',  -- 記録 / 取り込み
        created_at     DATETIME2(0)   NOT NULL CONSTRAINT DF_listing_block_created DEFAULT SYSDATETIME(),
        host           NVARCHAR(100)  NULL,
        released_at     DATETIME2(0)  NULL,       -- 解除日時（NULL = 有効）
        released_reason NVARCHAR(300) NULL,       -- 解除理由
        released_by     NVARCHAR(100) NULL        -- 解除した人・処理
    );
    CREATE UNIQUE INDEX UX_listing_block_item ON trx.listing_block (vendor_name, vendor_item_id);
END
"""
# 2026-12-02 解除の列（既存の表に足す）
MIGRATE_SQL = """
IF COL_LENGTH(N'trx.listing_block', N'released_at') IS NULL
    ALTER TABLE trx.listing_block ADD released_at DATETIME2(0) NULL, released_reason NVARCHAR(300) NULL,
                                      released_by NVARCHAR(100) NULL;
"""

# 有効な行が既にあれば偽物関連の印だけ足す（理由・控えは最初の登録のまま）。vendor_item の行が無ければ控えは NULL。
# 解除した行なら、新しい違反として解除を取り消し、理由・日時を新しい違反のものにする（2026-12-02）。
# MERGE の WHEN MATCHED は UPDATE を1つしか書けないので、CASE で分ける（右辺は更新前の値を見る）。
ADD_SQL = """
MERGE trx.listing_block WITH (HOLDLOCK) AS t
USING (SELECT ? AS vendor_name, ? AS vendor_item_id, ? AS cf, LEFT(?, 300) AS reason) AS s
   ON t.vendor_name = s.vendor_name AND t.vendor_item_id = s.vendor_item_id
WHEN MATCHED AND (t.released_at IS NOT NULL OR (s.cf = 1 AND t.is_counterfeit = 0)) THEN UPDATE SET
    is_counterfeit = CASE WHEN t.released_at IS NOT NULL THEN s.cf ELSE 1 END,
    reason     = CASE WHEN t.released_at IS NOT NULL THEN s.reason ELSE t.reason END,
    source     = CASE WHEN t.released_at IS NOT NULL THEN N'再登録' ELSE t.source END,
    created_at = CASE WHEN t.released_at IS NOT NULL THEN SYSDATETIME() ELSE t.created_at END,
    released_at = NULL, released_reason = NULL, released_by = NULL
WHEN NOT MATCHED THEN INSERT
    (vendor_name, vendor_item_id, reason, is_counterfeit, title_jp, description, price, seller_id, image_url1,
     account, listing_id, host)
    VALUES (s.vendor_name, s.vendor_item_id, s.reason, s.cf,
            COALESCE(?, (SELECT v.title_jp FROM trx.vendor_item v
                          WHERE v.vendor_name = s.vendor_name AND v.vendor_item_id = s.vendor_item_id)),
            COALESCE(?, (SELECT v.description FROM trx.vendor_item v
                          WHERE v.vendor_name = s.vendor_name AND v.vendor_item_id = s.vendor_item_id)),
            (SELECT v.price FROM trx.vendor_item v
              WHERE v.vendor_name = s.vendor_name AND v.vendor_item_id = s.vendor_item_id),
            (SELECT v.seller_id FROM trx.vendor_item v
              WHERE v.vendor_name = s.vendor_name AND v.vendor_item_id = s.vendor_item_id),
            COALESCE(?, (SELECT v.image_url1 FROM trx.vendor_item v
                          WHERE v.vendor_name = s.vendor_name AND v.vendor_item_id = s.vendor_item_id)),
            ?, ?, ?);
"""

COUNTERFEIT_RE = re.compile(r"counterfeit|偽物|donotsellcounterfeit", re.IGNORECASE)

# 毎晩（db_archive_daily）と初回の取り込み: 記録の経路を通らなかったもの（常駐の在庫管理が古いコードのまま動いている間の
# eBay削除・手動の出品不可など）を控える。登録済みの SKU は変えない（何度実行しても同じ）。
# 解除した行も「登録済み」なので再登録しない。解除より後に新しい違反がある時だけ、解除を取り消す（_REACTIVATE_*）。
_CF_SQL = "CASE WHEN {t} LIKE N'%ounterfeit%' OR {t} LIKE N'%偽物%' THEN 1 ELSE 0 END"
_CF_EVENT = _CF_SQL.format(t="(ISNULL(e.rule_name, N'') + N' ' + ISNULL(e.error_message, N''))")
_CF_ITEM = _CF_SQL.format(t="ISNULL(v.[出品状況詳細], N'')")
_CF_LISTING = _CF_SQL.format(t="l.delete_reason")

# vendor_item の「ポリシーNG」のうち eBay のポリシー違反のもの（25019 の定型文・javascript・理由なしの過去分）。
# それ以外（評価数・ページ取得の失敗・システムエラー・Item Specifics の不足・価格など）は違反ではないので控えない。
POLICY_DETAIL_SQL = ("(ISNULL(LTRIM(RTRIM({d})), N'') = N'' OR {d} LIKE N'%25019%'"
                     " OR {d} LIKE N'%cannot be listed or modified%' OR {d} LIKE N'%javascr%')")
_POLICY_ITEM = POLICY_DETAIL_SQL.format(d="v.[出品状況詳細]")
# 控えの理由（'ポリシーNG: ' + 出品状況詳細）で同じ判定をする（12/02 の一括解除・確認用）
NON_POLICY_BLOCK_WHERE = ("b.reason LIKE N'ポリシーNG: %' AND NOT "
                          + POLICY_DETAIL_SQL.format(d="SUBSTRING(b.reason, 9, 300)"))

# policy_event: eBay削除・新規出品のポリシーNG（アカウント制限を除く）・出品前除外の偽物関連
_PE_SRC = f"""
    SELECT COALESCE(e.vendor_name, (SELECT TOP 1 v2.vendor_name FROM trx.vendor_item v2
                                     WHERE v2.vendor_item_id = e.vendor_item_id)) AS vendor_name,
           e.vendor_item_id, e.account, e.listing_id, e.first_at, e.last_at,
           LEFT(CASE e.category WHEN N'eBay削除' THEN N'eBay削除(' + ISNULL(e.rule_name, e.error_code) + N')'
                                WHEN N'新規出品' THEN N'ポリシーNG(' + ISNULL(e.rule_name, e.error_code) + N')'
                                ELSE N'NG(偽物疑い): ' + ISNULL(e.error_message, N'') END, 300) AS reason,
           CASE WHEN e.category = N'出品前除外' THEN 1
                ELSE {_CF_EVENT} END AS cf,
           ROW_NUMBER() OVER (PARTITION BY e.vendor_item_id ORDER BY e.first_at) AS rn,
           ROW_NUMBER() OVER (PARTITION BY e.vendor_item_id ORDER BY e.last_at DESC) AS rn_last
      FROM trx.policy_event e
     WHERE e.vendor_item_id <> N'(アカウント単位)'
       AND (e.category = N'eBay削除'
            OR (e.category = N'新規出品' AND e.result = N'ポリシーNG（出品不可）' AND e.judgement <> N'アカウント制限')
            OR (e.category = N'出品前除外' AND e.error_code IN (N'偽物疑い', N'他社モデル名', N'同一商品')))
"""

# trx.listings: eBay のポリシー削除で終わった出品（GetItem の削除理由・価格更新の 25097・旧「IP違反」・手動の偽物疑い）。
# 価格更新の 25097 は出品状況を変えないので、policy_event の記録と控えの登録が両方失敗しても、ここで拾える。
_LS_SRC = f"""
    SELECT l.vendor_name, l.vendor_item_id, l.account, l.listing_id,
           COALESCE(l.deleted_at, l.error_at, l.start_time) AS at,
           LEFT(CASE WHEN l.delete_reason LIKE N'eBay削除(%' THEN l.delete_reason
                     WHEN l.delete_reason LIKE N'偽物疑い%' THEN N'NG(偽物疑い): ' + l.delete_reason
                     ELSE N'eBay削除(終了理由: ' + l.delete_reason + N')' END, 300) AS reason,
           CASE WHEN l.delete_reason LIKE N'偽物疑い%' THEN 1 ELSE {_CF_LISTING} END AS cf,
           ROW_NUMBER() OVER (PARTITION BY l.vendor_name, l.vendor_item_id
                              ORDER BY COALESCE(l.deleted_at, l.error_at, l.start_time)) AS rn,
           ROW_NUMBER() OVER (PARTITION BY l.vendor_name, l.vendor_item_id
                              ORDER BY COALESCE(l.deleted_at, l.error_at, l.start_time) DESC) AS rn_last
      FROM trx.listings l
     WHERE l.vendor_name IS NOT NULL AND l.vendor_item_id IS NOT NULL
       AND (l.delete_reason LIKE N'eBay削除(%' OR l.delete_reason LIKE N'eBayポリシー削除%'
            OR l.delete_reason = N'IP違反' OR l.delete_reason LIKE N'偽物疑い(手動終了)%')
"""

_REACTIVATE_SET = """
   SET released_at = NULL, released_reason = NULL, released_by = NULL,
       reason = x.reason, is_counterfeit = x.cf, source = N'再登録', created_at = x.{at}
  FROM trx.listing_block b
  JOIN ({src}) x ON b.vendor_name = x.vendor_name AND b.vendor_item_id = x.vendor_item_id
 WHERE x.rn_last = 1 AND b.released_at IS NOT NULL AND x.{at} > b.released_at
"""

SYNC_SQLS = (
    ("policy_event", f"""
INSERT INTO trx.listing_block (vendor_name, vendor_item_id, reason, is_counterfeit, title_jp, description, price,
                               seller_id, image_url1, account, listing_id, source, created_at)
SELECT x.vendor_name, x.vendor_item_id, x.reason, x.cf, v.title_jp, v.description, v.price, v.seller_id, v.image_url1,
       x.account, x.listing_id, N'取り込み', x.first_at
  FROM ({_PE_SRC}) x
  LEFT JOIN trx.vendor_item v ON v.vendor_name = x.vendor_name AND v.vendor_item_id = x.vendor_item_id
 WHERE x.rn = 1 AND x.vendor_name IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM trx.listing_block b
                    WHERE b.vendor_name = x.vendor_name AND b.vendor_item_id = x.vendor_item_id)
"""),
    ("listings", f"""
INSERT INTO trx.listing_block (vendor_name, vendor_item_id, reason, is_counterfeit, title_jp, description, price,
                               seller_id, image_url1, account, listing_id, source, created_at)
SELECT x.vendor_name, x.vendor_item_id, x.reason, x.cf, v.title_jp, v.description, v.price, v.seller_id, v.image_url1,
       x.account, x.listing_id, N'取り込み', x.at
  FROM ({_LS_SRC}) x
  LEFT JOIN trx.vendor_item v ON v.vendor_name = x.vendor_name AND v.vendor_item_id = x.vendor_item_id
 WHERE x.rn = 1
   AND NOT EXISTS (SELECT 1 FROM trx.listing_block b
                    WHERE b.vendor_name = x.vendor_name AND b.vendor_item_id = x.vendor_item_id)
"""),
    # vendor_item: 出品状況が NG(偽物疑い)・NG(eBay削除)・ポリシーNG（違反のものだけ）の商品（記録の経路が無かった過去分・
    # 手動の出品不可）。出品状況には日時が無いので、解除した行の再登録はしない（新しい違反は policy_event・listings で拾う）。
    ("vendor_item", f"""
INSERT INTO trx.listing_block (vendor_name, vendor_item_id, reason, is_counterfeit, title_jp, description, price,
                               seller_id, image_url1, source, created_at)
SELECT v.vendor_name, v.vendor_item_id,
       LEFT(v.[出品状況] + N': ' + ISNULL(v.[出品状況詳細], N''), 300),
       CASE WHEN v.[出品状況] = N'NG(偽物疑い)' THEN 1
            ELSE {_CF_ITEM} END,
       v.title_jp, v.description, v.price, v.seller_id, v.image_url1, N'取り込み',
       COALESCE(v.last_checked_at, SYSDATETIME())
  FROM trx.vendor_item v
 WHERE (v.[出品状況] IN (N'NG(偽物疑い)', N'NG(eBay削除)')
        OR (v.[出品状況] = N'ポリシーNG' AND {_POLICY_ITEM}))
   AND NOT EXISTS (SELECT 1 FROM trx.listing_block b
                    WHERE b.vendor_name = v.vendor_name AND b.vendor_item_id = v.vendor_item_id)
"""),
    ("再登録(policy_event)", "UPDATE b" + _REACTIVATE_SET.format(src=_PE_SRC, at="last_at")),
    ("再登録(listings)", "UPDATE b" + _REACTIVATE_SET.format(src=_LS_SRC, at="at")),
)


def sync(conn, log=print) -> dict:
    """記録の経路を通らなかった出品不可の商品を控える（毎晩・初回の取り込み）。失敗してもログだけ。"""
    out = {}
    cur = conn.cursor()
    for label, sql in SYNC_SQLS:
        try:
            cur.execute(sql)
            out[label] = max(cur.rowcount, 0)
            conn.commit()
        except Exception as e:
            conn.rollback()
            out[label] = None
            log(f"[LISTING_BLOCK] {label} の取り込みに失敗（処理は続ける） {type(e).__name__}: {e}")
    log("[LISTING_BLOCK] 出品できない商品の控え: "
        + " / ".join(f"{k} {v if v is not None else '失敗'}件" for k, v in out.items()))
    _invalidate()
    return out


def _disabled() -> bool:
    return os.environ.get("OPS_STATS_DISABLED") == "1"


def _host() -> str:
    try:
        from apps.adapters.rakuma_outage import worker_host
        return worker_host()[:100]
    except Exception:
        return ""


def is_counterfeit_reason(*texts: Optional[str]) -> bool:
    return any(COUNTERFEIT_RE.search(t or "") for t in texts)


def add(vendor_name: Optional[str], vendor_item_id: str, reason: str, *, is_counterfeit: bool,
        account: Optional[str] = None, listing_id: Optional[str] = None, title_jp: Optional[str] = None,
        description: Optional[str] = None, image_url1: Optional[str] = None, conn=None) -> bool:
    """1商品を登録する（登録済みなら偽物関連の印だけ足す）。失敗してもログだけ。"""
    if _disabled() or not vendor_item_id:
        return False
    try:
        own = conn is None
        if own:
            from apps.common.utils import get_sql_server_connection
            conn = get_sql_server_connection()
        try:
            cur = conn.cursor()
            vn = vendor_name
            if not vn:
                cur.execute("SELECT TOP 1 vendor_name FROM trx.vendor_item WHERE vendor_item_id = ?", vendor_item_id)
                r = cur.fetchone()
                vn = r[0] if r else "(不明)"
            cf = 1 if is_counterfeit else 0
            cur.execute(ADD_SQL, (vn, vendor_item_id, cf, str(reason or "")[:300],
                                  title_jp or None, description or None, image_url1 or None,
                                  account, str(listing_id) if listing_id else None, _host()))
            if own:
                conn.commit()
        finally:
            if own:
                conn.close()
        _invalidate()
        print(f"[LISTING_BLOCK] 登録 {vn} {vendor_item_id} 偽物関連={cf} {str(reason)[:120]}", flush=True)
        return True
    except Exception as e:
        print(f"[LISTING_BLOCK] 登録に失敗（処理は続ける） {vendor_name} {vendor_item_id} {type(e).__name__}: {e}",
              flush=True)
        return False


# ------------------------------------------------------------------
# 照合
# ------------------------------------------------------------------
_lock = threading.Lock()
_cache: Dict[str, object] = {"at": 0.0, "skus": {}, "cf": []}


def _invalidate() -> None:
    _cache["at"] = 0.0


def norm_text(s: Optional[str]) -> str:
    s = unicodedata.normalize("NFKC", s or "").lower()
    return re.sub(r"[\s　]+", "", s)


def _load(conn) -> Tuple[Dict[Tuple[str, str], tuple], List[tuple]]:
    with _lock:
        if time.time() - float(_cache["at"]) < CACHE_TTL:
            return _cache["skus"], _cache["cf"]  # type: ignore[return-value]
        cur = conn.cursor()
        cur.execute(f"""SELECT block_id, vendor_name, vendor_item_id, reason, is_counterfeit, title_jp, description,
                               image_url1, image_dhash, created_at FROM {TABLE} WHERE released_at IS NULL""")
        skus: Dict[Tuple[str, str], tuple] = {}
        cf: List[tuple] = []
        for r in cur.fetchall():
            skus[(r[1], r[2])] = (r[0], r[3], r[9])
            if r[4] and r[5]:
                bt = norm_text(r[5])
                # 登録側の商品名の解析（b2j）は1回だけ作って使い回す（照合ごとに作ると候補1件あたり数ミリ秒かかる）
                sm = difflib.SequenceMatcher(None)
                sm.set_seq2(bt)
                cf.append((r[0], r[1], r[2], r[3], bt, norm_text(r[6]), r[7], r[8], sm))
        _cache.update(at=time.time(), skus=skus, cf=cf)
        return skus, cf


def dhash(url: Optional[str], timeout: float = 15.0) -> Optional[int]:
    """画像の dHash（64bit）。取れなければ None。"""
    if not url:
        return None
    try:
        import requests
        from PIL import Image
        b = requests.get(url, timeout=timeout).content
        im = Image.open(io.BytesIO(b)).convert("L").resize((9, 8))
        px = list(im.tobytes())
        v = 0
        for row in range(8):
            for col in range(8):
                v = (v << 1) | (1 if px[row * 9 + col] > px[row * 9 + col + 1] else 0)
        # SQL Server の BIGINT（符号付き）に入れる
        return v - (1 << 64) if v >= (1 << 63) else v
    except Exception:
        return None


def _hamming(a: int, b: int) -> int:
    return bin((a ^ b) & ((1 << 64) - 1)).count("1")


def check(conn, vendor_name: str, vendor_item_id: str, title_jp: str, description: str,
          image_urls: Optional[List[str]] = None) -> Optional[Tuple[str, str, bool]]:
    """
    出品してよいか。だめなら (出品状況, 理由, 偽物関連か) を返す。
    照合に失敗した時（DB の障害等）は (CHECK_FAILED, 理由, False)。呼び出し側は出品せず、出品不可にもせず、
    次回以降に照合し直す（2026-12-02。以前は None を返して止めずに出品していた）。
    """
    try:
        skus, cf = _load(conn)
        hit = skus.get((vendor_name, vendor_item_id))
        if hit:
            reason = str(hit[1])
            head = ("NG(eBay削除)" if reason.startswith("eBay削除")
                    else "ポリシーNG" if reason.startswith("ポリシーNG") else "NG(偽物疑い)")
            when = hit[2].strftime("%Y-%m-%d") if hit[2] else ""
            return head, f"出品できない商品として登録済み（{when} {reason}）"[:1000], is_counterfeit_reason(reason)
        t = norm_text(title_jp)
        if not t or not cf:
            return None
        d = norm_text(description)
        my_hash: Optional[int] = None
        my_hash_done = False
        lt = len(t)
        for block_id, bvn, bid, reason, bt, bd, burl, bhash, sm in cf:
            if bvn == vendor_name and bid == vendor_item_id:
                continue
            if 2.0 * min(lt, len(bt)) / (lt + len(bt)) < TITLE_RATIO:   # 長さだけで一致率 0.9 に届かない
                continue
            sm.set_seq1(t)
            if sm.real_quick_ratio() < TITLE_RATIO or sm.quick_ratio() < TITLE_RATIO or sm.ratio() < TITLE_RATIO:
                continue
            tr = sm.ratio()
            # 商品名の数字（型番・カード番号・刻印）が違えば別の商品（同じショップの定型の商品名・説明文の
            # 別のカードを同じ商品にしないため。12/02 ポケモンカードのプロモ {019/025} と {009/025} で確認）
            if _NUM_RE.findall(t) != _NUM_RE.findall(bt):
                continue
            dr = None
            if len(d) >= DESC_MIN_LEN and len(bd) >= DESC_MIN_LEN:
                dr = difflib.SequenceMatcher(None, d, bd).ratio()
            # 画像が両方取れれば画像で決める（説明文は同じ出品者の定型文で一致することがある）。
            # 取れない時だけ説明文で決める。
            if not my_hash_done:
                my_hash = dhash((image_urls or [None])[0])
                my_hash_done = True
            if bhash is None and burl:
                bhash = dhash(burl)
                if bhash is not None:
                    _save_hash(conn, block_id, bhash)
            hd = _hamming(my_hash, bhash) if my_hash is not None and bhash is not None else None
            if hd is not None:
                same = hd <= DHASH_MAX_DIFF
            else:
                same = dr is not None and dr >= DESC_RATIO
            print(f"[LISTING_BLOCK] 商品名が近い登録 {bvn} {bid} 商品名{tr:.2f} 説明文{'' if dr is None else f'{dr:.2f}'} "
                  f"画像の差{'' if hd is None else hd} → {'同じ商品' if same else '別の商品'}", flush=True)
            if same:
                detail = (f"eBay の偽物関連の違反と同じ商品（{bvn} {bid}・{reason}。商品名{tr:.2f}"
                          + (f"・説明文{dr:.2f}" if dr is not None else "")
                          + (f"・画像の差{hd}" if hd is not None else "") + "）")
                return "NG(偽物疑い)", detail[:1000], True
        return None
    except Exception as e:
        msg = f"出品できない商品の控えと照合できない {type(e).__name__}: {e}"
        print(f"[LISTING_BLOCK] 照合に失敗（出品せず次回以降に照合し直す） {vendor_name} {vendor_item_id} "
              f"{type(e).__name__}: {e}", flush=True)
        return CHECK_FAILED, msg[:1000], False


def _save_hash(conn, block_id: int, h: int) -> None:
    if _disabled():
        return
    try:
        cur = conn.cursor()
        cur.execute(f"UPDATE {TABLE} SET image_dhash = ? WHERE block_id = ? AND image_dhash IS NULL", h, block_id)
        conn.commit()
    except Exception as e:
        print(f"[LISTING_BLOCK] 画像の控えの保存に失敗（処理は続ける） block_id={block_id} {type(e).__name__}: {e}",
              flush=True)


# ------------------------------------------------------------------
# 解除（2026-12-02）
# ------------------------------------------------------------------
# 控えに関係する出品状況。解除の時はこれらだけ戻す（NG(危険素材) など別の理由の出品不可は変えない）。
RELEASABLE_STATUSES = ("ポリシーNG", "NG(偽物疑い)", "NG(eBay削除)", "NG(ブランド不一致)", "NG(ノベルティ)")

_RELEASE_BLOCK_SQL = f"""
UPDATE {TABLE} SET released_at = SYSDATETIME(), released_reason = LEFT(?, 300), released_by = LEFT(?, 100)
 WHERE vendor_name = ? AND vendor_item_id = ? AND released_at IS NULL
"""
_ST_LIST = ", ".join(f"N'{s}'" for s in RELEASABLE_STATUSES)
# 出品状況が控えに関係するもの → 出品不可flg=0・出品状況/詳細を空に。
# 出品状況が「出品」（価格更新の 25097 は出品状況を変えずに flg だけ 1 にする）・空 → flg だけ 0 に。
_RELEASE_ITEM_SQL = f"""
UPDATE trx.vendor_item
   SET [出品不可flg] = 0,
       [出品状況]     = CASE WHEN [出品状況] IN ({_ST_LIST}) THEN NULL ELSE [出品状況] END,
       [出品状況詳細] = CASE WHEN [出品状況] IN ({_ST_LIST}) THEN NULL ELSE [出品状況詳細] END,
       last_ng_at     = CASE WHEN [出品状況] IN ({_ST_LIST}) THEN NULL ELSE last_ng_at END
 WHERE vendor_name = ? AND vendor_item_id = ?
   AND ([出品状況] IN ({_ST_LIST}) OR [出品状況] IS NULL OR [出品状況] = N'出品')
"""
_ITEM_STATUS_SQL = "SELECT [出品状況], [出品不可flg] FROM trx.vendor_item WHERE vendor_name = ? AND vendor_item_id = ?"


def release(conn, items, reason: str, *, by: Optional[str] = None, reset_vendor_item: bool = True) -> dict:
    """
    出品不可を解除する共通処理（プログラム修正・誤判定の解消の後に使う）。items は [(仕入先, SKU), ...]。
      - trx.listing_block: 行は消さずに解除日時・解除理由・解除した人を記録する（照合に使わない・毎晩の取り込みでも
        再登録しない。解除より後に新しい違反があれば再登録される）。
      - reset_vendor_item=True: trx.vendor_item の出品不可flg を 0、控えに関係する出品状況（RELEASABLE_STATUSES）を空にする。
        別の理由の出品不可（NG(危険素材) 等）の商品は vendor_item を変えず、戻り値の skipped に入れる。
      - 両方を1つのトランザクションで行う（途中で失敗したら両方戻す）。失敗は例外にする（手動の操作のため）。
    """
    by = (by or _host() or "manual")[:100]
    out = {"block": 0, "vendor_item": 0, "skipped": []}
    try:
        cur = conn.cursor()
        for vn, sku in items:
            cur.execute(_RELEASE_BLOCK_SQL, (reason, by, vn, sku))
            out["block"] += max(cur.rowcount, 0)
            if not reset_vendor_item:
                continue
            cur.execute(_RELEASE_ITEM_SQL, (vn, sku))
            n = max(cur.rowcount, 0)
            out["vendor_item"] += n
            if n == 0:
                cur.execute(_ITEM_STATUS_SQL, (vn, sku))
                r = cur.fetchone()
                if r is not None:
                    out["skipped"].append((vn, sku, r[0], r[1]))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    _invalidate()
    print(f"[LISTING_BLOCK] 解除 {len(items)}件 控え {out['block']}件 vendor_item {out['vendor_item']}件 "
          f"変更しなかった vendor_item {len(out['skipped'])}件（{reason[:80]}）", flush=True)
    return out


def ensure_schema(conn) -> None:
    """表・解除の列が無ければ作る。"""
    cur = conn.cursor()
    cur.execute(CREATE_TABLE_SQL)
    cur.execute(MIGRATE_SQL)
    conn.commit()


if __name__ == "__main__":
    # 手動の操作:
    #   python -m apps.common.listing_block sync                       毎晩の取り込みを今すぐ行う
    #   python -m apps.common.listing_block release 仕入先 SKU 解除理由  1商品の出品不可を解除（vendor_item も戻す）
    import sys
    from apps.common.utils import get_sql_server_connection
    _conn = get_sql_server_connection()
    try:
        if len(sys.argv) >= 2 and sys.argv[1] == "sync":
            print(sync(_conn))
        elif len(sys.argv) >= 5 and sys.argv[1] == "release":
            print(release(_conn, [(sys.argv[2], sys.argv[3])], sys.argv[4], by="manual"))
        else:
            print(__doc__)
    finally:
        _conn.close()
