# -*- coding: utf-8 -*-
"""
policy_event.py — eBay のポリシー関連エラーの履歴（trx.policy_event）を記録する（2026-12-01）。

月単位でポリシー違反の発生状況を後から調べられるよう、次の3つを1件1行で長期間（解決後400日）残す。
  - 新規出品     : publish_ebay の出品失敗が確定した 25019・説明文の javascript（ポリシーNG）と、アカウントの出品制限
  - 価格更新     : 価格更新の 25019（出品は維持して再試行する）
  - eBay削除     : eBay がポリシー違反で削除した出品を DB に反映した時（GetItem の削除理由・価格更新の 25097）
  - 出品前除外   : 出品前の判定で出品しなかった商品（2026-12-02。偽物疑い・他社モデル名・ブランド不一致・同一商品・登録済み）。
                   account は出品しようとしたアカウント、judgement は「出品前判定」、記録と同時に解決。
eBay削除・新規出品のポリシーNG・出品前除外の偽物関連は trx.listing_block にも控える（apps/common/listing_block.py）。

重複集計の防止:
  - 同じ (区分, アカウント, SKU, listing_id, エラー番号) の未解決の行があれば、新しい行を作らず
    最後の日時・回数・エラー内容だけ更新する（再試行・次のサイクルの失敗は同じ1件）。
  - 新規出品のアカウント制限は、商品ではなくアカウントのエラーなので SKU を問わずアカウントごとに1件にする
    （SKU 列は ACCOUNT_LEVEL_SKU、失敗した商品の SKU はエラー内容の先頭）。そのアカウントで出品できたら解決。
  - 解決した後に同じエラーが起きた時は新しい1件にする。
  - 複数のPCから同時に記録しても、MERGE（HOLDLOCK）と未解決の行だけの一意インデックスで1行にする。
    一意インデックスの重複エラーになった時（ごくまれ）は、もう一度 MERGE して更新に回す。

判定（judgement）: 25019 は商品の違反とアカウントの制限で同じ文言になり、一時的なこともあるため断定しない。
  - 確定違反       : eBay が削除した（GetItem の削除理由・25097）、説明文の javascript（必ず拒否される）
  - 違反の疑い     : 25019（アカウント制限の文言が無いもの）
  - アカウント制限 : 25019 で「restricted your ability to list」「Tutorial_Block」を含むもの
  - 一時的         : 違反の疑いの価格更新が、その後に同じ出品で通ったもの（解決時に付け替える）
  - 不明           : 上のどれとも判断できないもの

記録の失敗（表が無い・DB 接続失敗など）は1行ログに出すだけで、出品・価格更新・出品終了の処理は止めない。
環境変数 OPS_STATS_DISABLED=1 の時は DB に書かない（apps/tests/__init__.py が設定する。テストで本番DBに書かないため）。
新しい通知・定期集計はしない。解決の付け替えと400日の削除は db_archive_daily（毎晩23:00）が resolve_and_purge() で行う。
"""
from __future__ import annotations

import os
import re
from typing import Optional

from apps.common.utils import get_sql_server_connection

TABLE = "trx.policy_event"
KEEP_DAYS = 400

CATEGORY_PUBLISH = "新規出品"
CATEGORY_PRICE = "価格更新"
CATEGORY_REMOVED = "eBay削除"
# 2026-12-02: 出品前の判定で出品しなかった商品（偽物疑い・他社モデル名・ブランド不一致・同じ商品の違反歴）。
# eBay のエラーではないが、偽物ポリシー対策の効果（eBay削除・新規出品の拒否が減ったか）と並べて月ごとに数えるため記録する。
CATEGORY_PRECHECK = "出品前除外"

JUDGE_CONFIRMED = "確定違反"
JUDGE_SUSPECTED = "違反の疑い"
JUDGE_ACCOUNT = "アカウント制限"
JUDGE_TRANSIENT = "一時的"
JUDGE_UNKNOWN = "不明"
JUDGE_PRECHECK = "出品前判定"   # 出品前除外の判定（eBay には出していない）

RESULT_POLICY_NG = "ポリシーNG（出品不可）"
RESULT_PUBLISH_FAILED = "出品失敗（候補に戻して後日再試行）"
RESULT_ACCOUNT_BLOCKED = "出品停止（アカウントの当日の出品を終了）"
RESULT_PRICE_PENDING = "出品維持・再試行中"
RESULT_PRICE_OK = "価格更新成功で解消"
RESULT_REMOVED = "eBay削除・終了確認・DB反映済み"
RESULT_PRECHECK = "出品前に除外（出品不可）"
# 出品前除外のうち、trx.listing_block に偽物関連として控える判定（error_code）
PRECHECK_COUNTERFEIT_CODES = ("偽物疑い", "他社モデル名", "同一商品")

# 新規出品のアカウント制限は商品ではなくアカウント単位のエラーなので、商品ごとに数えず、アカウントごとに1件にする
# （SKU の代わりにこの値を使い、失敗した商品の SKU はエラー内容の先頭に残す。11/3 BUZZ は 2,729商品が同じ制限で失敗した）
ACCOUNT_LEVEL_SKU = "(アカウント単位)"

# アカウント制限の文言（publish_ebay.ACCOUNT_RESTRICTION_MARKERS と同じ。2026-11-03 BUZZ で実測）
ACCOUNT_RESTRICTION_MARKERS = ("restricted your ability to list", "Tutorial_Block")
# eBay の規則名（parameters の LP_KWS_LikeNew・PI_APW_AnimalProduct_General・Tutorial_Block_7D_NR 等）。
# 数字で始まる制限名（10_Day_Issue_736_Restriction。2026-12-04 BUZZ）も取る（数字の後は _ と英字で始まる語）。
RULE_NAME_RE = re.compile(r"\b(?:[A-Z]{2,4}_[A-Za-z0-9]+(?:_[A-Za-z0-9]+)*|Tutorial_Block_[A-Za-z0-9_]+"
                          r"|\d+_[A-Za-z][A-Za-z0-9]*(?:_[A-Za-z0-9]+)+)\b")

CREATE_TABLE_SQL = """
IF OBJECT_ID(N'trx.policy_event') IS NULL
BEGIN
    CREATE TABLE trx.policy_event (
        event_id       BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_policy_event PRIMARY KEY,
        category       NVARCHAR(20)   NOT NULL,   -- 新規出品 / 価格更新 / eBay削除 / 出品前除外
        judgement      NVARCHAR(20)   NOT NULL,   -- 確定違反 / 違反の疑い / アカウント制限 / 一時的 / 不明
        account        NVARCHAR(100)  NOT NULL,
        vendor_name    NVARCHAR(100)  NULL,
        vendor_item_id NVARCHAR(200)  NOT NULL,   -- SKU
        listing_id     NVARCHAR(128)  NULL,       -- 新規出品は NULL
        preset         NVARCHAR(200)  NULL,       -- 記録した時点の値
        title_en       NVARCHAR(510)  NULL,       -- 記録した時点の英語タイトル
        error_code     NVARCHAR(30)   NOT NULL,   -- 25019 / 25097 / javascript / eBay削除 等
        rule_name      NVARCHAR(200)  NULL,       -- eBay の規則名・ポリシー名
        error_message  NVARCHAR(1000) NULL,       -- 最後のエラー内容（説明文を含む）
        result         NVARCHAR(200)  NULL,       -- 処理結果
        first_at       DATETIME2(0)   NOT NULL,
        last_at        DATETIME2(0)   NOT NULL,
        occurrences    INT            NOT NULL CONSTRAINT DF_policy_event_occ DEFAULT 1,
        resolved_at    DATETIME2(0)   NULL,       -- NULL = 継続中（400日の削除の対象外）
        host           NVARCHAR(100)  NULL,       -- 記録したPC
        source         NVARCHAR(20)   NOT NULL CONSTRAINT DF_policy_event_source DEFAULT N'記録',  -- 記録 / 取り込み
        note           NVARCHAR(400)  NULL
    );
    -- 未解決の同じエラーは1行だけ（複数PCからの同時登録の重複防止）
    CREATE UNIQUE INDEX UX_policy_event_open ON trx.policy_event
        (category, account, vendor_item_id, listing_id, error_code) WHERE resolved_at IS NULL;
    CREATE INDEX IX_policy_event_first_at ON trx.policy_event (first_at);
    CREATE INDEX IX_policy_event_listing ON trx.policy_event (account, listing_id) WHERE resolved_at IS NULL;
END
"""

# 未解決の同じエラーがあれば更新、無ければ新しい行（resolve=1 なら記録と同時に解決にする）
MERGE_SQL = """
MERGE trx.policy_event WITH (HOLDLOCK) AS t
USING (SELECT ? AS category, ? AS account, ? AS vendor_item_id, ? AS listing_id, ? AS error_code) AS s
   ON t.category = s.category AND t.account = s.account AND t.vendor_item_id = s.vendor_item_id
  AND ((t.listing_id = s.listing_id) OR (t.listing_id IS NULL AND s.listing_id IS NULL))
  AND t.error_code = s.error_code AND t.resolved_at IS NULL
WHEN MATCHED THEN UPDATE SET
    judgement = ?, rule_name = COALESCE(?, t.rule_name), error_message = ?, result = ?,
    last_at = SYSDATETIME(), occurrences = t.occurrences + 1,
    resolved_at = CASE WHEN ? = 1 THEN SYSDATETIME() END, host = ?
WHEN NOT MATCHED THEN INSERT
    (category, judgement, account, vendor_name, vendor_item_id, listing_id, preset, title_en, error_code, rule_name,
     error_message, result, first_at, last_at, occurrences, resolved_at, host)
    VALUES (s.category, ?, s.account, ?, s.vendor_item_id, s.listing_id,
            COALESCE(?, (SELECT TOP 1 v.preset FROM trx.vendor_item v
                          WHERE v.vendor_item_id = s.vendor_item_id AND (? IS NULL OR v.vendor_name = ?))),
            COALESCE(?, (SELECT TOP 1 v.title_en FROM trx.vendor_item v
                          WHERE v.vendor_item_id = s.vendor_item_id AND (? IS NULL OR v.vendor_name = ?))),
            s.error_code, ?, ?, ?, SYSDATETIME(), SYSDATETIME(), 1,
            CASE WHEN ? = 1 THEN SYSDATETIME() END, ?);
"""

# 価格更新が通った: その出品の未解決の価格更新の行を解決にする（違反の疑いは一時的に付け替える）
RESOLVE_PRICE_OK_SQL = f"""
UPDATE trx.policy_event
   SET resolved_at = SYSDATETIME(), result = N'{RESULT_PRICE_OK}',
       judgement = CASE WHEN judgement = N'{JUDGE_SUSPECTED}' THEN N'{JUDGE_TRANSIENT}' ELSE judgement END
 WHERE account = ? AND listing_id = ? AND category = N'{CATEGORY_PRICE}' AND resolved_at IS NULL
"""

# eBay 削除を DB に反映した: 同じ出品の未解決の価格更新の行を「出品終了」で解決にする
RESOLVE_PRICE_ENDED_SQL = f"""
UPDATE trx.policy_event
   SET resolved_at = SYSDATETIME(), result = LEFT(N'出品終了（' + ? + N'）', 200)
 WHERE account = ? AND listing_id = ? AND category = N'{CATEGORY_PRICE}' AND resolved_at IS NULL
"""

SET_RESULT_SQL = f"""
UPDATE trx.policy_event SET result = LEFT(?, 200)
 WHERE event_id = (SELECT MAX(event_id) FROM trx.policy_event
                    WHERE category = ? AND account = ? AND vendor_item_id = ?)
"""

# 毎晩の付け替え（db_archive_daily）。記録の時点で解決できなかったもの（別の経路の出品終了など）を事実で解決にする。
NIGHTLY_SQLS = (
    # 価格更新: 出品が終了した（どの経路でも）→ 終了日時と終了理由で解決
    ("価格更新・出品終了", f"""
UPDATE e SET resolved_at = ISNULL(l.deleted_at, SYSDATETIME()),
             result = LEFT(N'出品終了（' + ISNULL(l.delete_reason, N'理由なし') + N'）', 200)
  FROM trx.policy_event e
  JOIN trx.listings l ON l.account = e.account AND l.listing_id = e.listing_id
 WHERE e.category = N'{CATEGORY_PRICE}' AND e.resolved_at IS NULL AND l.is_deleted = 1
"""),
    # 価格更新: 出品中で、価格更新の失敗の記録が消えた（＝その後に価格更新が通った）→ 解消
    ("価格更新・成功", f"""
UPDATE e SET resolved_at = SYSDATETIME(), result = N'{RESULT_PRICE_OK}',
             judgement = CASE WHEN e.judgement = N'{JUDGE_SUSPECTED}' THEN N'{JUDGE_TRANSIENT}' ELSE e.judgement END
  FROM trx.policy_event e
  JOIN trx.listings l ON l.account = e.account AND l.listing_id = e.listing_id
 WHERE e.category = N'{CATEGORY_PRICE}' AND e.resolved_at IS NULL AND l.is_deleted = 0 AND l.error_message IS NULL
"""),
    # 新規出品（出品失敗・出品停止で候補に戻したもの）: 同じアカウントで後から出品できた → 解消
    #   アカウント制限はそのアカウントの出品、それ以外は同じ商品の出品
    ("新規出品・解消", f"""
UPDATE e SET resolved_at = SYSDATETIME(),
             result = LEFT(e.result + N' → その後 出品できたため解消', 200)
  FROM trx.policy_event e
 WHERE e.category = N'{CATEGORY_PUBLISH}' AND e.resolved_at IS NULL
   AND EXISTS (SELECT 1 FROM trx.listings l
                WHERE l.account = e.account AND l.start_time > e.last_at
                  AND (e.judgement = N'{JUDGE_ACCOUNT}' OR l.vendor_item_id = e.vendor_item_id))
"""),
)
PURGE_SQL = f"DELETE FROM trx.policy_event WHERE resolved_at < DATEADD(DAY, -{KEEP_DAYS}, SYSDATETIME())"


def _disabled() -> bool:
    return os.environ.get("OPS_STATS_DISABLED") == "1"


def _host() -> str:
    from apps.adapters.rakuma_outage import worker_host
    return worker_host()


def is_account_restriction(text: str) -> bool:
    return any(m in (text or "") for m in ACCOUNT_RESTRICTION_MARKERS)


def judge(error_code: str, text: str) -> str:
    """エラー番号と内容（説明文を含む）から判定を決める。"""
    code = str(error_code or "")
    if code == "25019":
        return JUDGE_ACCOUNT if is_account_restriction(text) else JUDGE_SUSPECTED
    if code in ("25097", "javascript", "eBay削除"):
        return JUDGE_CONFIRMED
    return JUDGE_UNKNOWN


def rule_names(text: str) -> Optional[str]:
    found = []
    for m in RULE_NAME_RE.findall(text or ""):
        if m not in found:
            found.append(m)
    return ", ".join(found)[:200] or None


def record(category: str, account: str, vendor_item_id: str, error_code: str, error_message: str, *,
           result: str, vendor_name: Optional[str] = None, listing_id: Optional[str] = None,
           judgement: Optional[str] = None, rule_name: Optional[str] = None,
           preset: Optional[str] = None, title_en: Optional[str] = None, resolve: bool = False) -> None:
    """1件記録する（未解決の同じエラーがあれば更新）。失敗してもログだけ。"""
    if _disabled():
        return
    try:
        msg = str(error_message or "")[:1000]
        code = str(error_code)[:30]
        lid = str(listing_id) if listing_id else None
        jd = judgement or judge(code, msg)
        if category == CATEGORY_PUBLISH and jd == JUDGE_ACCOUNT:
            msg = f"SKU={vendor_item_id} / {msg}"[:1000]
            vendor_item_id, preset, title_en = ACCOUNT_LEVEL_SKU, None, None
        rn = (rule_name or rule_names(msg) or None)
        rn = rn[:200] if rn else None
        res = str(result or "")[:200]
        r = 1 if resolve else 0
        host = _host()[:100]
        params = (category, account, vendor_item_id, lid, code,
                  jd, rn, msg, res, r, host,
                  jd, vendor_name,
                  preset, vendor_name, vendor_name,
                  (title_en or None) and str(title_en)[:510], vendor_name, vendor_name,
                  rn, msg, res, r, host)
        conn = get_sql_server_connection()
        try:
            cur = conn.cursor()
            try:
                cur.execute(MERGE_SQL, params)
            except Exception as e:
                # 別のPCが同時に同じ行を INSERT した（一意インデックスの重複）→ もう一度 MERGE すれば更新になる
                if "2601" not in str(e) and "2627" not in str(e):
                    raise
                conn.rollback()
                cur.execute(MERGE_SQL, params)
            conn.commit()
        finally:
            conn.close()
        print(f"[POLICY_EVENT] {category} {jd} account={account} sku={vendor_item_id} listing_id={lid or ''} "
              f"code={code} result={res}", flush=True)
        _add_listing_block(category, jd, account, vendor_name, vendor_item_id, lid, code, rn, msg, res)
    except Exception as e:
        print(f"[POLICY_EVENT] 履歴の記録に失敗（処理は続ける） {category} account={account} sku={vendor_item_id} "
              f"code={error_code} {type(e).__name__}: {e}", flush=True)


def _add_listing_block(category, jd, account, vendor_name, vendor_item_id, listing_id, code, rule, msg, res) -> None:
    """
    出品できない商品の控え（trx.listing_block。vendor_item の整理で出品不可が消えても・別の仕入先の同じ商品も止める）。
    eBay削除・新規出品のポリシーNG（アカウント制限を除く）・出品前除外の偽物関連を登録する（2026-12-02）。
    """
    from apps.common import listing_block
    if category == CATEGORY_REMOVED:
        reason = f"eBay削除({rule or code})"
    elif category == CATEGORY_PUBLISH and jd != JUDGE_ACCOUNT and res == RESULT_POLICY_NG:
        reason = f"ポリシーNG({rule or code})"
    elif category == CATEGORY_PRECHECK and code in PRECHECK_COUNTERFEIT_CODES:
        reason = f"NG(偽物疑い): {msg}"
    else:
        return
    cf = category == CATEGORY_PRECHECK or listing_block.is_counterfeit_reason(rule, msg)
    listing_block.add(vendor_name, vendor_item_id, reason, is_counterfeit=cf, account=account, listing_id=listing_id)


def _execute(label: str, sql: str, params: tuple) -> int:
    if _disabled():
        return 0
    try:
        conn = get_sql_server_connection()
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            n = max(cur.rowcount, 0)
            conn.commit()
        finally:
            conn.close()
        return n
    except Exception as e:
        print(f"[POLICY_EVENT] {label}に失敗（処理は続ける） {params} {type(e).__name__}: {e}", flush=True)
        return 0


def resolve_price_ok(account: str, listing_id: str) -> int:
    """価格更新が通った出品の、未解決の価格更新の行を解決にする。"""
    return _execute("価格更新の解消の記録", RESOLVE_PRICE_OK_SQL, (account, str(listing_id)))


def resolve_price_ended(account: str, listing_id: str, delete_reason: str) -> int:
    return _execute("価格更新の出品終了の記録", RESOLVE_PRICE_ENDED_SQL, (delete_reason or "", account, str(listing_id)))


def set_result(category: str, account: str, vendor_item_id: str, result: str) -> int:
    """その商品の最新の行の処理結果を書き換える（出品不可にできなかった等）。"""
    return _execute("処理結果の更新", SET_RESULT_SQL, (result, category, account, vendor_item_id))


def resolve_and_purge(conn, log=print) -> dict:
    """毎晩の付け替えと、解決から400日より古い行の削除（継続中の行は消さない）。失敗してもログだけ。"""
    out = {}
    cur = conn.cursor()
    for label, sql in NIGHTLY_SQLS:
        try:
            cur.execute(sql)
            out[label] = max(cur.rowcount, 0)
            conn.commit()
        except Exception as e:
            conn.rollback()
            out[label] = None
            log(f"[POLICY_EVENT] {label} の付け替えに失敗（処理は続ける） {type(e).__name__}: {e}")
    try:
        cur.execute(PURGE_SQL)
        out["削除"] = max(cur.rowcount, 0)
        conn.commit()
    except Exception as e:
        conn.rollback()
        out["削除"] = None
        log(f"[POLICY_EVENT] 古い行の削除に失敗（処理は続ける） {type(e).__name__}: {e}")
    log("[POLICY_EVENT] " + " / ".join(f"{k} {v if v is not None else '失敗'}" for k, v in out.items())
        + f"（解決から{KEEP_DAYS}日より前を削除・継続中は残す）")
    return out
