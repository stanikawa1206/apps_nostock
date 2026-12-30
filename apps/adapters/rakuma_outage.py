# -*- coding: utf-8 -*-
"""
rakuma_outage.py — ラクマ(fril.jp)の障害情報を、在庫管理・出品の全ワーカー（mouse・VPS）で共有する。

2026-11-15 01:00ごろ〜04:10 に fril.jp が全台へ 503 を返した（2026-10-28 01:06〜02:00 にも同じ障害）。
出品側は 503 の候補を次々に「解析失敗」にして 1,490 件・約1時間を空振りした。
そこで、ラクマへの HTTP アクセスの結果を mst.control に記録し、障害中はアクセスしないようにする。

【mst.control のキー】（値は INT。時刻は「2000-01-01 00:00:00 からの秒数」で、SQL Server の時刻で数える）
  - ラクマ障害_停止期限          : 5xx（500/502/503/504）。全台のラクマへのアクセスをこの時刻まで止める。NULL = 正常
  - ラクマ障害_開始              : いまの障害（5xx）の始まった時刻。NULL = 障害なし（所要時間をログ・ops_alerts の通知に使う）
  - ラクマ障害_最終エラー        : いまの障害で最後に 5xx を受けた時刻。NULL = 障害なし
  - ラクマ制限_停止期限_<台の名前>: 429。その台（WORKER_NAME かホスト名）だけをこの時刻まで止める。NULL = 正常
  時刻に戻すには SQL Server で DATEADD(SECOND, param_value, '2000-01-01')。ワーカーの時計のずれの影響を受けない。

【動き】
  - エラーのたびに停止期限を「今の値」と「今から OUTAGE_PAUSE_SEC 秒後（429 は Retry-After の秒数）」の遅い方にする。
    行を UPDLOCK・HOLDLOCK で読んでから書くので、複数の台が同時に書いても期限が短くなることはない。
  - 403 は商品固有の拒否と区別し、複数台の失敗を inventory_monitor で集計して停止する。
  - 期限が過ぎたら止めない（次のアクセスがそのまま様子見になる）。
  - アクセスが成功（2xx・404）したら、期限が過ぎている停止だけを NULL に戻す（アクセスの再開）。
    期限内の停止は成功では解除しない（期限切れの後に別の台が新しい 503 で期限を延ばした直後に、
    それより前に送った要求の成功が届いても、新しい停止は残る）。延長と解除は同じ行のロックで順番に処理される。
  - 障害の開始・終了（2026-12-01）: 最後の 5xx から RECOVERY_CONFIRM_SEC 秒以上 5xx が無い状態で成功した時に、
    はじめて障害の終了（開始・最終エラーを NULL）にする。それまでに 5xx が再び出れば同じ障害の続きとし、開始は変えない。
    以前は停止期限が切れるたび・途中で一部のアクセスが成功するたびに開始が今の時刻に戻り、11/29 01:04〜03:15 の
    約2時間の障害でも「30分以上続いたら通知」（ops_alerts）が一度も当たらなかった。
    最後の 5xx から RECOVERY_CONFIRM_SEC 秒以上たった後の 5xx は、新しい障害の開始にする（その間アクセスが無く
    終了を記録できなかった場合）。ops_alerts も最後の 5xx がこの時間内の時だけ障害が続いているとみなす。
  - 障害状態の読み書きで DB に失敗した場合は RakumaStateError（一時的なエラー）を送出する。
    商品のせいではないので、呼び出し側は「解析失敗」にしない（出品は候補を手放す、在庫確認は判定不可、
    検索ジョブは再試行待ち。どれも RakumaHttpError の一時的なエラーと同じ扱い）。

使う側:
  - 検索（rakuma_search.fetch_rakuma_search_html）・商品ページ（rakuma_item_status.fetch_rakuma_item_html）:
    取得前に raise_if_paused()、取得後に check_response()。
  - 出品の候補取得（publish_ebay.TAKE_ONE_SQL）: PAUSED_EXISTS_SQL と同じ条件でラクマの候補を外す。
"""

from __future__ import annotations

import os
import re
import socket
import time
from datetime import datetime, timedelta
from typing import Optional

from apps.common.utils import get_sql_server_connection

# ラクマ側の障害とみなすステータス（全台を止める）
FORBIDDEN = 403
OUTAGE_STATUSES = {500, 502, 503, 504}
# アクセス制限とみなすステータス（その台だけ止める）
RATE_LIMIT_STATUS = 429

OUTAGE_PAUSE_SEC = 600
# 最後の 5xx からこの時間 5xx が無ければ障害の終了とする（停止 OUTAGE_PAUSE_SEC の3回分。途中の一部の成功では終了にしない）
RECOVERY_CONFIRM_SEC = 1800
RATE_LIMIT_PAUSE_SEC = 600
# Retry-After を信じる上限（極端な値で長時間止まらないように）
RATE_LIMIT_PAUSE_MAX_SEC = 3600

RAKUMA_STATE_CACHE_SEC = 30

KEY_OUTAGE_UNTIL = "ラクマ障害_停止期限"
KEY_OUTAGE_START = "ラクマ障害_開始"
KEY_OUTAGE_LAST_ERROR = "ラクマ障害_最終エラー"
KEY_RATE_LIMIT_PREFIX = "ラクマ制限_停止期限_"

# SQL Server の「今」を、mst.control に入れる秒数にする式
NOW_SEC_SQL = "DATEDIFF(SECOND, '20000101', SYSDATETIME())"


def worker_host() -> str:
    """scrape_worker / publish_ebay / check_remaining と同じ名前（WORKER_NAME か ホスト名）。"""
    return os.environ.get("WORKER_NAME") or socket.gethostname()


def rate_limit_key(host: str) -> str:
    return KEY_RATE_LIMIT_PREFIX + host


# 自分の台に効いている（期限内の）停止があるか。? = 自分の台の名前。publish_ebay.TAKE_ONE_SQL に埋め込む。
PAUSED_EXISTS_SQL = f"""
EXISTS (
    SELECT 1 FROM mst.control rk
    WHERE rk.param_key IN (N'{KEY_OUTAGE_UNTIL}', N'{KEY_RATE_LIMIT_PREFIX}' + ?)
      AND rk.param_value > {NOW_SEC_SQL}
)
"""

# 自分に効く停止の状態: (期限内の停止期限（datetime）, その種類, 期限切れも含めて値が残っているキーの数)
# 障害の開始（終了の確認待ち）も「値が残っている」に数える（成功した時に終了を記録しに行くため）。
# 開始は過去の時刻なので、停止期限・種類には数えない。
SQL_SELECT_STATE = f"""
SET NOCOUNT ON;
DECLARE @now INT = {NOW_SEC_SQL};
SELECT
    DATEADD(SECOND, MAX(CASE WHEN param_key <> N'{KEY_OUTAGE_START}' AND param_value > @now THEN param_value END), '20000101'),
    MAX(CASE WHEN param_key <> N'{KEY_OUTAGE_START}' AND param_value > @now
             THEN CASE WHEN param_key = N'{KEY_OUTAGE_UNTIL}' THEN N'OUTAGE' ELSE N'RATE_LIMIT' END END),
    SUM(CASE WHEN param_value IS NOT NULL THEN 1 ELSE 0 END)
FROM mst.control
WHERE param_key IN (N'{KEY_OUTAGE_UNTIL}', N'{KEY_OUTAGE_START}', ?);
"""

# 停止期限を延ばす（遅い方だけ残す）。キーが無ければ作る。5xx のとき（開始キーあり）は最終エラーを今にし、
# 障害が始まっていない（開始が NULL）か、前の 5xx から @confirm 秒以上たっている（終了を記録できなかった古い障害）ときだけ
# 開始を今の時刻にする（停止期限が切れただけでは開始を変えない。2026-12-01）。
# 返り値: (変更前の停止期限（秒）, 変更後の停止期限（秒）, 今（秒）, 障害の開始にしたか（1/0）, 障害の開始（秒）)
SQL_EXTEND = f"""
SET NOCOUNT ON;
DECLARE @now INT = {NOW_SEC_SQL};
DECLARE @until INT = @now + ?;
DECLARE @key NVARCHAR(200) = ?;
DECLARE @start_key NVARCHAR(200) = ?;
DECLARE @last_key NVARCHAR(200) = ?;
DECLARE @confirm INT = ?;
DECLARE @old INT, @found INT, @start INT, @last INT, @began INT = 0;

BEGIN TRAN;
SELECT @old = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = @key;
SET @found = @@ROWCOUNT;
IF @found = 0
    INSERT INTO mst.control (param_key, param_value) VALUES (@key, @until);
ELSE
    UPDATE mst.control
       SET param_value = CASE WHEN param_value > @until THEN param_value ELSE @until END
     WHERE param_key = @key;

IF @start_key IS NOT NULL
BEGIN
    SELECT @start = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = @start_key;
    SELECT @last = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = @last_key;
    IF @start IS NULL OR @last IS NULL OR @last <= @now - @confirm
    BEGIN
        SET @start = @now;
        SET @began = 1;
        UPDATE mst.control SET param_value = @now WHERE param_key = @start_key;
        IF @@ROWCOUNT = 0
            INSERT INTO mst.control (param_key, param_value) VALUES (@start_key, @now);
    END
    UPDATE mst.control SET param_value = @now WHERE param_key = @last_key;
    IF @@ROWCOUNT = 0
        INSERT INTO mst.control (param_key, param_value) VALUES (@last_key, @now);
END
COMMIT;

SELECT @old, (SELECT param_value FROM mst.control WHERE param_key = @key), @now, @began, @start;
"""

# 成功したとき: 期限が過ぎている停止だけを NULL に戻す（アクセスの再開）。期限内の停止には触れない。
# 障害の開始・最終エラーは、期限内の停止が無く、最後の 5xx から @confirm 秒以上たっている時だけ NULL に戻す（障害の終了）。
# 返り値: (終了した障害の開始（秒）か NULL, 終了した障害の最後の5xx（秒）か NULL, 障害を終了したか（1/0）,
#          戻した429の件数, 今（秒）, 障害の開始が残っているか（1/0。終了の確認待ち）)
SQL_CLEAR_EXPIRED = f"""
SET NOCOUNT ON;
DECLARE @now INT = {NOW_SEC_SQL};
DECLARE @rl_key NVARCHAR(200) = ?;
DECLARE @confirm INT = ?;
DECLARE @ended INT = 0, @rl INT = 0, @start INT = NULL, @last INT = NULL, @until INT = NULL;

BEGIN TRAN;
UPDATE mst.control WITH (UPDLOCK, HOLDLOCK)
   SET param_value = NULL
 WHERE param_key = N'{KEY_OUTAGE_UNTIL}' AND param_value IS NOT NULL AND param_value <= @now;
SELECT @until = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = N'{KEY_OUTAGE_UNTIL}';
SELECT @start = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = N'{KEY_OUTAGE_START}';
SELECT @last = param_value FROM mst.control WITH (UPDLOCK, HOLDLOCK) WHERE param_key = N'{KEY_OUTAGE_LAST_ERROR}';
IF @start IS NOT NULL AND @until IS NULL AND (@last IS NULL OR @last <= @now - @confirm)
BEGIN
    UPDATE mst.control SET param_value = NULL
     WHERE param_key IN (N'{KEY_OUTAGE_START}', N'{KEY_OUTAGE_LAST_ERROR}');
    SET @ended = 1;
END
UPDATE mst.control WITH (UPDLOCK, HOLDLOCK)
   SET param_value = NULL
 WHERE param_key = @rl_key AND param_value IS NOT NULL AND param_value <= @now;
SET @rl = @@ROWCOUNT;
COMMIT;

SELECT CASE WHEN @ended = 1 THEN @start END, CASE WHEN @ended = 1 THEN @last END, @ended, @rl, @now,
       CASE WHEN @start IS NOT NULL AND @ended = 0 THEN 1 ELSE 0 END;
"""


class RakumaHttpError(Exception):
    """ラクマのページの取得が 2xx / 404 以外で失敗した。原因調査用にレスポンスの情報を持つ。"""

    def __init__(self, url: str, status_code: int, retry_after: Optional[str],
                 server: Optional[str], content_type: Optional[str], body_head: str,
                 title: Optional[str] = None):
        self.url = url
        self.status_code = status_code
        self.retry_after = retry_after
        self.server = server
        self.content_type = content_type
        self.body_head = body_head
        self.title = title
        super().__init__(
            f"RAKUMA_HTTP status={status_code} retry_after={retry_after} server={server} "
            f"content_type={content_type} title={title!r} url={url} body_head={body_head!r}"
        )

    @property
    def transient(self) -> bool:
        return self.status_code in TRANSIENT_HTTP_STATUSES


class _RakumaNotFetchedError(RakumaHttpError):
    """HTTP の応答とは別の理由でラクマへアクセスしなかった・結果を記録できなかった（いつも一時的なエラー）。"""

    def __init__(self, message: str, url: str):
        Exception.__init__(self, message)
        self.url = url
        self.status_code = None
        self.retry_after = None
        self.server = None
        self.content_type = None
        self.body_head = ""
        self.title = None

    @property
    def transient(self) -> bool:
        return True


class RakumaPausedError(_RakumaNotFetchedError):
    """障害中のため、ラクマへアクセスしなかった（HTTP リクエストは送っていない）。"""

    def __init__(self, url: str, kind: Optional[str], paused_until):
        super().__init__(f"RAKUMA_PAUSED kind={kind} paused_until={paused_until} url={url}", url)
        self.kind = kind
        self.paused_until = paused_until


class RakumaStateError(_RakumaNotFetchedError):
    """障害状態（mst.control）の読み書きに失敗した（DB の接続エラー等）。商品の解析失敗ではない。"""

    def __init__(self, url: str, cause: BaseException):
        super().__init__(f"RAKUMA_STATE_DB_ERROR {type(cause).__name__}: {str(cause)[:300]} url={url}", url)
        self.cause = cause


# 時間をおけば回復する見込みのあるHTTPステータス。scrape_worker はこれらのときジョブを再試行待ちにする。
# 2026-10-28 01:06〜02:00 に fril.jp が全ワーカーへ 503 を返し、fetch_active の318ジョブが error のまま残った。
TRANSIENT_HTTP_STATUSES = {FORBIDDEN, RATE_LIMIT_STATUS, *OUTAGE_STATUSES}

# エラーログに残すレスポンス本文の先頭の文字数
ERROR_BODY_HEAD_CHARS = 300

# プロセス内の覚え: {"checked": monotonic, "paused_until": datetime|None, "kind": str|None, "open": int}
_state: Optional[dict] = None


def _run(sql: str, params: tuple, url: str = ""):
    """SQL を1回実行して最後の結果の1行を返す。DB の失敗は RakumaStateError にする。"""
    try:
        conn = get_sql_server_connection()
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            row = cur.fetchone()
            conn.commit()
            return row
        finally:
            conn.close()
    except Exception as e:
        raise RakumaStateError(url, e) from e


def _current_state(url: str = "") -> dict:
    global _state
    if _state is None or time.monotonic() - _state["checked"] >= RAKUMA_STATE_CACHE_SEC:
        row = _run(SQL_SELECT_STATE, (rate_limit_key(worker_host()),), url)
        _state = {
            "checked": time.monotonic(),
            "paused_until": row[0] if row else None,
            "kind": row[1] if row else None,
            "open": int(row[2] or 0) if row else 0,
        }
    return _state


def _forget_state() -> None:
    global _state
    _state = None


def raise_if_paused(url: str) -> None:
    state = _current_state(url)
    if state["paused_until"] is not None:
        raise RakumaPausedError(url, state["kind"], state["paused_until"])


_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def page_title(text: str) -> Optional[str]:
    """エラーページの <title>（メンテナンス表示か、アクセス制限の表示かを後から見分けるため）。"""
    m = _TITLE_RE.search(text or "")
    if not m:
        return None
    return " ".join(m.group(1).split())[:200] or None


def _retry_after_sec(retry_after: Optional[str]) -> int:
    if retry_after and retry_after.strip().isdigit():
        return min(int(retry_after.strip()), RATE_LIMIT_PAUSE_MAX_SEC)
    return RATE_LIMIT_PAUSE_SEC


def _sec_text(sec) -> str:
    if sec is None:
        return "-"
    return (datetime(2000, 1, 1) + timedelta(seconds=int(sec))).strftime("%Y-%m-%d %H:%M:%S")


def record_response(status_code: int, url: str, retry_after: Optional[str] = None) -> None:
    """
    ラクマへの HTTP アクセスの結果を記録する（2xx・404 は成功、5xx は全台の障害、429 はこの台の制限）。
    403 は個別では一時エラー。広範囲の停止は監視側で行う。
    """
    host = worker_host()
    if status_code in OUTAGE_STATUSES:
        old, new, now, began, start = _run(
            SQL_EXTEND,
            (OUTAGE_PAUSE_SEC, KEY_OUTAGE_UNTIL, KEY_OUTAGE_START, KEY_OUTAGE_LAST_ERROR, RECOVERY_CONFIRM_SEC), url)
        _forget_state()
        if began:
            note = "（障害の開始）"
        else:
            minutes = (now - start) // 60 if start is not None else None
            note = f"（同じ障害の継続: 開始={_sec_text(start)} 経過={minutes}分）"
        print(f"[RAKUMA OUTAGE] status={status_code} host={host} → 全台のラクマのアクセスを {_sec_text(new)} まで止めます"
              f"{note} url={url}", flush=True)
        return

    if status_code == RATE_LIMIT_STATUS:
        pause = _retry_after_sec(retry_after)
        old, new, now, _, _ = _run(SQL_EXTEND, (pause, rate_limit_key(host), None, None, RECOVERY_CONFIRM_SEC), url)
        _forget_state()
        print(f"[RAKUMA RATE_LIMIT] status=429 retry_after={retry_after} → この台({host})のラクマのアクセスを "
              f"{_sec_text(new)} まで止めます url={url}", flush=True)
        return

    if status_code < 400 or status_code == 404:
        state = _current_state(url)
        if state["open"] > 0:
            start, last, ended, rl, now, waiting = _run(SQL_CLEAR_EXPIRED, (rate_limit_key(host), RECOVERY_CONFIRM_SEC), url)
            if waiting and not rl:
                # 障害の終了の確認待ち（最後の 5xx から RECOVERY_CONFIRM_SEC 秒たっていない）。成功のたびに DB を書かないよう、
                # 覚えを読み直す（RAKUMA_STATE_CACHE_SEC ごと）まではこの台から終了の記録に行かない
                state["open"] = 0
            else:
                _forget_state()
            if ended:
                minutes = (last - start) // 60 if start is not None and last is not None else None
                print(f"[RAKUMA RECOVERED] 最後の 5xx から{RECOVERY_CONFIRM_SEC // 60}分以上 5xx が無く、アクセスが"
                      f"成功したため、障害を終了しました host={host} 開始={_sec_text(start)} "
                      f"最後の5xx={_sec_text(last)} 障害の長さ={minutes}分", flush=True)
            if rl:
                print(f"[RAKUMA RECOVERED] この台({host})の 429 による停止を終了しました", flush=True)


def check_response(resp, url: str) -> None:
    """
    requests のレスポンスを記録し、2xx / 404 以外なら RakumaHttpError を送出する
    （ログには応答の情報だけを出す。リクエストヘッダー・Cookie は出さない）。
    応答の内容（ページの title 等）はログと、呼び出し側の記録（scrape_job.error_message 等）に残る。
    """
    if resp.status_code < 400 or resp.status_code == 404:
        record_response(resp.status_code, url)
        return
    err = RakumaHttpError(
        url=url,
        status_code=resp.status_code,
        retry_after=resp.headers.get("Retry-After"),
        server=resp.headers.get("Server"),
        content_type=resp.headers.get("Content-Type"),
        body_head=" ".join(resp.text[:ERROR_BODY_HEAD_CHARS].split()),
        title=page_title(resp.text),
    )
    print(f"[RAKUMA HTTP ERROR] {err}", flush=True)
    record_response(resp.status_code, url, retry_after=err.retry_after)
    raise err


# 検索の403は在庫ブラウザと分離。429とサイト全体の障害は共有し、ブラウザの拒否は全台で止める。
KEY_STOCK_UNTIL = "ラクマ個別_停止期限"


def check_stock_pause(url):
    row = _run(f"""
        SELECT MAX(DATEADD(second, CASE WHEN param_key=N'{KEY_OUTAGE_LAST_ERROR}'
                                   THEN param_value+{OUTAGE_PAUSE_SEC} ELSE param_value END, '20000101'))
        FROM mst.control
        WHERE (param_key IN (?,?) AND param_value>{NOW_SEC_SQL})
           OR (param_key=N'{KEY_OUTAGE_LAST_ERROR}' AND param_value>{NOW_SEC_SQL}-{OUTAGE_PAUSE_SEC})
    """, (KEY_STOCK_UNTIL, rate_limit_key(worker_host())), url)
    if row and row[0] is not None:
        raise RakumaPausedError(url, "STOCK", row[0])


def pause_stock(code, url, retry_after):
    if code == 403:
        _run(SQL_EXTEND, (3600, KEY_STOCK_UNTIL, None, None, RECOVERY_CONFIRM_SEC), url)
    elif code == 429 or code in OUTAGE_STATUSES:
        record_response(code, url, retry_after)
    else:
        _run(SQL_EXTEND, (OUTAGE_PAUSE_SEC, KEY_STOCK_UNTIL, None, None, RECOVERY_CONFIRM_SEC), url)
