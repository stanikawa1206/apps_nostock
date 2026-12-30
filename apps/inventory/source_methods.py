"""取得方式。mst.control の値は各ジョブ・在庫確保・出品候補確保時に読む。"""
from contextvars import ContextVar
from contextlib import contextmanager
import socket
import time
import logging

STOP, REQUESTS, PLAYWRIGHT, AUTO, SELENIUM_PW = range(5)
LABELS = ("STOP", "REQUESTS", "PLAYWRIGHT", "AUTO", "SELENIUM＋PW")
VENDORS = {"M": "メルカリ", "MS": "メルカリshops", "R": "ラクマ",
           "Y": "ＰａｙＰａｙフリマ", "YS": "Yahoo!ショッピング"}
CODES = {v: k for k, v in VENDORS.items()}
ACTIVE, SOLD, STOCK, DETAIL = OPS = ("fetch_active", "fetch_sold", "check_remaining", "heavy_check_detail")
# 先頭は初期値。検索の自動切替とShops詳細の併用を別の値で管理する。
_SEARCH = (AUTO, REQUESTS, PLAYWRIGHT, STOP)
_BOTH = (REQUESTS, PLAYWRIGHT, STOP)
_MATRIX = {
    "M": (_SEARCH, _SEARCH, (PLAYWRIGHT, STOP), (PLAYWRIGHT, STOP)),
    "MS": (_SEARCH, _SEARCH, (SELENIUM_PW, PLAYWRIGHT, STOP), (SELENIUM_PW, PLAYWRIGHT, STOP)),
    "R": ((STOP, REQUESTS), (STOP, REQUESTS), (PLAYWRIGHT, STOP), (STOP, REQUESTS)),
    "Y": (_BOTH,) * 4,
    "YS": (_BOTH, (), _BOTH, _BOTH),
}
OPTIONS = {(code, op): opts for code, row in _MATRIX.items()
           for op, opts in zip(OPS, row) if opts}
SEARCH_METHOD = ContextVar("search_method", default=None)


def key(code, op):
    return f"fetch.{code}.{op}"


def sql(op):
    """固定定義だけを展開。未知の値は停止。SQL の候補・件数・ロックで同じ条件を使う。"""
    rows = []
    for (code, operation), options in OPTIONS.items():
        if operation != op:
            continue
        allowed = ",".join(str(m) for m in options if m)
        rows.append(f"(N'{VENDORS[code]}',N'{key(code, op)}',{next(m for m in options if m)}, {int(options[0]!=STOP)},"
                    f"'{allowed}')")
    values = ", ".join(rows)
    return f"""(SELECT spec.source_name,
        CASE WHEN ISNULL(run.param_value,spec.running)<>1 OR
             (spec.source_name IN (N'メルカリ',N'メルカリshops') AND spec.control_key LIKE '%.fetch[_]%'
              AND EXISTS (SELECT 1 FROM mst.control WHERE param_key=N'検索API停止_開始' AND param_value IS NOT NULL))
             OR EXISTS
             (SELECT 1 FROM trx.fetch_health h WHERE h.control_key=spec.control_key AND h.blocked=1)
             THEN 0 WHEN c.param_key IS NULL THEN spec.initial_mode
             WHEN CHARINDEX(','+CONVERT(varchar(12),c.param_value)+',',','+spec.allowed+',')>0
             THEN c.param_value ELSE 0 END AS method_id
        FROM (VALUES {values}) spec(source_name,control_key,initial_mode,running,allowed)
        LEFT JOIN mst.control c ON c.param_key=spec.control_key
        LEFT JOIN mst.control run ON run.param_key=N'run.'+spec.control_key)"""


def search_modes(conn, op):
    with conn.cursor() as cur:
        cur.execute(f"SELECT source_name, method_id FROM {sql(op)} AS methods")
        return dict(cur.fetchall())


def enabled_presets(conn, presets, op):
    modes = search_modes(conn, op)
    return [p for p in presets if modes.get(p["vendor_name"], STOP) != STOP]

# 設定と障害は別管理。記録対象は商品取得のみ（出品処理・DB更新の失敗を混ぜない）。
_attempt = ContextVar("fetch_attempt", default=None)
_last_seen = {}
BLOCK_CODES = (401, 403, 429)


@contextmanager
def attempt(vendor, op, method):
    token = _attempt.set([vendor, op, method, False])
    try:
        yield
    except Exception as exc:
        failure(exc)
        raise
    finally:
        _attempt.reset(token)


def note(method=None):
    current = _attempt.get()
    if current:
        if method:
            current[2] = method
        k = tuple(current[:3])
        now = time.monotonic()
        if now - _last_seen.get(k, -1000) > 60:
            _write(current, None)
            _last_seen[k] = now


def failure(error, url="", status=None, wait=900):
    current = _attempt.get()
    if not current or current[0] == VENDORS["R"]:
        return
    blocked = status in BLOCK_CODES
    if not current[3] or blocked:
        _write(current, str(error)[:480], url, blocked, wait)
        current[3] = True


def observe(status, url, headers=None):
    if isinstance(status, int) and status >= 400 and status != 404:
        delay = 900
        retry = (headers or {}).get("Retry-After") or (headers or {}).get("retry-after")
        if isinstance(retry, str):
            from email.utils import parsedate_to_datetime
            try:
                seconds = int(retry) if retry.isdigit() else int(parsedate_to_datetime(retry).timestamp()-time.time())+1
                delay = max(delay, seconds)
            except (ValueError, TypeError, OverflowError):
                pass
        failure(f"HTTP {status}", url, status, delay)


def _write(current, error, url="", blocked=False, wait=900):
    from apps.common.utils import get_sql_server_connection
    vendor, op, method, _ = current
    try:
        db = get_sql_server_connection()
        try:
            db.cursor().execute("EXEC trx.note_fetch ?,?,?,?,?,?,?",
                                key(CODES[vendor], op), socket.gethostname().lower(),
                                method, error, url[:2000], int(blocked), min(wait, 2147483647))
            db.commit()
        finally:
            db.close()
    except Exception:
        logging.exception("取得状態の記録失敗 %s %s", vendor, op)
        if blocked:
            raise
