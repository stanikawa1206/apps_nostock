"""ラクマ専用巡回。mst.control の値は正なら巡回開始秒、0/未登録は通常運用。"""
import socket

KEY = "ラクマ専用巡回"
HOSTS = ("x210-131-209-103", "x162-43-42-135")
HOST_SQL = ",".join(f"N'{h}'" for h in HOSTS)
ENABLED = f"EXISTS (SELECT 1 FROM mst.control WHERE param_key=N'{KEY}' AND param_value>0)"
RESERVED = f"(HOST_NAME() IN ({HOST_SQL}) AND {ENABLED})"
NORMAL = f"(v.vendor_name<>N'ラクマ' OR NOT {ENABLED})"
EPOCH = f"(SELECT DATEADD(second,param_value,'20000101') FROM mst.control WHERE param_key=N'{KEY}' AND param_value>0)"
DUE = f"v.vendor_name=N'ラクマ' AND {RESERVED} AND (v.remaining_check_at IS NULL OR v.remaining_check_at < {EPOCH})"
ACTIVE_LISTING = """EXISTS (SELECT 1 FROM trx.listings l WHERE l.is_deleted=0
    AND l.vendor_name=v.vendor_name AND l.vendor_item_id=v.vendor_item_id)"""


def scope(dedicated):
    if dedicated:
        return DUE
    return f"{NORMAL} AND (v.status IS NULL OR LTRIM(RTRIM(v.status))=N'') AND v.remaining_check_at IS NULL"


def on_duty(conn):
    if socket.gethostname().lower() not in HOSTS:
        return False
    with conn.cursor() as cur:
        active = cur.execute(f"""SELECT 1 WHERE {RESERVED}
            AND EXISTS (SELECT 1 FROM mst.execute_pcs WHERE execute_pc=HOST_NAME() AND is_active=1)""").fetchone()
    conn.commit()
    return bool(active)


def next_round(conn):
    # 2台が同時に終了しても片方だけ進める。未完了・再試行・処理中は全て残件に含む。
    # 直前の完了時刻と同じ秒に次の巡回を始めない。
    with conn.cursor() as cur:
        cur.execute(f"""
        SET NOCOUNT ON;
        DECLARE @start int, @now int=DATEDIFF(second,'20000101',SYSDATETIME());
        SELECT @start=param_value FROM mst.control WITH(UPDLOCK,HOLDLOCK)
        WHERE param_key=N'{KEY}' AND param_value>0;
        IF @start IS NOT NULL AND HOST_NAME() IN ({HOST_SQL})
        AND EXISTS (SELECT 1 FROM trx.listings WHERE is_deleted=0 AND vendor_name=N'ラクマ')
        AND NOT EXISTS (SELECT 1 FROM trx.vendor_item v WHERE v.vendor_name=N'ラクマ'
            AND {ACTIVE_LISTING} AND (v.remaining_check_at IS NULL
                OR v.remaining_check_at<DATEADD(second,@start,'20000101')
                OR v.remaining_check_at>=DATEADD(second,@now,'20000101')))
            UPDATE mst.control SET param_value=@now WHERE param_key=N'{KEY}' AND param_value=@start;
        """)
    conn.commit()


def require_search_enabled():
    from apps.common.utils import get_sql_server_connection
    conn = get_sql_server_connection()
    try:
        if conn.cursor().execute(f"SELECT 1 WHERE {ENABLED}").fetchone():
            raise RuntimeError("ラクマ専用巡回中は検索停止")
    finally:
        conn.close()


def monitor(log, marker):
    from apps.common.utils import get_sql_server_connection, send_mail
    from apps.adapters import rakuma_outage as ro
    conn = get_sql_server_connection()
    try:
        cur = conn.cursor()
        start, now = cur.execute(f"SELECT {EPOCH}, SYSDATETIME()").fetchone()
        if start is None or cur.execute(
                "SELECT 1 FROM mst.control WHERE param_key=N'run.fetch.R.check_remaining' AND param_value=0"
        ).fetchone():
            marker.unlink(missing_ok=True)
            return
        rows = cur.execute("""SELECT v.remaining_check_by,COUNT(*),MAX(v.remaining_check_at)
            FROM trx.listings l JOIN trx.vendor_item v ON l.vendor_name=v.vendor_name
            AND l.vendor_item_id=v.vendor_item_id WHERE l.is_deleted=0 AND l.vendor_name=N'ラクマ'
            AND v.remaining_check_at>=? GROUP BY v.remaining_check_by""", start).fetchall()
        left = cur.execute(f"""SELECT COUNT(*) FROM trx.listings l JOIN trx.vendor_item v
            ON l.vendor_name=v.vendor_name AND l.vendor_item_id=v.vendor_item_id
            WHERE l.is_deleted=0 AND l.vendor_name=N'ラクマ'
            AND (v.remaining_check_at IS NULL OR v.remaining_check_at<?)""", start).fetchval()
        paused = {r[0] for r in cur.execute(f"""SELECT param_key FROM mst.control
            WHERE param_value>{ro.NOW_SEC_SQL} AND param_key IN (?,?,?)""",
            ro.KEY_STOCK_UNTIL, *(ro.rate_limit_key(h) for h in HOSTS))}
    finally:
        conn.close()
    last = {h: t for h, n, t in rows}
    log.info("ラクマ専用 開始=%s 残り=%s 端末別=%s 制限=%s", start, left, rows, paused)
    stalled = [h for h in HOSTS if left and (now-last.get(h,start)).total_seconds()>1200
               and ro.rate_limit_key(h) not in paused and ro.KEY_STOCK_UNTIL not in paused]
    if not stalled:
        marker.unlink(missing_ok=True)
    elif not marker.exists() or marker.read_text() != ",".join(stalled):
        if send_mail("【要確認】ラクマ専用巡回が20分以上進んでいません",
                     f"対象端末 {stalled} 残り{left}件。専用サービスとアクセス制限を確認してください。"):
            marker.write_text(",".join(stalled))
