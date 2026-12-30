"""広域403の間は全台の通常取得を休止。既存の10分監視だけが少数の在庫照会を行う。"""
import logging
import re

import requests

from apps.adapters import rakuma_outage as ro

log = logging.getLogger("inventory_monitor")
HOLD_SEC = 25 * 60  # 監視が1回遅れても一斉にアクセスを再開させない
# 正は次の確認時刻、負は解除時刻の符号反転。直前の403を再集計して停止しないために保持する。
KEY = "ラクマ403_確認待ち"
# 停止を理由に取得を見送った処理は数えない。2台以上かつ5件以上の実際の403が対象。
DETECT = f"""
DECLARE @since datetime = COALESCE((SELECT DATEADD(second,-param_value,'20000101') FROM mst.control
    WHERE param_key=N'{KEY}' AND param_value<0), '20000101');
WITH failures AS (
    SELECT worker_name AS host, 1 AS n FROM trx.scrape_job
    WHERE ((status='error' AND finished_at>@since AND finished_at>=DATEADD(minute,-15,SYSDATETIME()))
        OR (status='retry_wait' AND DATEADD(second,-600,locked_at)>@since AND locked_at>=DATEADD(minute,-5,SYSDATETIME())))
      AND error_message LIKE N'%RAKUMA_HTTP status=403 %'
    UNION ALL
    SELECT host,items FROM trx.inventory_ops_stats
     WHERE created_at>@since AND bucket_at>=DATEADD(minute,-20,SYSDATETIME()) AND vendor_name=N'ラクマ'
       AND kind IN (N'在庫チェック',N'在庫チェック再取得待ち') AND cause LIKE N'RakumaHttpError 403%'
)
SELECT COUNT(DISTINCT host),COALESCE(SUM(n),0) FROM failures
"""
# 停止期限を先にロック。失敗・プロセス異常終了時にも保護が残る。
CLAIM = f"""
SET NOCOUNT ON;
DECLARE @now int={ro.NOW_SEC_SQL}, @until int, @probe int, @trigger int=?, @claim int=0;
BEGIN TRAN;
SELECT @until=param_value FROM mst.control WITH(UPDLOCK,HOLDLOCK)
 WHERE param_key=N'{ro.KEY_OUTAGE_UNTIL}';
SELECT @probe=param_value FROM mst.control WITH(UPDLOCK,HOLDLOCK)
 WHERE param_key=N'{KEY}';
IF @probe<0 SET @probe=NULL;
IF (@trigger=1 AND @probe IS NULL) OR (@probe IS NOT NULL AND @probe<=@now)
BEGIN
    IF @probe IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM mst.control WHERE param_key=? AND param_value>@now)
       AND NOT EXISTS (SELECT 1 FROM mst.control WHERE param_key=N'{ro.KEY_OUTAGE_LAST_ERROR}'
                       AND param_value>@now-{ro.OUTAGE_PAUSE_SEC})
        SET @claim=1;
    IF @until IS NULL OR @until<@now+{HOLD_SEC} SET @until=@now+{HOLD_SEC};
    UPDATE mst.control SET param_value=@until WHERE param_key=N'{ro.KEY_OUTAGE_UNTIL}';
    IF @@ROWCOUNT=0 INSERT mst.control(param_key,param_value) VALUES(N'{ro.KEY_OUTAGE_UNTIL}',@until);
    SET @probe=@now+540;
    UPDATE mst.control SET param_value=@probe WHERE param_key=N'{KEY}';
    IF @@ROWCOUNT=0 INSERT mst.control(param_key,param_value) VALUES(N'{KEY}',@probe);
END
COMMIT;
SELECT @probe,@claim,@until;
"""
RELEASE = f"""
SET NOCOUNT ON;
DECLARE @until int=?, @probe int=?, @ok int=0;
BEGIN TRAN;
IF EXISTS (SELECT 1 FROM mst.control WITH(UPDLOCK,HOLDLOCK)
           WHERE param_key=N'{ro.KEY_OUTAGE_UNTIL}' AND param_value=@until)
AND EXISTS (SELECT 1 FROM mst.control WITH(UPDLOCK,HOLDLOCK)
           WHERE param_key=N'{KEY}' AND param_value=@probe AND param_value>{ro.NOW_SEC_SQL})
AND NOT EXISTS (SELECT 1 FROM mst.control WHERE param_key=N'{ro.KEY_OUTAGE_LAST_ERROR}'
                AND param_value>{ro.NOW_SEC_SQL}-{ro.OUTAGE_PAUSE_SEC})
BEGIN
    UPDATE mst.control SET param_value=-({ro.NOW_SEC_SQL}) WHERE param_key=N'{KEY}';
    UPDATE mst.control SET param_value=NULL WHERE param_key=N'{ro.KEY_OUTAGE_UNTIL}';
    SET @ok=1;
END
COMMIT;
SELECT @ok;
"""


def _sample(conn):
    with conn.cursor() as cur:
        rows = cur.execute("""
            SELECT TOP 2 vendor_item_id FROM trx.listings
            WHERE vendor_name=N'ラクマ' AND is_deleted=0
              AND LEN(vendor_item_id)=32
            GROUP BY vendor_item_id ORDER BY MAX(start_time) DESC
        """).fetchall()
    conn.commit()
    return [r[0] for r in rows]


def _probe(ids):
    """在庫判定できる商品2件と売切れ検索の実データが必要。出品・商品DBは変更しない。"""
    from apps.adapters import rakuma_item_status as item, rakuma_search as search
    if len(set(ids)) != 2 or not all(re.fullmatch('[a-f0-9]{32}', i) for i in ids):
        return False
    for url in [*(f"https://item.fril.jp/{i}" for i in ids),
                "https://fril.jp/s?statuses=5,4,6&carriage=1&order=desc&transaction=soldout"]:
        # 通常取得と同じ接続方法。拒否・転送・空ページは成功とせず、その場で打ち切る。
        resp = requests.get(url, headers={"User-Agent": item.RAKUMA_USER_AGENT},
                            allow_redirects=False, timeout=8)
        if resp.status_code != 200:
            log.warning("ラクマ復旧未確認 HTTP %s", resp.status_code)
            if resp.status_code in ro.TRANSIENT_HTTP_STATUSES - {403}:
                ro.record_response(resp.status_code, url, resp.headers.get("Retry-After"))
            return False
        if url.startswith("https://item.fril.jp/"):
            if item.parse_rakuma_stock(resp.text)[0] not in ("販売中", "売り切れ"):
                return False
        elif not search.extract_items_from_rakuma_html(resp.text):
            return False
    return True


def check(conn):
    with conn.cursor() as cur:
        hosts, total = cur.execute(DETECT).fetchone()
    conn.commit()
    trigger = int(hosts >= 2 and total >= 5)
    token, claimed, until = ro._run(CLAIM, (trigger, ro.rate_limit_key(ro.worker_host())))
    if token is None:
        return False
    if claimed:
        try:
            if _probe(_sample(conn)) and ro._run(RELEASE, (until, token))[0]:
                log.info("ラクマ403解消確認: 商品2件と売切れ検索成功、停止解除")
                return False
        except Exception:
            conn.rollback()
            log.exception("ラクマ確認失敗、停止維持")
    log.warning("ラクマ広域403 停止継続 hosts=%s errors=%s", hosts, total)
    return True
