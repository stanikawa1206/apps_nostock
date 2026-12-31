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


def _valid_count(html, detail):
    """空ページやエラーHTMLを回復とせず、通常処理と同じ解析を通す。"""
    from apps.adapters import rakuma_item_status as item, rakuma_search as search
    if detail:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(html, "html.parser")
        name = soup.select_one("h1.item__name")
        if not name or not name.get_text(strip=True):
            return 0
        status, price = item.parse_rakuma_stock(html)
        if status == "売り切れ":
            sold = soup.select("span.type-modal__contents--button--sold")
            return int(len(sold) == 1 and sold[0].get_text(strip=True) == "SOLD OUT"
                       and not soup.select_one("a.btn_buy"))
        return int(status == "販売中" and bool(price) and price > 0)
    return sum(1 for r in search.extract_items_from_rakuma_html(html)
               if re.fullmatch("[a-f0-9]{32}", r.get("vendor_item_id") or "")
               and (r.get("title_jp") or "").strip() and (r.get("price") or 0) > 0)


# 監視の実行結果を取得管理にも表示する。確認の頻度・対象・停止解除条件は変更しない。
probe_results = {}


def _probe(ids):
    probe_results.clear()
    from apps.adapters.rakuma_item_status import RAKUMA_USER_AGENT
    base = "https://fril.jp/s?statuses=5,4,6&carriage=1&order=desc&transaction="
    valid = len(ids) == 2 and len(set(ids)) == 2 and all(re.fullmatch("[a-f0-9]{32}", i) for i in ids)
    probes = [(f"商品詳細{i+1}", f"https://item.fril.jp/{sku}") for i, sku in enumerate(ids if valid else [])]
    if not valid:
        log.warning("ラクマ復旧確認 商品詳細 未確認（対象不足）")
    probes.extend([("販売中検索", base + "selling"), ("売り切れ検索", base + "soldout")])
    ok = valid
    stopped = False
    for label, url in probes:
        probe_results[label] = (False, "未確認")
        if stopped:
            log.warning("ラクマ復旧確認 %s 未確認（制限・障害で中止）", label)
            continue
        code = None
        try:
            resp = requests.get(url, headers={"User-Agent": RAKUMA_USER_AGENT},
                                allow_redirects=False, timeout=8)
            code = resp.status_code
            count = _valid_count(resp.text, label.startswith("商品詳細")) if code == 200 else 0
        except Exception as exc:
            probe_results[label] = (False, type(exc).__name__)
            log.warning("ラクマ復旧確認 %s HTTP=%s 失敗 %s", label, code, type(exc).__name__)
            ok = False
            continue
        probe_results[label] = (bool(count), f"HTTP {code} 有効商品 {count}件")
        log.info("ラクマ復旧確認 %s HTTP=%s 有効商品=%d %s", label, code, count, "成功" if count else "失敗")
        if not count:
            ok = False
        if code == 429 or 500 <= code < 600:
            stopped = True
            if code in ro.TRANSIENT_HTTP_STATUSES:
                ro.record_response(code, url, resp.headers.get("Retry-After"))
    return ok


def recovered_mode(conn, since):
    """既存の解除記録から今回の障害に対する全項目成功を確認。専用巡回は変更しない。"""
    from apps.inventory.rakuma_lane import ENABLED
    with conn.cursor() as cur:
        row = cur.execute(f"""SELECT CASE WHEN {ENABLED} THEN 1 ELSE 0 END
            FROM mst.control WHERE param_key=? AND param_value<0
            AND -param_value>=DATEDIFF(second,'20000101',?)""", KEY, since).fetchone()
    conn.commit()
    return ("専用" if row[0] else "通常") if row else None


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
                log.info("ラクマ403解消確認: 商品詳細2件・販売中検索・売り切れ検索成功。広域403の停止のみ解除")
                return False
        except Exception:
            conn.rollback()
            log.exception("ラクマ確認失敗、停止維持")
    log.warning("ラクマ広域403 停止継続 hosts=%s errors=%s", hosts, total)
    return True
