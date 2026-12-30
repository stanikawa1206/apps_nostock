# -*- coding: utf-8 -*-
"""
ops_alerts.py — 在庫管理の重大障害の即時通知（2026-11-19）。inventory_monitor（10分ごと）から呼ぶ。

A. 仕入先で終了系（売り切れ・削除・公開停止・オークション）なのに eBay で出品中のまま
   - 出品終了の各経路（check_remaining・scrape_worker の fetch_sold/fetch_active・価格更新失敗の終了）が残す
     「出品終了失敗」の明細と、ここで DB を見て作る「仕入不可出品中」の明細（経路に関係なく拾う）の両方を見る。
   - 最初の発生から ISSUE_ALERT_AFTER_MIN 以上 未解決なら1件でも通知。SKU 不一致など構造的な失敗はすぐ通知。
   - 同じ明細は ISSUE_RENOTIFY_HOURS ごとにだけ再通知。何件あっても1通。通知後も各経路の終了処理は続く。
   - eBay で終了（trx.listings.is_deleted=1）すれば解決にする。「仕入不可出品中」は仕入先で販売中と確認できた時も解決にする
     （status が空欄に戻っただけでは解決にしない）。
   - 通知の対象になった商品だけ、送る前に GetItem で eBay の実際の状態を確かめる（2026-11-26）。
     eBay で終了済みなら mark_listing_deleted_if_ended で DB を終了済みにして解決し、通知しない（ログと実績だけ残す）。
     出品中・確認できない・DB の是正に失敗した商品は、その状態を明記して通知する。
B. 仕入先の広範囲な障害（M・MS・R・Y・YS ごと。YS は 2026-12-17 から。障害でない判定不可・分割した親・上限未完了は除く）
   - 直近30分の在庫チェック（inventory_ops_stats。1回目の判定不可で後回しにした再取得待ちを含む）と検索ジョブ（trx.scrape_job、1ジョブ1件で数え retry は重ねない）で、
     （ラクマの自動停止による再試行待ちは数えない）
     失敗率 VENDOR_FAIL_RATE 以上かつ失敗 VENDOR_FAIL_MIN 件以上。
   - 件数が少ない仕入先も、直近60分に試行が VENDOR_DEAD_MIN_ATTEMPTS 件以上あって成功0件なら通知。
   - ラクマ障害の自動停止（mst.control ラクマ障害_開始）が RAKUMA_PAUSE_ALERT_MIN 分以上続いたら通知（vendor:ラクマ にまとめる）。
     開始は途中の一部の成功では消えず、最後の 5xx から30分 5xx が無くなった時に障害の終了になる（rakuma_outage、2026-12-01）。
   - 通知した障害は、解消後も state["history"] に HISTORY_KEEP_HOURS 時間残す（取得できなかったジョブのメールとの重複を避ける）。
C. eBay API の広範囲な障害
   - 直近60分の価格更新・出品終了のうち「一時的」（5xx・25001・通信エラー等）な失敗が、率 EBAY_FAIL_RATE 以上かつ
     EBAY_FAIL_MIN 件以上、または2アカウント以上で合計 EBAY_MULTI_ACCOUNT_MIN 件以上。個別商品のエラー（規約・重複等）は数えない。
B・C は同じ障害につき発生時に1通、続く間は OUTAGE_RENOTIFY_HOURS ごとに再通知、解消したら回復メールを1通送って状態を消す
（通知を送っていない障害は回復メールも送らない）。
状態: logs/ops_alerts_state.json
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta

from apps.common.utils import send_mail
from apps.inventory import ops_stats

# inventory_monitor が logs/inventory_monitor.log へのハンドラーを付ける
_logger = logging.getLogger("inventory_monitor")

STATE_PATH = None  # inventory_monitor が PROJECT_ROOT から設定する

ISSUE_ALERT_AFTER_MIN = 120
ISSUE_RENOTIFY_HOURS = 24
ISSUE_STALE_HOURS = 24          # これだけ再発しない「出品終了失敗」は解決扱い
# 「判定不可」は時間の経過では解決にしない（2026-11-27 まで8時間で解決扱い）。その後に状態を確かめた時か、
# eBay で終了した時だけ解決にする（ops_stats.UNDETERMINED_RECHECKED_SQL）。メールは daily_check（2サイクル連続の時）。
STRUCTURAL_CAUSES = ("sku_mismatch",)

# 仕入先ごとの障害（2026-11-27 改）: 在庫チェックと検索ジョブを分けて数え、直近30分を前半・後半の15分ずつに分けて、
# 30分の合計の条件に加えて前半・後半のどちらでも失敗が続いている時だけ障害にする（短い時間に失敗が集中しただけ・
# 既に回復したものは通知しない）。11/19〜27 の実績では、在庫チェックの失敗は仕入先ごとに30分で最大5件、検索ジョブは1件。
VENDOR_WINDOW_MIN = 30
VENDOR_HALF_MIN = 15
VENDOR_FAIL_RATE = 0.10
VENDOR_FAIL_MIN = 20            # 30分の失敗件数（11/27 まで50件・在庫チェックと検索の合計）
VENDOR_HALF_FAIL_MIN = 5        # 前半・後半それぞれの失敗件数
# 台（PC）ごと: 障害中の仕入先を除いて、30分に10件以上かつ50%以上の失敗が前半・後半とも続く（実績は最大12.5%）
HOST_FAIL_MIN = 10
HOST_FAIL_RATE = 0.50
HOST_HALF_FAIL_MIN = 3
# 検索の0件（仕様変更の疑い）: fetch_active の検索で、30分に20回以上・95%以上が0件、前半・後半とも
# （11/24〜27 の実績では30分に20回以上の検索の0件の割合は最大61%: M 25%・MS 38%・R 54%・Y 61%）
SEARCH_ZERO_MIN_JOBS = 20
SEARCH_ZERO_RATE = 0.95
SEARCH_ZERO_HALF_MIN_JOBS = 5
# 検索APIの停止（search_api_block、401・403・429）がこの分数以上続いたら通知（自動の確認で15分後に解除されることが多い）
SEARCH_BLOCK_ALERT_MIN = 30
VENDOR_DEAD_WINDOW_MIN = 60
VENDOR_DEAD_MIN_ATTEMPTS = 5
RAKUMA_PAUSE_ALERT_MIN = 30
# ラクマの自動停止中に止めたジョブの再試行待ち（scrape_job.error_message に "RAKUMA_PAUSED kind="）。
# 10分の自動停止→自動解除→再試行は想定どおりの処理なので失敗に数えない（11/25 に500が1回で614件が数えられた）。
# 停止が長引いた場合は RAKUMA_PAUSE_ALERT_MIN で通知する。実際の HTTP エラーで再試行待ちになったジョブは従来どおり数える。
RAKUMA_PAUSED_MARK = "RAKUMA_PAUSED kind="

EBAY_WINDOW_MIN = 60
EBAY_FAIL_RATE = 0.05
EBAY_FAIL_MIN = 20
EBAY_MULTI_ACCOUNT_MIN = 30

OUTAGE_RENOTIFY_HOURS = 6

YS = "Yahoo!ショッピング"
VENDORS = ("メルカリ", "メルカリshops", "ラクマ", "ＰａｙＰａｙフリマ", YS)
RAKUMA = "ラクマ"
# 2026-12-17 YS を仕入先ごとの障害に追加。YS の次の判定不可・再取得待ちは仕入先の障害ではないので、仕入先ごとの失敗に数えない
# （試行には数える。台ごとの判定は従来どおり全部を数える）。12/10〜17 の実績で、数えると誤報になったもの:
#   - 納期超過の再確認・404 初回（再取得で確認）: 終了の前の2段階の確認（想定どおりの処理）
#   - 納期不明: 商品ページの記載の問題（商品ごと。判定不可のメールで知らせる）
#   - HTTP 302 → suspend.html: 1ストアの休止（12/17 a-little 23件。判定不可のメールで知らせる）
#   - LT更新保留: eBay の offer 更新の失敗（YS は取得できている。12/11 offer設定不足 385件）
# 2026-12-17 納期不明と同じストアの休止は、後回しの再取得でも同じ時に出品終了する（判定不可のメールは送らない）。
#   その1回目の「YS 納期不明（再取得で確認）」「YS ストア休止（再取得で確認）…」も障害に数えない。
#   納期の表示を解析できない・到着日の形式が不正などは「YS 納期を確認できない…」（終了しない・判定不可のメールで知らせる）。
#   以前の「YS 納期不明」と同じく障害には数えない。
YS_NOT_OUTAGE_CAUSES = ("YS 納期超過の再確認%", "YS 404 初回%", "YS 納期不明%", "YS HTTP 302 %suspend%", "YS LT更新保留%",
                        "YS ストア休止%", "YS 納期を確認できない%",
                        # 2026-12-18: 明確な複数バリエーションの1回目（再取得で確認）も商品ごとの事情で障害ではない
                        "YS 複数バリエーション%",
                        # 2026-12-19: 別ページ型のバリエーション（同じストアの別の商品ページ）の1回目も同じ
                        "YS 別ページ選択肢%", "YS 販売期間終了%", "YS 販売期間開始前%")
_YS_NOT_OUTAGE_SQL = (f"(ISNULL(vendor_name, N'') = N'{YS}' AND ("
                      + " OR ".join(f"ISNULL(cause, N'') LIKE N'{p}'" for p in YS_NOT_OUTAGE_CAUSES) + "))")
# YS の検索ジョブのうち、仕入先ごとの集計（失敗・検索の0件・成功0件）に数えないもの（台ごとは従来どおり）:
#   - 分割した親: 1,500件を超えたので 0件で done にして子2つに分けた（scrape_worker.ys_finish_job）。子が本当の結果
#   - [YS INCOMPLETE]（上限未完了）: 同じ価格の商品が検索の上限を超えた。障害ではなく、inventory_loop が別のメールで知らせる
YS_INCOMPLETE_MARK = "[[]YS INCOMPLETE]%"
# 分割した親の job_id を先に表変数 @p に集める（1回だけ）。子（payload の parent_job_id）は親より後の job_id なので、
# 窓の中で終わったジョブの最小の job_id より後だけを主キーの範囲で読む（CTE の副問い合わせにすると行ごとに評価されて
# 30秒〜100秒以上かかった。2026-12-17 本番で計測。変更前の集計は 1秒以内）。
def _ys_parents_prep(window_sql: str) -> str:
    return f"""SET NOCOUNT ON;
DECLARE @p TABLE (parent_id bigint PRIMARY KEY);
DECLARE @min_id bigint = (SELECT MIN(job_id) FROM trx.scrape_job
                           WHERE status IN ('done', 'error') AND finished_at >= DATEADD(MINUTE, -{window_sql}, SYSDATETIME()));
INSERT INTO @p (parent_id)
SELECT DISTINCT x.parent_id
  FROM trx.scrape_job c
 CROSS APPLY (SELECT TRY_CAST(JSON_VALUE(c.job_payload, '$.parent_job_id') AS bigint) AS parent_id) x
 WHERE c.job_id > @min_id AND x.parent_id IS NOT NULL
OPTION (RECOMPILE);
"""


_YS_JOB_SKIP_SQL = (f"(ISNULL(w.vendor_name, N'') = N'{YS}' AND ("
                    f"ISNULL(w.error_message, N'') LIKE N'{YS_INCOMPLETE_MARK}'"
                    " OR (w.status = 'done' AND w.job_id IN (SELECT parent_id FROM @p))))")
# 通知した障害が解消した後も、このキーの履歴（state["history"]）をこの時間残す。在庫管理のサイクル終了時の
# 「取得できなかったジョブ」のメールが、同じ障害を重ねて通知しないために見る（inventory_loop.notify_error_jobs）
HISTORY_KEEP_HOURS = 48
# 納期不明・ストア休止（YS。2026-12-17）も、終了処理に失敗して出品中のまま残れば知らせる
# 2026-12-18: 明確な複数バリエーション（YS）も同じ
# 2026-12-19: 別ページ選択肢（YS。同じストアの別の商品ページのバリエーション）も同じ
ENDED_VENDOR_STATUSES = ("売り切れ", "削除", "公開停止", "オークション", "納期不明", "ストア休止", "複数バリエーション",
                         "別ページ選択肢", "販売期間終了", "販売期間開始前")
AVAILABLE_VENDOR_STATUS = "販売中"


def _load_state() -> dict:
    if STATE_PATH is None or not STATE_PATH.exists():
        return {}
    return json.loads(STATE_PATH.read_text(encoding="utf-8"))


def _save_state(state: dict) -> None:
    STATE_PATH.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding="utf-8")


# ===================== A. 仕入不可なのに eBay で出品中 =====================
SQL_SCAN_UNAVAILABLE_ACTIVE = f"""
SELECT v.vendor_name, v.vendor_item_id, l.account, l.listing_id, v.status
  FROM trx.listings l
  JOIN trx.vendor_item v ON v.vendor_name = l.vendor_name AND v.vendor_item_id = l.vendor_item_id
 WHERE l.is_deleted = 0
   AND v.status IN ({", ".join("N'" + s + "'" for s in ENDED_VENDOR_STATUSES)})
"""

SQL_RESOLVE_ISSUES = f"""
UPDATE i SET resolved_at = SYSDATETIME()
  FROM trx.inventory_ops_issue i
 WHERE i.resolved_at IS NULL
   AND (
        -- eBay で終了した（出品中の行が無い）
        NOT EXISTS (SELECT 1 FROM trx.listings l
                     WHERE l.vendor_name = i.vendor_name AND l.vendor_item_id = i.vendor_item_id AND l.is_deleted = 0)
        OR (i.issue_kind = N'出品終了失敗' AND i.last_at < DATEADD(HOUR, -{ISSUE_STALE_HOURS}, SYSDATETIME()))
        -- 判定不可: 最後の判定不可の後に検索・在庫チェックで状態を確かめた時だけ（時間の経過では解決にしない。2026-11-27）
        OR ({ops_stats.UNDETERMINED_RECHECKED_SQL})
        -- 仕入先で購入できる（販売中）と確認できた。次のサイクルの開始で status が空欄に戻っただけでは解決にしない
        -- （2026-11-24 BUZZ② 800909223838 は空欄に戻った 18:20 に解決扱いになり、eBay では 21:08 まで出品中だった）
        OR (i.issue_kind = N'仕入不可出品中' AND EXISTS (
               SELECT 1 FROM trx.vendor_item v
                WHERE v.vendor_name = i.vendor_name AND v.vendor_item_id = i.vendor_item_id
                  AND v.status = N'{AVAILABLE_VENDOR_STATUS}'))
   )
"""

SQL_OPEN_END_ISSUES = """
SELECT issue_id, issue_kind, vendor_name, vendor_item_id, account, listing_id, cause, first_at, last_at,
       occurrences, notified_at, DATEDIFF(MINUTE, first_at, SYSDATETIME()) AS age_min
  FROM trx.inventory_ops_issue
 WHERE resolved_at IS NULL AND issue_kind IN (N'出品終了失敗', N'仕入不可出品中')
 ORDER BY first_at
"""


def scan_unavailable_active(conn) -> int:
    """仕入先で終了系なのに出品中の行を「仕入不可出品中」の明細にする（経路に関係なく拾う）。"""
    from apps.inventory import ops_stats
    with conn.cursor() as cur:
        rows = cur.execute(SQL_SCAN_UNAVAILABLE_ACTIVE).fetchall()
    conn.commit()
    for vn, sku, account, listing_id, status in rows:
        ops_stats.issue("仕入不可出品中", vn, sku, f"仕入先={status}", account=account, listing_id=listing_id)
    return len(rows)


def end_issue_alert(rows, now: datetime) -> list:
    """通知する明細（最初の発生から規定時間以上・構造的な失敗。再通知の間隔内のものは除く）。"""
    out = []
    for r in rows:
        structural = any(c in (r["cause"] or "") for c in STRUCTURAL_CAUSES)
        if r["age_min"] < ISSUE_ALERT_AFTER_MIN and not structural:
            continue
        if r["notified_at"] and now - r["notified_at"] < timedelta(hours=ISSUE_RENOTIFY_HOURS):
            continue
        out.append(r)
    return out


# 通知前の確認で eBay の終了を確かめて DB を終了済みにした出品の削除理由
VERIFIED_END_REASON = "仕入不可(通知前にeBay終了確認)"
# 通知前の確認の実績（trx.inventory_ops_stats の kind）と結果
VERIFY_KIND = "通知前確認"
VERIFY_FIXED = "eBay終了済み・DB是正"
VERIFY_ACTIVE = "eBay出品中"
VERIFY_UNKNOWN = "eBay確認不可"
VERIFY_DB_FAILED = "eBay終了済み・DB是正失敗"

SQL_ACTIVE_LISTING = "SELECT COUNT(*) FROM trx.listings WHERE account = ? AND listing_id = ? AND is_deleted = 0"


def verify_on_ebay(conn, account, listing_id, sku) -> tuple[str, str]:
    """
    通知の対象になった出品の eBay の実際の状態を GetItem で確かめる。戻り値は (結果, メールに書く説明)。
      VERIFY_FIXED     eBay で終了済み → DB を終了済みにした（他の経路が先に終了済みにした場合も含む）
      VERIFY_ACTIVE    eBay で出品中
      VERIFY_UNKNOWN   GetItem に失敗して確認できない
      VERIFY_DB_FAILED eBay で終了済みだが DB の是正に失敗
    """
    from apps.adapters.ebay_api import get_listing_status, mark_listing_deleted_if_ended
    if not account or not listing_id:
        return VERIFY_UNKNOWN, "eBay の状態を確認できませんでした（アカウント・出品番号が不明）"
    try:
        st = get_listing_status(account, str(listing_id))
    except Exception as e:
        st = {"ok": False, "ended": False, "error": f"{type(e).__name__}: {e}"}
    if not st.get("ended"):
        if st.get("ok"):
            return VERIFY_ACTIVE, f"eBay で出品中を確認（{st.get('listing_status')}）"
        return VERIFY_UNKNOWN, f"eBay の状態を確認できませんでした（GetItem 失敗: {str(st.get('error'))[:120]}）"
    ended = f"eBay では終了済み（{st.get('listing_status')} {st.get('end_time') or ''}）"
    try:
        done = mark_listing_deleted_if_ended(account, str(listing_id), sku, VERIFIED_END_REASON)
        if not done:
            # 0行: 同じ時に他の経路が終了済みにした（解決）か、mark 内の GetItem で終了を確かめ直せなかった（DB は出品中のまま）
            with conn.cursor() as cur:
                done = cur.execute(SQL_ACTIVE_LISTING, account, str(listing_id)).fetchone()[0] == 0
            conn.commit()
        if done:
            return VERIFY_FIXED, ended
        err = "DB の行を更新できませんでした"
    except Exception as e:
        err = f"{type(e).__name__}: {e}"
    return VERIFY_DB_FAILED, f"{ended}、DB への反映に失敗（DB は出品中のまま）: {err[:160]}"


def check_listing_end(conn, now: datetime) -> None:
    scan_unavailable_active(conn)
    with conn.cursor() as cur:
        cur.execute(SQL_RESOLVE_ISSUES)
        cur.execute(SQL_OPEN_END_ISSUES)
        cols = [c[0] for c in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    due = end_issue_alert(rows, now)
    if not due:
        return
    # 同じ商品が「出品終了失敗」「仕入不可出品中」の両方に載ることがあるので、商品ごとに1行にする
    by_item = {}
    for r in due:
        by_item.setdefault((r["vendor_name"], r["vendor_item_id"]), []).append(r)
    lines = []
    mailed = []
    fixed = 0
    for (vn, sku), rs in by_item.items():
        first = min(x["first_at"] for x in rs)
        rr = rs[0]
        causes = " / ".join(f"{x['issue_kind']}: {(x['cause'] or '')[:160]}" for x in rs)
        # 通知の前に eBay の実際の状態を確かめる（DB 同士の比較は一次の絞り込み）
        verdict, note = verify_on_ebay(conn, rr["account"], rr["listing_id"], sku)
        ops_stats.count(VERIFY_KIND, vn, verdict, account=rr["account"])
        _logger.info(f"通知前確認 {verdict}: {rr['account']} eBay {rr['listing_id']} {vn} {sku} 発生 {first:%m/%d %H:%M}"
                     f" / {causes} / {note}" + ("（通知しない）" if verdict == VERIFY_FIXED else "（通知する）"))
        if verdict == VERIFY_FIXED:
            fixed += 1
            continue
        mailed.extend(rs)
        lines.append(f"- {rr['account']} eBay {rr['listing_id']} {vn} {sku} 発生 {first:%m/%d %H:%M}"
                     f"（{(now - first).total_seconds() / 3600:.1f}時間）回数 {sum(x['occurrences'] for x in rs)} / {causes}"
                     f"\n    eBay の状態: [{verdict}] {note}")
    if fixed:
        # DB を終了済みにした商品の明細を解決にする（出品中の行が無くなった）
        with conn.cursor() as cur:
            cur.execute(SQL_RESOLVE_ISSUES)
        conn.commit()
    ops_stats.flush()
    if not lines:
        return
    due = mailed
    if any(f"[{VERIFY_ACTIVE}]" in ln for ln in lines):
        subject = f"【重要】仕入先で購入できないのに eBay で出品中の商品があります（{len(lines)}件）"
    else:
        # eBay で出品中と確認できた商品は無い（確認できない・DB への反映に失敗した商品だけ）
        subject = f"【要確認】仕入先で購入できない商品の eBay の状態を確認・DB に反映できていません（{len(lines)}件）"
    body = (
        "仕入先では売り切れ・削除などなのに、DB で eBay の出品中のまま残っている商品があります。\n"
        f"最初の発生から{ISSUE_ALERT_AFTER_MIN // 60}時間以上続いているもの、または構造的な失敗を含みます。"
        "終了処理は各工程で自動で再試行を続けています。\n"
        "送る前に GetItem で eBay の実際の状態を確かめ、各行の「eBay の状態」に書いています"
        f"（[{VERIFY_ACTIVE}] は在庫切れ販売の恐れ、[{VERIFY_UNKNOWN}] は eBay の状態が不明、"
        f"[{VERIFY_DB_FAILED}] は eBay では終了済みで DB への反映だけ失敗）。"
        "eBay で終了済みと確かめて DB を直せた商品は、このメールに含めていません。\n"
        f"同じ商品は{ISSUE_RENOTIFY_HOURS}時間ごとにだけ再通知します。eBay で終了すれば解決になります。\n\n"
        + "\n".join(lines) + "\n\n明細: trx.inventory_ops_issue（resolved_at IS NULL）\n"
    )
    if send_mail(subject, body):
        ids = [r["issue_id"] for r in due]
        with conn.cursor() as cur:
            cur.execute(f"UPDATE trx.inventory_ops_issue SET notified_at = SYSDATETIME() "
                        f"WHERE issue_id IN ({', '.join(str(int(i)) for i in ids)})")
        conn.commit()


# ===================== B・C. 広範囲な障害 =====================
SQL_CHECK_STATS = f"""
SELECT vendor_name,
       SUM(items) AS items,
       SUM(CASE WHEN result IN (N'判定不可', N'例外', N'再取得待ち') AND NOT {_YS_NOT_OUTAGE_SQL}
                THEN items ELSE 0 END) AS fails
  FROM trx.inventory_ops_stats
 -- 1回目の判定不可（後回しの再取得待ち）も失敗に数える。全面停止の時は後回しの再取得がサイクルの最後になるため
 WHERE kind IN (N'在庫チェック', N'{ops_stats.CHECK_RETRY_WAIT_KIND}') AND bucket_at >= DATEADD(MINUTE, -?, SYSDATETIME())
 GROUP BY vendor_name
"""

SQL_JOB_STATS = "DECLARE @m int = ?;\n" + _ys_parents_prep("@m") + f"""
WITH w AS (
    SELECT job_id, JSON_VALUE(job_payload, '$.vendor_name') AS vendor_name, status, error_message
      FROM trx.scrape_job
     WHERE (status IN ('done', 'error') AND finished_at >= DATEADD(MINUTE, -@m, SYSDATETIME()))
        OR (status = 'retry_wait' AND ISNULL(error_message, N'') NOT LIKE N'%{RAKUMA_PAUSED_MARK}%')
)
SELECT vendor_name,
       SUM(CASE WHEN status = 'done' THEN 1 ELSE 0 END) AS done,
       SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS error,
       SUM(CASE WHEN status = 'retry_wait' THEN 1 ELSE 0 END) AS retry_wait
  FROM w
 WHERE NOT {_YS_JOB_SKIP_SQL}
 GROUP BY vendor_name
"""

SQL_EBAY_STATS = """
SELECT account,
       SUM(items) AS items,
       SUM(CASE WHEN result = N'失敗' AND (cause LIKE N'一時的%' OR cause IN (N'ConnectionError', N'ReadTimeout',
                N'Timeout', N'ConnectTimeout', N'ChunkedEncodingError')) THEN items ELSE 0 END) AS transient
  FROM trx.inventory_ops_stats
 WHERE kind IN (N'価格更新', N'出品終了') AND bucket_at >= DATEADD(MINUTE, -?, SYSDATETIME())
 GROUP BY account
"""


def _vendor_counts(conn, minutes: int) -> dict:
    """仕入先ごとの (試行, 失敗)。在庫チェックは判定の件数、検索ジョブは1ジョブ1件（retry_wait 中は失敗1件。
    ラクマの自動停止による retry_wait は試行にも失敗にも数えない）。"""
    out = {v: [0, 0] for v in VENDORS}
    with conn.cursor() as cur:
        for vn, items, fails in cur.execute(SQL_CHECK_STATS, minutes).fetchall():
            if vn in out:
                out[vn][0] += items or 0
                out[vn][1] += fails or 0
        for vn, done, error, retry_wait in cur.execute(SQL_JOB_STATS, minutes).fetchall():
            if vn in out:
                out[vn][0] += (done or 0) + (error or 0) + (retry_wait or 0)
                out[vn][1] += (error or 0) + (retry_wait or 0)
    conn.commit()
    return out


# 前半（30〜15分前）・後半（直近15分）に分けた件数。在庫チェックの実績は10分単位の bucket_at で分ける（おおよそ）。
# ラクマの自動停止で取得しなかったもの（在庫チェックの RakumaPausedError・検索の RAKUMA_PAUSED の再試行待ち）は数えない
# （自動停止は rakuma_pause で別に見る）。
SQL_CHECK_HALVES = f"""
SELECT vendor_name, host,
       CASE WHEN bucket_at >= DATEADD(MINUTE, -{VENDOR_HALF_MIN}, SYSDATETIME()) THEN 1 ELSE 0 END AS late,
       SUM(items) AS items,
       SUM(CASE WHEN result IN (N'判定不可', N'例外', N'再取得待ち') THEN items ELSE 0 END) AS fails,
       SUM(CASE WHEN result IN (N'判定不可', N'例外', N'再取得待ち') AND NOT {_YS_NOT_OUTAGE_SQL}
                THEN items ELSE 0 END) AS vendor_fails
  FROM trx.inventory_ops_stats
 WHERE kind IN (N'在庫チェック', N'{ops_stats.CHECK_RETRY_WAIT_KIND}')
   AND bucket_at >= DATEADD(MINUTE, -{VENDOR_WINDOW_MIN}, SYSDATETIME())
   AND ISNULL(cause, N'') NOT LIKE N'RakumaPausedError%'
 GROUP BY vendor_name, host, CASE WHEN bucket_at >= DATEADD(MINUTE, -{VENDOR_HALF_MIN}, SYSDATETIME()) THEN 1 ELSE 0 END
"""

# 検索ジョブ。done・error は finished_at、ラクマの HTTP エラーの再試行待ち（retry_wait）は失敗した時刻
# （locked_at = 次に取り出す時刻 = 失敗から約10分後。scrape_worker.RAKUMA_HTTP_RETRY_INTERVAL_SEC）で分ける。
# zero_jobs・zeros は fetch_active の検索の件数と、そのうち0件だった件数（仕様変更の疑いを見る。fetch_sold は
# 0件が普通に多い（Y は最大88%）ので見ない）。
SQL_JOB_HALVES = _ys_parents_prep(str(VENDOR_WINDOW_MIN)) + f"""
WITH w AS (
    SELECT job_id, JSON_VALUE(job_payload, '$.vendor_name') AS vendor_name, worker_name AS host, job_kind, status,
           fetched_items, error_message,
           CASE WHEN status = 'retry_wait' THEN DATEADD(SECOND, -600, locked_at) ELSE finished_at END AS at
      FROM trx.scrape_job
     WHERE (status IN ('done', 'error') AND finished_at >= DATEADD(MINUTE, -{VENDOR_WINDOW_MIN}, SYSDATETIME()))
        OR (status = 'retry_wait' AND ISNULL(error_message, N'') NOT LIKE N'%{RAKUMA_PAUSED_MARK}%')
),
j AS (
    SELECT w.vendor_name, w.host, w.job_kind, w.status, w.fetched_items, w.at,
           CASE WHEN {_YS_JOB_SKIP_SQL} THEN 1 ELSE 0 END AS ys_skip
      FROM w
)
SELECT vendor_name, host,
       CASE WHEN at >= DATEADD(MINUTE, -{VENDOR_HALF_MIN}, SYSDATETIME()) THEN 1 ELSE 0 END AS late,
       COUNT(*) AS jobs,
       SUM(CASE WHEN status IN ('error', 'retry_wait') THEN 1 ELSE 0 END) AS fails,
       SUM(CASE WHEN job_kind = 'fetch_active_ebay' AND status = 'done' AND ys_skip = 0 THEN 1 ELSE 0 END) AS zero_jobs,
       SUM(CASE WHEN job_kind = 'fetch_active_ebay' AND status = 'done' AND fetched_items = 0 AND ys_skip = 0
                THEN 1 ELSE 0 END) AS zeros,
       SUM(CASE WHEN ys_skip = 0 THEN 1 ELSE 0 END) AS vendor_jobs,
       SUM(CASE WHEN status IN ('error', 'retry_wait') AND ys_skip = 0 THEN 1 ELSE 0 END) AS vendor_fails
  FROM j
 GROUP BY vendor_name, host, CASE WHEN at >= DATEADD(MINUTE, -{VENDOR_HALF_MIN}, SYSDATETIME()) THEN 1 ELSE 0 END
"""


def _half_counts(conn) -> dict:
    """{"check"|"job"|"zero": {仕入先: [前半の件数, 前半の失敗, 後半の件数, 後半の失敗]},
        "host": {台: {仕入先: [同じ4つ（在庫チェックと検索の合計）]}}}"""
    out = {"check": {}, "job": {}, "zero": {}, "host": {}}

    def add(d, key, late, n, f):
        h = d.setdefault(key, [0, 0, 0, 0])
        h[2 if late else 0] += n or 0
        h[3 if late else 1] += f or 0

    # 仕入先ごとは YS の障害でない判定不可・分割した親・上限未完了を除いた件数（vendor_*）、台ごとは従来どおりの件数
    with conn.cursor() as cur:
        for vn, host, late, items, fails, vendor_fails in cur.execute(SQL_CHECK_HALVES).fetchall():
            add(out["check"], vn, late, items, vendor_fails)
            add(out["host"].setdefault(host, {}), vn, late, items, fails)
        for (vn, host, late, jobs, fails, zero_jobs, zeros,
             vendor_jobs, vendor_fails) in cur.execute(SQL_JOB_HALVES).fetchall():
            add(out["job"], vn, late, vendor_jobs, vendor_fails)
            add(out["zero"], vn, late, zero_jobs, zeros)
            add(out["host"].setdefault(host, {}), vn, late, jobs, fails)
    conn.commit()
    return out


def sustained(h, min_total: int, rate: float, min_half: int) -> bool:
    """h = [前半の件数, 前半の失敗, 後半の件数, 後半の失敗]。30分の合計で min_total 件以上・rate 以上、
    かつ前半・後半のどちらでも min_half 件以上・rate 以上（失敗が続いている）。"""
    ea, ef, la, lf = h
    return (ef + lf >= min_total and (ef + lf) >= rate * (ea + la)
            and ef >= min_half and ef >= rate * ea and lf >= min_half and lf >= rate * la)


def _fmt_half(h) -> str:
    ea, ef, la, lf = h
    return f"{ef + lf}/{ea + la}件（{(ef + lf) / (ea + la):.0%}、前半 {ef}/{ea}・後半 {lf}/{la}）"


def vendor_outages(halves: dict, dead_window: dict, rakuma_pause_min, search_block_min=None) -> dict:
    """{障害キー: 説明}。halves は _half_counts()、dead_window は {仕入先: (試行, 失敗)}（直近60分、在庫チェック＋検索）。
    同じ仕入先の条件（在庫チェック・検索・検索の0件・成功0件）は1つのキー vendor:<仕入先> にまとめる（メールは1通・1行）。"""
    out = {}
    for vn in VENDORS:
        found = []
        for src, label in (("check", "個別の在庫チェック"), ("job", "検索ジョブ")):
            h = halves.get(src, {}).get(vn)
            if h and sustained(h, VENDOR_FAIL_MIN, VENDOR_FAIL_RATE, VENDOR_HALF_FAIL_MIN):
                found.append(f"{label}の失敗 {_fmt_half(h)}")
        z = halves.get("zero", {}).get(vn)
        if z and sustained(z, SEARCH_ZERO_MIN_JOBS, SEARCH_ZERO_RATE, SEARCH_ZERO_HALF_MIN_JOBS):
            found.append(f"検索の結果が0件 {_fmt_half(z)}（検索の仕様変更の疑い）")
        datt, dfail = dead_window.get(vn, (0, 0))
        if not found and datt >= VENDOR_DEAD_MIN_ATTEMPTS and dfail == datt:
            found.append(f"直近{VENDOR_DEAD_WINDOW_MIN}分に {datt}件試して成功0件")
        if found:
            out[f"vendor:{vn}"] = f"{vn}: " + " / ".join(found)
    # 台ごと: 障害中の仕入先の失敗は除く（仕入先全体の障害で全部の台が当たって、何行も並ばないように）
    bad_vendors = {k.split(":", 1)[1] for k in out}
    for host, by_vendor in sorted(halves.get("host", {}).items()):
        h = [sum(v[i] for vn, v in by_vendor.items() if vn not in bad_vendors) for i in range(4)]
        if sustained(h, HOST_FAIL_MIN, HOST_FAIL_RATE, HOST_HALF_FAIL_MIN):
            out[f"host:{host}"] = f"{host}（台）: 直近{VENDOR_WINDOW_MIN}分の在庫チェック・検索の失敗 {_fmt_half(h)}"
    if rakuma_pause_min is not None and rakuma_pause_min >= RAKUMA_PAUSE_ALERT_MIN:
        # ラクマの検索ジョブ・在庫チェックの失敗と同じ障害なので、同じキー vendor:ラクマ の1行にまとめる（2026-12-01。
        # 以前は別のキー rakuma_pause で、同じ障害で通知・回復メールが別々に届くことがあった）
        pause = f"ラクマ障害による自動停止が {rakuma_pause_min:.0f}分 続いています（mst.control ラクマ障害_開始）"
        key = f"vendor:{RAKUMA}"
        out[key] = out[key] + " / " + pause if key in out else f"{RAKUMA}: {pause}"
    if search_block_min is not None and search_block_min >= SEARCH_BLOCK_ALERT_MIN:
        out["search_api_block"] = (f"メルカリ検索APIの停止（401・403・429）が {search_block_min:.0f}分 続いています。"
                                   "停止中は全台が検索ジョブを取りません（mst.control 検索API停止_開始。自動の確認で200なら全台再開）")
    return out


def ebay_outages(rows) -> dict:
    """rows: [(account, items, transient)]（直近 EBAY_WINDOW_MIN 分）。"""
    items = sum(r[1] or 0 for r in rows)
    transient = sum(r[2] or 0 for r in rows)
    accounts = [r[0] for r in rows if (r[2] or 0) > 0]
    out = {}
    if transient >= EBAY_FAIL_MIN and items and transient / items >= EBAY_FAIL_RATE:
        out["ebay"] = f"eBay API: 直近{EBAY_WINDOW_MIN}分の一時的な失敗 {transient}/{items}件（{transient / items:.0%}）"
    elif len(accounts) >= 2 and transient >= EBAY_MULTI_ACCOUNT_MIN:
        out["ebay"] = f"eBay API: 直近{EBAY_WINDOW_MIN}分に {len(accounts)}アカウントで一時的な失敗 計{transient}件"
    return out


def _rakuma_pause_minutes(conn):
    """ラクマ障害の開始からの分数。障害中でなければ None。
    値は 2000-01-01 からの秒数（DB の時刻。rakuma_outage.py 参照）。NULL = 障害なし。
    最後の 5xx から rakuma_outage.RECOVERY_CONFIRM_SEC 秒以上たっていれば、終了の記録（アクセスの成功）がまだでも
    障害は終わったとみなす（2026-12-01。開始は途中の成功では消えなくなったため、アクセスが無い間に残り続けても通知しない）。"""
    from apps.adapters.rakuma_outage import KEY_OUTAGE_LAST_ERROR, KEY_OUTAGE_START, RECOVERY_CONFIRM_SEC
    with conn.cursor() as cur:
        row = cur.execute(f"""SELECT DATEDIFF(SECOND, DATEADD(SECOND, TRY_CAST(s.param_value AS bigint), '2000-01-01'),
                                     SYSDATETIME()) / 60.0
                                FROM mst.control s
                               WHERE s.param_key = ? AND s.param_value IS NOT NULL
                                 AND EXISTS (SELECT 1 FROM mst.control l
                                              WHERE l.param_key = ?
                                                AND TRY_CAST(l.param_value AS bigint)
                                                    > DATEDIFF(SECOND, '20000101', SYSDATETIME()) - ?)""",
                          KEY_OUTAGE_START, KEY_OUTAGE_LAST_ERROR, RECOVERY_CONFIRM_SEC).fetchone()
    conn.commit()
    return float(row[0]) if row and row[0] is not None else None


def _search_block_minutes(conn):
    # 値は 2000-01-01 からの秒数（DB の時刻。search_api_block.py 参照）。NULL = 停止していない
    with conn.cursor() as cur:
        row = cur.execute("""SELECT DATEDIFF(SECOND, DATEADD(SECOND, TRY_CAST(param_value AS bigint), '2000-01-01'),
                                    SYSDATETIME()) / 60.0
                               FROM mst.control WHERE param_key = N'検索API停止_開始' AND param_value IS NOT NULL""").fetchone()
    conn.commit()
    return float(row[0]) if row and row[0] is not None else None


def _rakuma_confirmed(conn, since):
    # 時間窓から失敗が消えただけでは回復でない。停止中の見送りや0件完了も不可。
    with conn.cursor() as cur:
        row = cur.execute("""
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM trx.scrape_job WHERE finished_at > ? AND status='done'
                  AND fetched_items>0 AND JSON_VALUE(job_payload,'$.vendor_name')=N'ラクマ'
                  AND job_kind='fetch_sold_ebay'
            ) OR EXISTS (
                SELECT 1 FROM trx.inventory_ops_stats WHERE bucket_at > ? AND vendor_name=N'ラクマ'
                  AND kind=N'在庫チェック' AND result IN (N'販売中', N'売り切れ') AND items>0
            ) THEN 1 ELSE 0 END
        """, since, since).fetchone()
    conn.commit()
    return bool(row and row[0])


def check_outages(conn, now: datetime, *, rakuma_paused=False) -> None:
    current = {}
    current.update(vendor_outages(_half_counts(conn), _vendor_counts(conn, VENDOR_DEAD_WINDOW_MIN),
                                  _rakuma_pause_minutes(conn), _search_block_minutes(conn)))
    with conn.cursor() as cur:
        rows = cur.execute(SQL_EBAY_STATS, EBAY_WINDOW_MIN).fetchall()
    conn.commit()
    current.update(ebay_outages(rows))

    state = _load_state()
    outages = state.setdefault("outages", {})
    changed = False
    rk = f"vendor:{RAKUMA}"
    if rakuma_paused is None and rk in outages:
        current[rk] = "ラクマ: 停止状況の確認失敗。復旧判定を保留"
    elif rakuma_paused:
        current[rk] = "ラクマ: 広域403の復旧確認中。個別在庫はブラウザで別途確認"
    rk_failed = rk in current
    if rk in outages and rk not in current:
        previous = outages[rk]
        since = previous.get("last_failure_at") or previous.get("first_at") or previous.get("notified")
        mode = None
        if previous.get("rakuma403") or "403" in previous.get("detail", ""):
            from apps.inventory.rakuma_guard import recovered_mode
            previous["rakuma403"] = True
            if since:
                mode = recovered_mode(conn, datetime.fromisoformat(previous.get("first_at") or since))
            if not mode:
                current[rk] = "ラクマ: 403後の全項目の復旧確認待ち"
            else:
                previous["detail"] = "ラクマの商品詳細2件・販売中検索・売り切れ検索で商品情報の取得に成功"
                if mode == "専用":
                    previous["detail"] += "。暫定運用は維持中。新規出品・通常検索の再開には手動解除が必要です"
        elif not since or not _rakuma_confirmed(conn, datetime.fromisoformat(since)):
            current[rk] = "ラクマ: 回復未確認（障害検出後の有効な在庫取得実績なし）"
    # 解消したもの → 回復メール1通・状態を消す
    # 通知していない障害（自動で短時間に解消したもの等）は回復メールを送らず状態だけ消す
    recovered = [k for k in outages if k not in current]
    notified_recovered = [k for k in recovered if outages[k].get("notified")]
    if notified_recovered:
        lines = [f"- {outages[k]['detail']}（{outages[k]['first']} から）" for k in notified_recovered]
        delivered = send_mail(f"【回復】在庫管理の障害が解消しました（{len(notified_recovered)}件）",
                  "次の障害の条件に当たらなくなりました。\n\n" + "\n".join(lines) + "\n")
        if not delivered:
            # 送信失敗は解消済みにしない。次の定期監視で再通知する。
            recovered = [k for k in recovered if k not in notified_recovered]
            notified_recovered = []
    history = state.setdefault("history", [])
    for k in notified_recovered:
        history.append({"key": k, "first_at": outages[k].get("first_at"), "recovered_at": now.isoformat(timespec="seconds")})
    kept = [h for h in history
            if now - datetime.fromisoformat(h["recovered_at"]) < timedelta(hours=HISTORY_KEEP_HOURS)]
    if len(kept) != len(history):
        state["history"] = kept
        changed = True
    if recovered:
        for k in recovered:
            del outages[k]
        changed = True
    # 新しい障害・再通知の間隔を過ぎた障害 → 1通にまとめる
    due = []
    for k, detail in current.items():
        o = outages.get(k)
        if o is None:
            outages[k] = {"first": f"{now:%m/%d %H:%M}", "first_at": now.isoformat(timespec="seconds"),
                          "detail": detail, "notified": None}
            o = outages[k]
            changed = True
        if k == rk and rakuma_paused:
            o["rakuma403"] = True
        if k == rk and (rk_failed or not o.get("first_at")):
            o["last_failure_at"] = now.isoformat(timespec="seconds")
            changed = True
        o["detail"] = detail
        if not o["notified"] or now - datetime.fromisoformat(o["notified"]) >= timedelta(hours=OUTAGE_RENOTIFY_HOURS):
            due.append(k)
    if due:
        lines = [f"- {outages[k]['detail']}（{outages[k]['first']} から）" for k in due]
        subject = f"【重要】在庫管理の広範囲な障害（{len(due)}件）"
        body = ("仕入先または eBay API で、広い範囲の失敗が続いています。在庫チェック・価格更新・出品終了の"
                "一部ができていない可能性があります（各処理は自動で再試行を続けています）。\n\n"
                + "\n".join(lines) + "\n\n"
                f"続く間は{OUTAGE_RENOTIFY_HOURS}時間ごとに再通知し、解消したら回復メールを送ります。\n"
                "集計: trx.inventory_ops_stats（在庫チェック・価格更新・出品終了）、trx.scrape_job（検索ジョブ）\n")
        if send_mail(subject, body):
            for k in due:
                outages[k]["notified"] = now.isoformat(timespec="seconds")
            changed = True
    if changed:
        _save_state(state)


def run(conn) -> None:
    """inventory_monitor から呼ぶ。A と B・C は互いの失敗で止めない。"""
    now = datetime.now()
    errors = []
    for fn in (check_listing_end, check_outages):
        try:
            if fn is check_outages:
                from apps.inventory import rakuma_guard
                try:
                    paused = rakuma_guard.check(conn)
                except Exception:
                    conn.rollback()
                    _logger.exception("ラクマの広域停止確認に失敗")
                    paused = None
                    errors.append("ラクマの広域停止確認に失敗")
                fn(conn, now, rakuma_paused=paused)
            else:
                fn(conn, now)
        except Exception as e:
            conn.rollback()
            errors.append(f"{fn.__name__}: {type(e).__name__}: {e}")
    if errors:
        raise RuntimeError(" / ".join(errors))
