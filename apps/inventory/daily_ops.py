# -*- coding: utf-8 -*-
"""
daily_ops.py — 毎朝8:00の在庫管理 日次実績メール（inventory_daily_report.py）に載せる、
在庫チェック・検索ジョブ・価格更新・出品終了の実績と異常（2026-11-19）。

集計元:
  - trx.inventory_ops_stats（在庫チェック・価格更新・出品終了の10分ごとの件数。apps/inventory/ops_stats.py が記録）
  - trx.inventory_ops_issue（出品終了失敗・仕入不可出品中・判定不可の明細）
  - trx.scrape_job（検索ジョブ。3日で消えるので、日次メールの送信時に対象日の件数を inventory_ops_stats に
    kind='検索ジョブ'・host='日次' で1日分残す。7日平均はその行から作る）
  - trx.listings（価格更新の再試行待ち・重複出品や規約違反などの終了理由）
  - logs/ops_alerts_state.json（続いている広範囲の障害）、logs/inventory_monitor_heartbeat.json（監視の最終実行）
記録が始まる前の日・記録の無い日は 0 件ではなく「集計不可」にする。

2026-12-17: Yahoo!ショッピング（YS）を仕入先に追加（在庫チェック・検索ジョブの表と全体の状態に出ていなかった）。
  - 在庫チェックの「納期超過」（YS の長納期・取り寄せ・予約）と「オークション」（メルカリ）は「納期超過・オークション等」の列に出す
    （以前は件数にだけ入り、どの列にも出ていなかった）。表の最後に合計の行を出す。
  - 検索ジョブ: YS は総件数が上限（1,500件）を超えると、親を done（0件）で閉じて価格範囲を分けた子を登録する
    （scrape_worker.ys_finish_job。子の job_payload.parent_job_id = 親）。親は「分割」として別に数え、ジョブ数・成功率に入れない
    （以前は親も「成功」に数えていた。12/16 は成功 4,732 のうち 2,355 が親）。同一価格で上限を超えて全件を取れなかった
    ジョブ（error_message が [YS INCOMPLETE]）は「失敗」でなく「上限未完了」として数える。
    JOB_SPLIT_SINCE より前に保存した日の行は親を成功に・上限未完了を失敗に含むため、YS の前日・7日平均の比較に使わない。

2026-12-18: 件名の先頭（subject_tag: 【要調査 N件】／【平常】／【集計不可】、一部欠測は【一部集計不可】・
  【要調査 N件・一部集計不可】）とメール冒頭の要確認欄（attention_rows。欠測は missing_parts で明示）。
  12/17 は価格更新失敗による終了が32件（前日6件・7日平均6.0件）で、全文を読まないと気付けなかった。
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

YS = "Yahoo!ショッピング"
VENDORS = ("メルカリ", "メルカリshops", "ラクマ", "ＰａｙＰａｙフリマ", YS)
SHORT = {"メルカリ": "M", "メルカリshops": "MS", "ラクマ": "R", "ＰａｙＰａｙフリマ": "Y", YS: "YS"}
CHECK_RESULTS = ("販売中", "売り切れ", "削除", "判定不可", "例外")   # ほかに 納期超過（YS）・オークション（メルカリ）がある
NA = "集計不可"
# 検索ジョブの結果（save_job_day が保存する result）。「分割」はジョブ数に入れない
JOB_RESULTS = ("成功", "失敗", "上限未完了", "未完了")
JOB_SPLIT = "分割"
# この日以降に保存した検索ジョブの行は「分割」「上限未完了」を分けている（2026-12-17 の日次メールから。前の日は旧集計）
JOB_SPLIT_SINCE = date(2026, 12, 17)
# 旧集計で値が変わる仕入先（親子のジョブ・上限未完了があるのは YS だけ）
JOB_SPLIT_VENDORS = (YS,)
LONG_UNDETERMINED_HOURS = 24
# 価格更新・出品終了以外の理由で「正常に」終了した出品（日次で件数だけ見る）
# "IP違反" は 2026-12-01 から "eBayポリシー削除(25097)"（過去の行のため残す）
NORMAL_END_REASONS_LIKE = ("価格更新失敗", "IP違反", "eBayポリシー削除%", "eBay削除%", "販売上限")

SQL_STATS_DAYS = """
SELECT CAST(bucket_at AS date) AS d, kind, vendor_name, result, cause,
       SUM(items) AS items, SUM(attempts) AS attempts, SUM(retried) AS retried
  FROM trx.inventory_ops_stats
 WHERE bucket_at >= ? AND bucket_at < ?
 GROUP BY CAST(bucket_at AS date), kind, vendor_name, result, cause
"""
SQL_STATS_FIRST = "SELECT MIN(bucket_at) FROM trx.inventory_ops_stats WHERE kind <> N'検索ジョブ'"

# 子の created_at は親と同じ（ys_finish_job が親の created_at で登録する）ので、親子は同じ日の範囲に入る。
# 子を持つジョブ（分割した親）は状態にかかわらず「分割」。
SQL_JOB_DAY = """
WITH j AS (
    SELECT job_id, status, error_message,
           JSON_VALUE(job_payload, '$.vendor_name') AS vn,
           TRY_CAST(JSON_VALUE(job_payload, '$.parent_job_id') AS bigint) AS parent_id
      FROM trx.scrape_job
     WHERE created_at >= ? AND created_at < ?
), p AS (
    SELECT DISTINCT parent_id FROM j WHERE parent_id IS NOT NULL
)
SELECT j.vn,
       SUM(CASE WHEN p.parent_id IS NULL AND j.status = 'done' THEN 1 ELSE 0 END),
       SUM(CASE WHEN p.parent_id IS NULL AND j.status = 'error'
                 AND (j.error_message IS NULL OR j.error_message NOT LIKE N'[[]YS INCOMPLETE]%') THEN 1 ELSE 0 END),
       SUM(CASE WHEN p.parent_id IS NULL AND j.status = 'error' AND j.error_message LIKE N'[[]YS INCOMPLETE]%' THEN 1 ELSE 0 END),
       SUM(CASE WHEN p.parent_id IS NULL AND j.status NOT IN ('done', 'error') THEN 1 ELSE 0 END),
       SUM(CASE WHEN p.parent_id IS NOT NULL THEN 1 ELSE 0 END)
  FROM j LEFT JOIN p ON p.parent_id = j.job_id
 GROUP BY j.vn
"""
SQL_JOB_SAVED = "SELECT COUNT(*) FROM trx.inventory_ops_stats WHERE kind = N'検索ジョブ' AND bucket_at = ?"
SQL_JOB_SAVE = """
INSERT INTO trx.inventory_ops_stats (bucket_at, host, kind, vendor_name, account, result, cause, items, attempts, retried)
VALUES (?, N'日次', N'検索ジョブ', ?, NULL, ?, NULL, ?, ?, 0)
"""
SQL_JOB_FIRST = "SELECT MIN(created_at) FROM trx.scrape_job"

SQL_OPEN_ISSUES = """
SELECT issue_kind, vendor_name, vendor_item_id, account, listing_id, cause, first_at, last_at, occurrences
  FROM trx.inventory_ops_issue
 WHERE resolved_at IS NULL
 ORDER BY first_at
"""
SQL_PRICE_PENDING = """
SELECT COUNT(*) FROM trx.listings WHERE is_deleted = 0 AND error_message LIKE N'価格更新失敗(再試行待ち)%'
"""
# 2026-12-18: 対象日の価格更新失敗による終了の、仕入先・アカウント別の件数と「同じアカウント・同じ仕入先商品が
# 過去30日にも価格更新失敗で終了していた」件数（再出品 → 同じエラー → 終了 の繰り返しの目安）
SQL_PRICE_END_DETAIL = """
WITH e AS (
    SELECT l.vendor_name, l.account,
           CASE WHEN EXISTS (
               SELECT 1 FROM trx.listings p
                WHERE p.account = l.account AND p.vendor_item_id = l.vendor_item_id AND p.listing_id <> l.listing_id
                  AND p.delete_reason LIKE N'価格更新失敗' AND p.deleted_at < l.deleted_at
                  AND p.deleted_at >= DATEADD(day, -30, l.deleted_at)
           ) THEN 1 ELSE 0 END AS repeated
      FROM trx.listings l
     WHERE l.deleted_at >= ? AND l.deleted_at < ? AND l.delete_reason LIKE N'価格更新失敗'
)
SELECT vendor_name, account, COUNT(*), SUM(repeated) FROM e GROUP BY vendor_name, account
"""
SQL_NORMAL_ENDS = """
SELECT CAST(deleted_at AS date), delete_reason, COUNT(*)
  FROM trx.listings
 WHERE deleted_at >= ? AND deleted_at < ?
   AND (""" + " OR ".join(f"delete_reason LIKE N'{r}'" for r in NORMAL_END_REASONS_LIKE) + """)
 GROUP BY CAST(deleted_at AS date), delete_reason
"""


def _dt(d: date) -> datetime:
    return datetime.combine(d, datetime.min.time())


def job_day_counts(conn, day: date) -> list:
    """対象日の検索ジョブを仕入先・結果ごとに数える（読み取りのみ）。[(仕入先, 結果, 件数)]（0件は除く）"""
    cur = conn.cursor()
    rows = cur.execute(SQL_JOB_DAY, _dt(day), _dt(day + timedelta(days=1))).fetchall()
    out = []
    for vn, ok, ng, incomplete, pending, split in rows:
        for result, n in zip((*JOB_RESULTS, JOB_SPLIT), (ok, ng, incomplete, pending, split)):
            if n:
                out.append((vn, result, int(n)))
    return out


def save_job_day(conn, day: date) -> None:
    """対象日の検索ジョブの件数を inventory_ops_stats に1日分残す（scrape_job は3日で消えるため）。二重には入れない。"""
    cur = conn.cursor()
    first = cur.execute(SQL_JOB_FIRST).fetchone()[0]
    if first is None or first > _dt(day) or cur.execute(SQL_JOB_SAVED, _dt(day)).fetchone()[0]:
        return
    for vn, result, n in job_day_counts(conn, day):
        cur.execute(SQL_JOB_SAVE, _dt(day), vn, result, n, n)
    conn.commit()


def fetch_ops(conn, target: date, compare_days: int, root: Path, now: datetime, *, split=False) -> dict:
    start = target - timedelta(days=compare_days)
    cur = conn.cursor()
    first = cur.execute(SQL_STATS_FIRST).fetchone()[0]
    rows = cur.execute(SQL_STATS_DAYS, _dt(start), _dt(target + timedelta(days=1))).fetchall()
    issues = [dict(zip([c[0] for c in cur.description], r)) for r in cur.execute(SQL_OPEN_ISSUES).fetchall()]
    exclude = " AND vendor_name<>N'ラクマ'" if split else ""
    price_pending = cur.execute(SQL_PRICE_PENDING + exclude).fetchone()[0]
    ends = cur.execute(SQL_NORMAL_ENDS.replace("GROUP BY", exclude+" GROUP BY"), _dt(start), _dt(target + timedelta(days=1))).fetchall()
    conn.commit()
    # 2026-12-18: 要確認欄の内訳。取れなくても他の実績は出す（None = 欠測と表示）
    try:
        detail = cur.execute(SQL_PRICE_END_DETAIL.replace("WHERE l.deleted_at", "WHERE l.vendor_name<>N'ラクマ' AND l.deleted_at") if split else SQL_PRICE_END_DETAIL, _dt(target), _dt(target + timedelta(days=1))).fetchall()
        price_end_detail = [(vn, acc, int(n or 0), int(rep or 0)) for vn, acc, n, rep in detail]
        conn.commit()
    except Exception as e:
        conn.rollback()
        price_end_detail = None
        price_end_detail_error = f"{type(e).__name__}: {e}"[:120]   # 要確認欄の欠測の行に出す（ログには残らないため）
    else:
        price_end_detail_error = None

    # stats[day][kind] = list of rows
    stats = defaultdict(lambda: defaultdict(list))
    rstats = defaultdict(list)
    for d, kind, vn, result, cause, items, attempts, retried in rows:
        d = d if isinstance(d, date) else date.fromisoformat(str(d))
        if split and vn == "ラクマ":
            if d == target:
                rstats[kind].append((result, items or 0))
            continue
        stats[d][kind].append({"vendor": vn, "result": result, "cause": cause, "items": items or 0,
                               "attempts": attempts or 0, "retried": retried or 0})

    def covered(d: date) -> bool:
        """その日の0時から記録がある（記録開始の日の途中からは集計不可）"""
        return first is not None and first <= _dt(d)

    normal_ends = defaultdict(lambda: defaultdict(int))
    for d, reason, n in ends:
        d = d if isinstance(d, date) else date.fromisoformat(str(d))
        normal_ends[d][reason] += n

    state_path = root / "logs" / "ops_alerts_state.json"
    outages = json.loads(state_path.read_text(encoding="utf-8")).get("outages", {}) if state_path.exists() else {}
    hb_path = root / "logs" / "inventory_monitor_heartbeat.json"
    heartbeat = (datetime.fromisoformat(json.loads(hb_path.read_text(encoding="utf-8"))["at"])
                 if hb_path.exists() else None)
    days = [target - timedelta(days=i) for i in range(compare_days, -1, -1)]
    if split and outages.get("vendor:ラクマ", {}).get("rakuma403"):
        outages.pop("vendor:ラクマ")
    return {"target": target, "days": days, "rstats": rstats,
            "vendors": [v for v in VENDORS if not split or v != "ラクマ"],
            "stats": stats, "covered": covered, "issues": issues, "price_pending": price_pending,
            "normal_ends": normal_ends, "outages": outages, "heartbeat": heartbeat, "now": now,
            "price_end_detail": price_end_detail, "price_end_detail_error": price_end_detail_error,
            # 検索ジョブを旧集計（分割した親を成功に・上限未完了を失敗に含む）で保存した日
            "job_old_days": {d for d in days if d < JOB_SPLIT_SINCE}}


# ---------- 集計 ----------
def check_by_vendor(day_rows):
    """在庫チェック: {仕入先: {"items", 結果ごと, "causes", "retried_ok", "retried_ng"}}"""
    out = {v: {"items": 0, "results": defaultdict(int), "causes": defaultdict(int), "retried_ok": 0, "retried_ng": 0}
           for v in VENDORS}
    for r in day_rows:
        o = out.get(r["vendor"])
        if o is None:
            continue
        o["items"] += r["items"]
        o["results"][r["result"]] += r["items"]
        if r["result"] in ("判定不可", "例外"):
            o["causes"][r["cause"] or "不明"] += r["items"]
            o["retried_ng"] += r["retried"]
        else:
            o["retried_ok"] += r["retried"]
    return out


def check_other(c) -> int:
    """在庫チェックの 販売中・売り切れ・削除・判定不可・例外 以外（納期超過・オークション・公開停止など）の件数。"""
    return c["items"] - sum(c["results"][r] for r in CHECK_RESULTS)


def job_by_vendor(day_rows):
    """検索ジョブ: {仕入先: {"成功", "失敗", "上限未完了", "未完了", "分割", "jobs"}}。jobs は分割した親を除いたジョブ数。"""
    out = {v: defaultdict(int) for v in VENDORS}
    for r in day_rows:
        o = out.setdefault(r["vendor"] or "（不明）", defaultdict(int))
        o[r["result"]] += r["items"]
    for o in out.values():
        o["jobs"] = sum(o[k] for k in JOB_RESULTS)
    return out


def ok_fail(day_rows, success="成功", fail="失敗"):
    """価格更新・出品終了・検索ジョブ: {仕入先: (成功, 失敗, 合計)} と 失敗の原因別"""
    out = {v: [0, 0, 0] for v in VENDORS}
    causes = defaultdict(int)
    for r in day_rows:
        o = out.setdefault(r["vendor"] or "（不明）", [0, 0, 0])
        o[2] += r["items"]
        if r["result"] == success:
            o[0] += r["items"]
        elif r["result"] == fail:
            o[1] += r["items"]
            causes[r["cause"] or "不明"] += r["items"]
    return out, causes


def _rate(a, b):
    if b and a < b and a / b >= .9995:
        return f"{a / b:.2%}" if a / b < .99995 else "99.99%超"
    return f"{a / b:.1%}" if b else "-"


def _avg(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) / len(vals) if vals else None


def week_values(ops, fn):
    """前7日のうち集計できた日の値の一覧（集計できない日は None）。"""
    t = ops["target"]
    return [fn(d) if ops["covered"](d) else None for d in ops["days"] if d != t]


# ---------- 表示用 ----------
def summary_lines(ops) -> list:
    """メールの最初に出す全体の状態（重大な未解決問題を先に）。"""
    t, now = ops["target"], ops["now"]
    lines = list(ops.get("alerts", []))
    end_items = {(i["vendor_name"], i["vendor_item_id"]) for i in ops["issues"]
                 if i["issue_kind"] in ("出品終了失敗", "仕入不可出品中")}
    long_end = {(i["vendor_name"], i["vendor_item_id"]) for i in ops["issues"]
                if i["issue_kind"] in ("出品終了失敗", "仕入不可出品中") and now - i["first_at"] >= timedelta(hours=2)}
    if long_end:
        lines.append(f"【重大】仕入先で購入できないのに eBay で出品中: {len(long_end)}件（2時間以上未解決）")
    elif end_items:
        lines.append(f"仕入先で購入できないのに eBay で出品中（2時間未満・処理中）: {len(end_items)}件")
    for k, o in ops["outages"].items():
        lines.append(f"【重大】障害が継続中: {o['detail']}（{o['first']} から）")
    hb = ops["heartbeat"]
    if hb is None or now - hb >= timedelta(minutes=35):
        lines.append(f"【要確認】監視（inventory_monitor）の最終実行が古い: {hb:%m/%d %H:%M}" if hb
                     else "【要確認】監視（inventory_monitor）の実行記録がありません")
    if ops["covered"](t):
        cur = check_by_vendor(ops["stats"][t]["在庫チェック"])
        for v in ops.get("vendors", VENDORS):
            c = cur[v]
            und = c["results"]["判定不可"] + c["results"]["例外"]
            if c["items"] and und / c["items"] >= 0.02:
                lines.append(f"【要確認】{SHORT[v]} の在庫チェックの判定不可・例外が {und}/{c['items']}件（{und / c['items']:.1%}）")
            # 通常は出る判定が突然0件（判定の不具合の兆候）
            for res in ("売り切れ", "削除"):
                avg = _avg(week_values(ops, lambda d, v=v, res=res: check_by_vendor(ops["stats"][d]["在庫チェック"])[v]["results"][res]))
                if avg and avg >= 5 and c["results"][res] == 0:
                    lines.append(f"【要確認】{SHORT[v]} の「{res}」判定が0件（直近7日平均 {avg:.0f}件/日）")
            avg_items = _avg(week_values(ops, lambda d, v=v: check_by_vendor(ops["stats"][d]["在庫チェック"])[v]["items"]))
            if avg_items and avg_items >= 20 and c["items"] == 0:
                lines.append(f"【要確認】{SHORT[v]} の在庫チェックが0件（直近7日平均 {avg_items:.0f}件/日）")
    if not lines:
        lines.append("重大な未解決の問題はありません。")
    return lines


# ---------- 要確認欄・件名（2026-12-18） ----------
# 毎朝のメールの件名と冒頭だけで、調査・改修が要るかを判断できるようにする。通常の日に出ないよう、件数と比較の
# 両方で絞る。比較に使う日は記録がある日（covered）だけ。7日のうち比較できる日が少なければ前日と比べ、前日も
# 無ければ件数だけで判断する（その旨を表示）。
PRICE_END_REASON = "価格更新失敗"
SPIKE_MIN = 10              # 価格更新失敗による終了がこの件数以上で
SPIKE_RATIO = 2.0           # 比較（7日平均・前日）のこの倍以上なら急増
SPIKE_MIN_BASE_DAYS = 3     # 7日平均に必要な比較できる日数（足りなければ前日と比べる）
REPEAT_MIN = 5              # 同じ商品の価格更新失敗による終了の繰り返しがこの件数以上
SAME_CAUSE_MIN = 10         # 価格更新の失敗の同じ原因が対象日・前日ともこの件数以上
LONG_UNRESOLVED_HOURS = 72  # 判定不可がこの時間以上続く商品（判定の改修が要る兆候）
ALERT_MARKS = ("【重大】", "【要確認】")
SPIKE_TITLE = "価格更新失敗による終了が急増"


def _price_end_spike(ops):
    """(急増か, 対象日の件数, 比較の説明)。"""
    t, ne, covered = ops["target"], ops["normal_ends"], ops["covered"]
    prev = t - timedelta(days=1)
    n = ne[t].get(PRICE_END_REASON, 0)
    base_days = [d for d in ops["days"] if d != t and covered(d)]
    prev_txt = f"前日 {ne[prev].get(PRICE_END_REASON, 0)}件" if covered(prev) else f"前日 {NA}"
    if len(base_days) >= SPIKE_MIN_BASE_DAYS:
        base = sum(ne[d].get(PRICE_END_REASON, 0) for d in base_days) / len(base_days)
        cmp_txt = f"{prev_txt}・直近7日平均 {base:.1f}件（{len(base_days)}日）"
    elif covered(prev):
        base = ne[prev].get(PRICE_END_REASON, 0)
        cmp_txt = f"{prev_txt}（7日平均は比較できる日が {len(base_days)}日のため前日と比較）"
    else:
        base = None
        cmp_txt = "比較データなし（件数だけで判断）"
    spike = n >= SPIKE_MIN and (base is None or n >= SPIKE_RATIO * base)
    return spike, n, cmp_txt


def attention_items(ops) -> list:
    """
    調査・改修の要否の判断材料 [(区分, 根拠, 調査先)]。通常は空。
    既存の「0. 全体の状態」の【重大】【要確認】はここに重ねて出さない（件名の件数には数える）。
    """
    t, covered = ops["target"], ops["covered"]
    prev = t - timedelta(days=1)
    items = []
    detail = ops.get("price_end_detail")
    causes_t = ok_fail(ops["stats"][t]["価格更新"])[1] if covered(t) else {}
    fail_t = sum(causes_t.values())

    # 1. 価格更新失敗による終了の急増
    spike, n, cmp_txt = _price_end_spike(ops)
    if spike:
        parts = [f"{t:%m/%d} {n}件（{cmp_txt}）"]
        if causes_t:
            c, k = max(causes_t.items(), key=lambda x: x[1])
            parts.append(f"価格更新の失敗 {fail_t}件のうち「{c}」{k}件")
        if detail:
            top = sorted(detail, key=lambda x: -x[2])[:3]
            parts.append("内訳 " + "・".join(f"{SHORT.get(vn, vn)} {acc} {k}件" for vn, acc, k, _ in top))
        elif detail is None and "price_end_detail" in ops:
            parts.append(f"アカウント別の内訳は{NA}")
        items.append((SPIKE_TITLE, "。".join(parts),
                      "trx.listings（delete_reason=価格更新失敗 の error_message・相手の出品ID）、ログの [PRICE_FAIL_ENDED]"))

    # 2. 同じ商品が 再出品 → 価格更新失敗 → 終了 を繰り返している
    if detail:
        rep = sum(x[3] for x in detail)
        if rep >= REPEAT_MIN:
            top = sorted((x for x in detail if x[3]), key=lambda x: -x[3])[:3]
            items.append(("同じ商品の価格更新失敗による終了が繰り返し",
                          f"{t:%m/%d} の終了 {n}件のうち {rep}件は、同じアカウント・同じ仕入先商品が過去30日にも"
                          f"価格更新失敗で終了（" + "・".join(f"{SHORT.get(vn, vn)} {acc} {r}件" for vn, acc, _, r in top)
                          + "）。再出品しても価格更新失敗（重複出品・販売上限）で終わる疑い",
                          "出品時の重複の確認（publish_ebay）と、25002 の error_message にある既存の出品"))

    # 3. 価格更新の失敗が同じ原因で続く（急増として出していない時だけ）
    if not spike and covered(t) and covered(prev):
        causes_p = ok_fail(ops["stats"][prev]["価格更新"])[1]
        for c, k in sorted(causes_t.items(), key=lambda x: -x[1]):
            if k >= SAME_CAUSE_MIN and causes_p.get(c, 0) >= SAME_CAUSE_MIN:
                items.append(("価格更新の同じ失敗が続いている",
                              f"「{c}」{t:%m/%d} {k}件・前日 {causes_p[c]}件（価格更新の失敗 {fail_t}件中）",
                              "価格更新のログ・trx.listings の error_message"))

    # 4. 判定不可が長く続く商品（判定できない状態が解消していない）
    now = ops["now"]
    long_und = [i for i in ops["issues"] if i["issue_kind"] == "判定不可"
                and now - i["first_at"] >= timedelta(hours=LONG_UNRESOLVED_HOURS)]
    if long_und:
        by_cause = defaultdict(int)
        for i in long_und:
            by_cause[(SHORT.get(i["vendor_name"], i["vendor_name"]), (i["cause"] or "不明")[:40])] += 1
        top = sorted(by_cause.items(), key=lambda x: -x[1])[:3]
        items.append((f"判定不可が{LONG_UNRESOLVED_HOURS}時間以上続く商品",
                      f"{len(long_und)}件（" + "・".join(f"{v} {c} {k}件" for (v, c), k in top) + "）",
                      "check_remaining のログ（[YS_STOCK] [STATUS] [RETRY_RESULT]）と判定の条件"))
    return items


def missing_parts(ops) -> list:
    """
    要確認の判定に使えなかった（欠測の）項目 [説明]。欠測があれば【平常】・調査不要とは言わない（2026-12-18）。
      - price_end_detail が None（キーがあって値が None = 内訳の取得に失敗）。[] は0件の正常、
        キーが無い（この機能より前に作った ops）は欠測にしない
      - 対象日の在庫チェック・価格更新の実績が集計不可（covered でない）: 価格更新の失敗の原因・同じ失敗の継続を判定できない
    """
    out = list(ops.get("missing", []))
    if "price_end_detail" in ops and ops["price_end_detail"] is None:
        err = ops.get("price_end_detail_error")
        out.append("価格更新失敗による終了のアカウント別内訳・同じ商品の繰り返し（取得失敗"
                   + (f" {err}" if err else "") + "）")
    if not ops["covered"](ops["target"]):
        out.append(f"{ops['target']:%m/%d} の在庫チェック・価格更新の実績（記録なし）: 価格更新の失敗の原因・同じ失敗の継続")
    return out


def subject_tag(ops) -> str:
    """
    件名の先頭。全体を集計できなければ【集計不可】。要確認があれば件数と最初の1件の見出し（急増は件数も）。
    一部が欠測なら【一部集計不可】を付ける（要確認があれば両方。欠測だけなら【平常】にしない）。
    例: 【要調査 2件】価格更新失敗による終了が急増 32件 ほか｜
        【要調査 1件・一部集計不可】価格更新失敗による終了が急増 32件｜
        【一部集計不可】
    """
    if ops is None:
        return f"【{NA}】"
    items = attention_items(ops)
    marks = [s for s in summary_lines(ops) if s.startswith(ALERT_MARKS)]
    missing = missing_parts(ops)
    n = len(items) + len(marks)
    if not n:
        return "【一部集計不可】" if missing else "【平常】"
    if items:
        head = items[0][0]
        if head == SPIKE_TITLE:
            head += f" {_price_end_spike(ops)[1]}件"
    else:
        head = marks[0].split("】", 1)[1][:30]
    return f"【要調査 {n}件{'・一部集計不可' if missing else ''}】{head}{' ほか' if n > 1 else ''}｜"


def attention_rows(ops) -> list:
    """メールの冒頭の要確認欄の行 [区分, 根拠, 調査先]。欠測は要確認と並べて必ず出す。"""
    rows = [list(x) for x in attention_items(ops)]
    marks = [s for s in summary_lines(ops) if s.startswith(ALERT_MARKS)]
    if marks:
        rows.append(["全体の状態に【重大】【要確認】あり", f"{len(marks)}件: " + " / ".join(marks)[:300],
                     "下の「0. 全体の状態」"])
    missing = missing_parts(ops)
    if missing:
        rows.append(["一部集計不可（この項目は判定していない）", " / ".join(missing),
                     "trx.listings（内訳の照会 SQL_PRICE_END_DETAIL）・trx.inventory_ops_stats"])
    if not rows or (missing and len(rows) == 1):
        _, n, cmp_txt = _price_end_spike(ops)
        detail = ops.get("price_end_detail")
        rep = "" if detail is None else f"同じ商品の繰り返し {sum(x[3] for x in detail)}件。"
        rows.append(["要調査なし（集計できた範囲）" if missing else "調査・改修の必要なし",
                     f"価格更新失敗による終了 {n}件（{cmp_txt}）。{rep}"
                     f"判定不可が{LONG_UNRESOLVED_HOURS}時間以上続く商品なし", "-"])
    return rows


def sections(ops) -> list:
    """[(見出し, 注記, 見出し行, 行)]"""
    t = ops["target"]
    prev = t - timedelta(days=1)
    out = []
    covered_t, covered_p = ops["covered"](t), ops["covered"](prev)

    # 在庫チェック（仕入先別）
    if covered_t:
        cur = check_by_vendor(ops["stats"][t]["在庫チェック"])
        prv = check_by_vendor(ops["stats"][prev]["在庫チェック"]) if covered_p else None
        rows = []
        tot = defaultdict(int)
        for v in ops.get("vendors", VENDORS):
            c = cur[v]
            und = c["results"]["判定不可"] + c["results"]["例外"]
            avg = _avg(week_values(ops, lambda d, v=v: check_by_vendor(ops["stats"][d]["在庫チェック"])[v]["items"]))
            vals = {"items": c["items"], "販売中": c["results"]["販売中"], "売り切れ": c["results"]["売り切れ"],
                    "削除": c["results"]["削除"], "other": check_other(c), "und": und,
                    "retried_ok": c["retried_ok"], "retried_ng": c["retried_ng"]}
            for k, n in vals.items():
                tot[k] += n
            if prv:
                tot["prev"] += prv[v]["items"]
            if avg is not None:
                tot["avg"] += avg
                tot["avg_n"] += 1
            rows.append([SHORT[v], f"{c['items']:,}", f"{vals['販売中']:,}", f"{vals['売り切れ']:,}",
                         f"{vals['削除']:,}", f"{vals['other']:,}", f"{und:,}", _rate(c["items"] - und, c["items"]),
                         f"{c['retried_ok']:,}", f"{c['retried_ng']:,}",
                         f"{prv[v]['items']:,}" if prv else NA, f"{avg:,.0f}" if avg is not None else NA])
        rows.append(["合計", f"{tot['items']:,}", f"{tot['販売中']:,}", f"{tot['売り切れ']:,}", f"{tot['削除']:,}",
                     f"{tot['other']:,}", f"{tot['und']:,}", _rate(tot["items"] - tot["und"], tot["items"]),
                     f"{tot['retried_ok']:,}", f"{tot['retried_ng']:,}", f"{tot['prev']:,}" if prv else NA,
                     f"{tot['avg']:,.0f}" if tot["avg_n"] else NA])
        out.append(("在庫チェック（仕入先別）",
                    "件数は判定した延べ件数（同じ商品を1日に複数回確認すれば回数分）。成功率 = 判定不可・例外以外の割合。"
                    "納期超過・オークション等 = YS の長納期・取り寄せ・受注生産・予約（出品終了）、メルカリのオークションなど。"
                    "retry回復 = retry のあと判定できた件数、retry未解決 = retry しても判定不可・例外だった件数。",
                    ["仕入先", "件数", "販売中", "売り切れ", "削除", "納期超過・オークション等", "判定不可・例外", "成功率",
                     "retry回復", "retry未解決", "前日の件数", "7日平均"], rows))
        causes = [[SHORT[v], cause, f"{n:,}"] for v in ops.get("vendors", VENDORS) for cause, n in sorted(cur[v]["causes"].items(), key=lambda x: -x[1])]
        if causes:
            out.append(("判定不可・例外の原因", None, ["仕入先", "原因", "件数"], causes))
    else:
        out.append(("在庫チェック（仕入先別）", None, ["項目", "内容"], [["在庫チェックの実績", f"{NA}（記録開始前）"]]))

    # 長期間 判定不可
    long_und = [i for i in ops["issues"] if i["issue_kind"] == "判定不可"
                and ops["now"] - i["first_at"] >= timedelta(hours=LONG_UNDETERMINED_HOURS)]
    out.append((f"判定不可が{LONG_UNDETERMINED_HOURS}時間以上続いている商品", None, ["仕入先", "商品", "発生", "回数", "原因"],
                [[SHORT.get(i["vendor_name"], i["vendor_name"]), i["vendor_item_id"], f"{i['first_at']:%m/%d %H:%M}",
                  str(i["occurrences"]), (i["cause"] or "")[:60]] for i in long_und[:20]]
                or [["-", "なし", "", "", ""]]))

    # 検索ジョブ
    def job_rows(d):
        return ops["stats"][d]["検索ジョブ"]

    old_days = ops.get("job_old_days", set())

    def comparable(d, v):
        """比べてよい日か（旧集計の日の YS は、分割した親・上限未完了が分かれていないので比べない）"""
        return bool(job_rows(d)) and not (d in old_days and v in JOB_SPLIT_VENDORS)

    def success_rate(d, v):
        o = job_by_vendor(job_rows(d)).get(v)
        return o["成功"] / o["jobs"] if o and o["jobs"] else None

    if job_rows(t):
        cur = job_by_vendor(job_rows(t))
        rows = []
        tot = defaultdict(int)
        for v in ops.get("vendors", VENDORS):
            o = cur[v]
            for k in (*JOB_RESULTS, JOB_SPLIT, "jobs"):
                tot[k] += o[k]
            avg = _avg([success_rate(d, v) for d in ops["days"] if d != t and comparable(d, v)])
            prev_rate = success_rate(prev, v) if comparable(prev, v) else None
            label = SHORT[v] + ("（旧集計）" if t in old_days and v in JOB_SPLIT_VENDORS else "")
            rows.append([label, f"{o['jobs']:,}", f"{o['成功']:,}", f"{o['失敗']:,}", f"{o['上限未完了']:,}",
                         f"{o['未完了']:,}", _rate(o["成功"], o["jobs"]),
                         f"{prev_rate:.1%}" if prev_rate is not None else NA,
                         f"{avg:.2%}" if avg is not None else NA, f"{o[JOB_SPLIT]:,}"])
        rows.append(["合計", f"{tot['jobs']:,}", f"{tot['成功']:,}", f"{tot['失敗']:,}", f"{tot['上限未完了']:,}",
                     f"{tot['未完了']:,}", _rate(tot["成功"], tot["jobs"]), "", "", f"{tot[JOB_SPLIT]:,}"])
        out.append(("検索ジョブ（仕入先別）",
                    "ジョブ数 = 成功＋失敗＋上限未完了＋未完了（YS で件数上限を超えて価格範囲を子に分けた親は「分割」に別掲し、"
                    "ジョブ数・成功率に入れない）。成功率 = 成功 ÷ ジョブ数。失敗 = retry しても取得できなかったジョブ。"
                    "上限未完了 = 同じ価格で件数上限（1,500件）を超え、上限まで取得したが全件ではないジョブ。"
                    "未完了 = 送信時点で待ち・処理中。"
                    f"YS の {JOB_SPLIT_SINCE:%m/%d} より前の日は分割の親を成功に含む旧集計のため、前日・7日平均に使いません。",
                    ["仕入先", "ジョブ数", "成功", "失敗", "上限未完了", "未完了", "成功率", "前日の成功率", "7日平均",
                     "分割（親）"], rows))
    else:
        out.append(("検索ジョブ（仕入先別）", None, ["項目", "内容"], [["検索ジョブの実績", NA]]))

    # 価格更新・出品終了
    for kind in ("価格更新", "出品終了"):
        if covered_t:
            cur, causes = ok_fail(ops["stats"][t][kind])
            tot = [sum(x[i] for x in cur.values()) for i in range(3)]
            prv = ok_fail(ops["stats"][prev][kind])[0] if covered_p else None
            ptot = [sum(x[i] for x in prv.values()) for i in range(3)] if prv else None
            rows = [["合計", f"{tot[2]:,}", f"{tot[1]:,}", _rate(tot[0], tot[2]), f"{ptot[1]:,}" if ptot else NA]]
            rows += [[f"失敗の原因: {c}", "", f"{n:,}", "", ""] for c, n in sorted(causes.items(), key=lambda x: -x[1])[:8]]
            note = None
            if kind == "価格更新":
                note = f"再試行待ちのまま出品中（未解決）: {ops['price_pending']}件。原因の「一時的」は5xx・通信エラー等、「個別」は商品ごとのエラー。"
            out.append((kind, note, ["項目", "件数", "失敗", "成功率", "前日の失敗"], rows))
        else:
            out.append((kind, None, ["項目", "内容"], [[f"{kind}の実績", f"{NA}（記録開始前）"]]))

    # 正常に終わった重複出品・規約違反など
    ne = ops["normal_ends"]
    reasons = sorted({r for d in ne for r in ne[d]})
    rows = []
    for r in reasons:
        avg = sum(ne[d].get(r, 0) for d in ops["days"] if d != t) / max(1, len(ops["days"]) - 1)
        rows.append([r, str(ne[t].get(r, 0)), str(ne[prev].get(r, 0)), f"{avg:.1f}"])
    out.append(("価格更新失敗・規約違反などによる出品終了（正常に終了したもの）",
                "価格更新失敗は重複出品・販売上限など。eBay削除はポリシー違反で eBay が削除したもの。",
                ["終了理由", "対象日", "前日", "7日平均"], rows or [["なし", "0", "0", "0"]]))

    # 重大障害・未解決
    rows = [[o["detail"], o["first"], o.get("notified") or "-"] for o in ops["outages"].values()]
    end_open = [i for i in ops["issues"] if i["issue_kind"] in ("出品終了失敗", "仕入不可出品中")]
    rows += [[f"{i['issue_kind']}: {i['account']} eBay {i['listing_id']} {SHORT.get(i['vendor_name'], i['vendor_name'])} "
              f"{i['vendor_item_id']} {(i['cause'] or '')[:50]}", f"{i['first_at']:%m/%d %H:%M}", ""] for i in end_open[:20]]
    hb = ops["heartbeat"]
    rows.append([f"監視（inventory_monitor）の最終実行", f"{hb:%m/%d %H:%M}" if hb else "記録なし", ""])
    out.append(("重大障害・未解決の問題（送信時点）", None, ["内容", "発生", "最終通知"], rows))
    return out
