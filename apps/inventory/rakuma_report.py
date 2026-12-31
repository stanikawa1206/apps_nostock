"""日次メール専用。出品数はlisting単位、巡回は仕入元商品単位。履歴は既存ログのみ。"""
from collections import Counter
from datetime import datetime, timedelta
import re

from apps.inventory import rakuma_lane as lane
from apps.adapters import rakuma_outage as outage


def previous(path, start, records, alerts):
    if not path.exists():
        return "監視ログなし"
    samples = []
    with path.open(encoding="utf8", errors="replace") as stream:
        for line in stream:
            match = re.search(r"ラクマ専用 開始=([\d: -]{19}) 残り=(\d+)", line)
            if match:
                then = datetime.fromisoformat(match[1])
                if then < start:
                    counts = re.findall(r"\('(?:x[^']+)', (\d+), datetime.datetime", line)
                    samples.append((then, int(match[2]), line[:16], sum(map(int, counts))))
    if not samples:
        return "初回または前回記録なし"
    then, left, at, seen = samples[-1]
    missed = sum(1 for live, listed, sku, checked, *_ in records
                 if live and listed and listed < then and sku and (not checked or checked < then))
    if missed:
        alerts.append(f"【重大】ラクマ前回巡回の確認記録なし {missed:,}商品")
    return (f"{then:%m/%d %H:%M} 開始、{at} 最終観測時に確認済み{seen:,}件・残り{left:,}件"
            f"（今回開始まで {duration(start-then)}。前回の確定件数は未保存）")


def duration(delta):
    mins = max(0, int(delta.total_seconds()/60))
    return f"{mins//60}時間{mins%60:02d}分"


def normal_alerts(cur, status, now, cycles, split):
    alerts = []
    if not status or status.get("state") != "running":
        return ["【要確認】通常巡回の稼働記録なし・停止中"]
    phase = status.get("phase", "")
    deadline = 20 if "check_remaining" in phase else 60
    last = status.get("last_progress_at") or status.get("phase_started_at")
    if status.get("outstanding") and last and now-datetime.fromisoformat(last) >= timedelta(minutes=deadline):
        alerts.append(f"【要確認】通常 {phase} が{deadline}分以上停滞")
    # 現サイクルの未着手分は除き、直近完了サイクルの開始より古いものだけを調査。
    if status.get("updated_at") and now-datetime.fromisoformat(status["updated_at"]) >= timedelta(minutes=30):
        alerts.append("【要確認】通常巡回の状態更新が30分以上停止")
    if cycles:
        since = cycles[-1].started
        rows = cur.execute("""
            SELECT l.vendor_name,COUNT(DISTINCT l.vendor_item_id)
            FROM trx.listings l LEFT JOIN trx.vendor_item v ON v.vendor_name=l.vendor_name
                AND v.vendor_item_id=l.vendor_item_id
            WHERE l.is_deleted=0 AND l.start_time<? AND (?=0 OR l.vendor_name<>N'ラクマ')
              AND (v.last_checked_at IS NULL OR v.last_checked_at<?)
              AND (v.remaining_check_at IS NULL OR v.remaining_check_at<?)
            GROUP BY l.vendor_name""", since, int(split), since, since).fetchall()
        for vendor, count in rows:
            alerts.append(f"【要確認】{vendor} 前回巡回開始以降に確認記録がない出品 {count:,}商品")
    return alerts


def snapshot(conn, root, now, status, cycles, prior):
    cur = conn.cursor()
    start, live, yesterday, latest, missing = cur.execute(f"""
        SELECT {lane.EPOCH}, COUNT(CASE WHEN is_deleted=0 THEN 1 END),
          COUNT(CASE WHEN start_time<=? AND (is_deleted=0 OR deleted_at>?) THEN 1 END),
          MAX(CASE WHEN is_deleted=0 THEN start_time END),
          COUNT(CASE WHEN start_time IS NULL OR (is_deleted=1 AND deleted_at IS NULL) THEN 1 END)
        FROM trx.listings WHERE vendor_name=N'ラクマ'""", now-timedelta(days=1), now-timedelta(days=1)).fetchone()
    split = bool(start or not live)
    data = dict(split=split, active=bool(start), live=live, rows=[], note="", missing=[],
                zero=not live and (prior is True or (prior is None and bool(start or yesterday))))
    data["alerts"] = normal_alerts(cur, status, now, cycles, split)
    conn.commit()
    if not start or not live:
        return data
    rows, alerts = data["rows"], data["alerts"]
    # 対象から外れた出品でも、巡回中に確認済みなら完了実績に残す。
    records = cur.execute("""
        WITH skus AS (
          SELECT vendor_item_id, MAX(IIF(is_deleted=0,1,0)) live, MIN(start_time) listed
          FROM trx.listings WHERE vendor_name=N'ラクマ' AND (is_deleted=0 OR deleted_at>=?)
          GROUP BY vendor_item_id)
        SELECT s.live,s.listed,v.vendor_item_id,v.remaining_check_at,v.remaining_check_by,v.status
        FROM skus s LEFT JOIN trx.vendor_item v ON v.vendor_name=N'ラクマ'
          AND v.vendor_item_id=s.vendor_item_id""",start).fetchall()
    config = cur.execute("""SELECT running,blocked FROM mst.fetch_panel
                         WHERE control_key='fetch.R.check_remaining'""").fetchone()
    paused = {r[0] for r in cur.execute(f"""SELECT param_key FROM mst.control
        WHERE param_value>{outage.NOW_SEC_SQL} AND param_key IN (?,?,?)""",
        outage.KEY_STOCK_UNTIL, *(outage.rate_limit_key(h) for h in lane.HOSTS))}
    probes = cur.execute("""SELECT control_key,last_seen,probe_result FROM trx.fetch_health
        WHERE host=N'@connect' AND control_key LIKE 'fetch.R.%'""").fetchall()
    held = cur.execute("SELECT 1 FROM mst.control WHERE param_key=N'ラクマ403_確認待ち' AND param_value>0").fetchone()
    conn.commit()
    if cur.execute(f"SELECT {lane.EPOCH}").fetchval() != start:
        raise RuntimeError("集計中に巡回切替")
    conn.commit()
    delta = f"{live-yesterday:+,}件" if not missing else "不明（日時欠測）"
    # 定期削除の実行モジュールは読み込み時に副作用があるため、固定日数だけを参照。
    source = (root/"apps/publish/delete_ebay_daily.py").read_text(encoding="utf-8-sig")
    match = re.search(r"(?m)^DAYS_THRESHOLD\s*=\s*(\d+)\s*$", source)
    end = latest.date()+timedelta(days=int(match[1])) if match and latest else None
    if not end:
        data["missing"].append("定期削除日")
    elif end < now.date():
        alerts.append("【要確認】ラクマの最終定期削除予定日を過ぎても出品が残っています")
    rows.extend([["出品残数", f"{live:,}件（前日同時刻 {yesterday:,}件、差 {delta}）" if not missing else f"{live:,}件（前日比 {delta}）"],
                 ["最終終了予定", f"{end:%Y/%m/%d}（最終出品日＋{match[1]}日。早期終了・削除失敗で変動）" if end else "算出不可"]])
    describe(data, start, now, records, config, paused)
    rows.append(["前回巡回", previous(root/"logs/inventory_monitor.log", start, records, alerts)])
    data["watch"] = bool(held)
    if held:
        results = {k.split(".")[-1]: (t, msg) for k,t,msg in probes}
        stale = False
        for key, title in (("heavy_check_detail","商品詳細"),("fetch_active","販売中検索"),("fetch_sold","売り切れ検索")):
            at, msg = results.get(key, (None, None))
            stale |= not at or now-at >= timedelta(minutes=30)
            rows.append(["403監視・"+title, msg or "記録なし"])
        if stale:
            alerts.append("【要確認】ラクマ403監視が30分以上未更新または記録なし")
        data["note"] = "広域403は経過観察。検索・新規出品は専用運用のため停止中です。"
    else:
        data["note"] = "広域403の確認待ちなし。専用運用は継続中。"
    return data


def describe(data, start, now, records, config, paused):
    rows, alerts = data["rows"], data["alerts"]
    done, hosts, last = Counter(), Counter(), {}
    left = removed = orphan = recent = 0
    for live, listed, sku, at, host, result in records:
        if at and at >= start:
            done[result or "不明"] += 1
            hosts[host] += 1
            last[host] = max(at, last.get(host, start))
            removed += int(not live)
            recent += int(at >= now-timedelta(hours=1))
        elif live:
            left += 1
            orphan += int(not sku)
    count = sum(done.values())
    elapsed = now-start
    total = count+left
    if not total:
        raise ValueError("出品と巡回対象が不一致")
    data["progress"] = f"{count/total:.1%}"
    speed = recent/max(1/60, min(1, elapsed.total_seconds()/3600))
    run, block = config
    if orphan:
        alerts.append(f"【重大】ラクマの仕入元データ欠落 {orphan}件")
    if not run:
        rows.append(["運用設定", "在庫確認は手動停止中"])
    if left and block:
        alerts.append("【重大】ラクマ個別在庫が障害停止")
    if left and run and elapsed >= timedelta(hours=24):
        alerts.append(("【重大】ラクマ巡回30時間超" if elapsed >= timedelta(hours=30) else "【要確認】ラクマ巡回24時間超"))
    stalled = []
    for host in lane.HOSTS:
        at = last.get(host, start)
        label = "稼働" if host in last else "開始待ち"
        if not left:
            label = "完了"
        elif not run:
            label = "手動停止"
        elif block or outage.KEY_STOCK_UNTIL in paused or outage.rate_limit_key(host) in paused:
            label = "制限待ち"
        elif left and now-at >= timedelta(minutes=20):
            stalled.append(host)
            label = "20分以上停滞"
        rows.append([host, f"{hosts[host]:,}件・{label}" + (f"（最終 {at:%m/%d %H:%M}）" if host in last else "")])
    if stalled:
        alerts.append(("【重大】" if len(stalled)==2 else "【要確認】")+"ラクマ20分以上停滞 "+", ".join(stalled))
    if done["判定不可"]+done["例外"] >= max(1, count*.02):
        alerts.append("【要確認】ラクマ巡回の判定不可・例外が2%以上")
    eta = "算出保留"
    if not left:
        eta = "確認完了"
    elif speed and run and not block and not paused and not stalled:
        eta = f"{now+timedelta(hours=left/speed):%m/%d %H:%M}頃（直近 {speed:,.0f}件/時）"
    rows[2:2] = [
        ["巡回進捗", f"{count:,} / {total:,}商品（{data['progress']}）・残り {left:,}商品"],
        ["確認後に出品終了", f"{removed:,}商品（確認済みに含む）"],
        ["開始・経過", f"{start:%m/%d %H:%M} 開始・{duration(elapsed)}"],
        ["完了見込み", eta],
        ["判定結果", "　".join(f"{k} {done[k]:,}" for k in dict.fromkeys(["販売中","売り切れ","削除","判定不可",*done]))]]
