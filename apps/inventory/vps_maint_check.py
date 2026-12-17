# -*- coding: utf-8 -*-
"""
vps_maint_check.py — VPS のメンテナンス（XServer 2026-12-23 02:00〜08:00、40〜80分の停止）の前後の点検（読み取り専用）。

既存の復旧（各 VPS の apps-watchdog.service が起動時に tmux "watchdog" で scrape worker 2つと watchdog を起動し、
watchdog.py が自分の台の running の取り残しを戻す）を前提に、それが動いたかを見るだけ。
停止・起動・再起動・サービスの変更・通知メール・出品操作はしない（ssh で状態を表示するコマンドと DB の SELECT だけ）。

使い方（mouse で実行。カレントフォルダはどこでもよい）:
  python apps/inventory/vps_maint_check.py snapshot --out-dir DIR   … メンテ前に状態を DIR に保存
  python apps/inventory/vps_maint_check.py check    --out-dir DIR   … メンテ後に、DIR の最新のスナップショットと比べる
  python apps/inventory/vps_maint_check.py selftest [--out-dir DIR] … 判定の自己テスト（DB・ssh に触れない）
  結果は画面と DIR の report_<mode>_<日時>.txt・latest_<mode>.txt に書く（タスクスケジューラーで実行しても残る）。
  手動の試験と当日の結果は別の DIR にする（既定 E:\\temp\\vps_maint_check\\manual）。
  終了コード 0=異常なし / 1=異常あり / 2=点検自体の失敗

異常として表示するもの:
  - ssh できない（停止中・ネットワーク未復旧）
  - apps-watchdog.service が active でない・自動起動でない / tmux "watchdog" が無い / scrape_worker・watchdog の
    プロセスが無い / tailscaled が active でない
  - 再起動の前から残っている running のジョブ（locked_at が起動時刻より前。watchdog の取り残しの戻しが効いていない）
  - pending があるのに、その台が起動後15分以上ジョブを1件も終えていない
  - 出品担当の残り: mst.execute_pcs.account が入ったままで、その台に出品のプロセスが無い
    （出品が途中で止まった。ほかの台がこの割り当てを数えて同じアカウントを担当できない）
参考として表示するもの（異常にはしない）: まだ再起動していない台、メンテ前に動いていた出品・tmux "pub" が止まった
  （途中停止の可能性。出品は自動では再開しない。次の 03:00 の publish_daily で起動）、出品ログの最終更新、
  git の HEAD・未コミットの数の変化、ディスク・メモリ。
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT_DIR = Path(r"E:\temp\vps_maint_check\manual")
STALL_MIN = 15

# 表示だけのコマンド。pgrep の [s] は ssh で動くこのシェル自身の行に一致させないため
REMOTE = r"""
echo "boot=$(uptime -s)"
echo "now=$(date '+%F %T')"
echo "tz=$(date +%z)"
echo "unit_enabled=$(systemctl is-enabled apps-watchdog.service 2>&1)"
echo "unit_active=$(systemctl is-active apps-watchdog.service 2>&1)"
echo "unit_result=$(systemctl show apps-watchdog.service -p Result --value 2>&1)"
echo "unit_started=$(systemctl show apps-watchdog.service -p ActiveEnterTimestamp --value 2>&1)"
echo "tailscaled=$(systemctl is-active tailscaled 2>&1)"
echo "tmux=$(tmux ls -F '#{session_name}' 2>/dev/null | tr '\n' ',')"
echo "scrape_worker=$(pgrep -fc '[a]pps.inventory.scrape_worker')"
echo "watchdog=$(pgrep -fc '[a]pps.inventory.watchdog')"
echo "publish=$(pgrep -fc '[p]ublish_ebay')"
echo "check_remaining=$(pgrep -fc '[c]heck_remaining')"
f=$(ls -t /opt/apps_nostock/logs/*publish* 2>/dev/null | head -1)
echo "publish_log=$([ -n "$f" ] && date -r "$f" '+%F %T') $(basename "$f" 2>/dev/null)"
echo "git=$(git -C /opt/apps_nostock log -1 --format=%h 2>&1)"
echo "dirty=$(git -C /opt/apps_nostock status --porcelain 2>/dev/null | wc -l)"
echo "disk=$(df -h / | tail -1 | awk '{print $5}')"
echo "mem=$(free -m | awk 'NR==2{print $3"/"$2"MB"}')"
echo "journal=$(journalctl -b -u apps-watchdog --no-pager -n 3 -o cat 2>/dev/null | tr '\n' '|' | cut -c1-300)"
"""


def q(cur, sql, *p):
    cur.execute(sql, *p)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def probe(pc, host):
    try:
        kw = {"creationflags": 0x08000000} if os.name == "nt" else {}   # CREATE_NO_WINDOW（タスクで窓を出さない）
        r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", f"root@{host}", REMOTE],
                           capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
                           stdin=subprocess.DEVNULL, **kw)
        if r.returncode != 0:
            return pc, {"ssh": f"失敗 rc={r.returncode} {r.stderr.strip()[:120]}"}
        d = {"ssh": "ok"}
        for line in r.stdout.splitlines():
            if "=" in line:
                k, v = line.split("=", 1)
                d[k.strip()] = v.strip()
        return pc, d
    except Exception as e:
        return pc, {"ssh": f"失敗 {type(e).__name__}: {e}"}


def collect():
    sys.path.insert(0, str(ROOT))
    from apps.common.utils import get_sql_server_connection
    conn = get_sql_server_connection()
    try:
        cur = conn.cursor()
        pcs = q(cur, "SELECT execute_pc, is_active, os_type, connect_host, account FROM mst.execute_pcs ORDER BY execute_pc")
        linux = [(r["execute_pc"], r["connect_host"]) for r in pcs
                 if (r["os_type"] or "").lower() == "linux" and r["connect_host"] and r["is_active"]]
        db = {
            "at": q(cur, "SELECT CONVERT(varchar(19), SYSDATETIME(), 120) t")[0]["t"],
            "pending": q(cur, "SELECT COUNT(*) n FROM trx.scrape_job WHERE status IN ('pending', 'pending2', 'retry_wait')")[0]["n"],
            "accounts": {r["execute_pc"]: (r["account"] or "").strip() or None for r in pcs},
            "workers": {r["w"]: r for r in q(cur, """
                SELECT worker_name w,
                       SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) running,
                       CONVERT(varchar(19), MIN(CASE WHEN status = 'running' THEN locked_at END), 120) oldest_running,
                       CONVERT(varchar(19), MAX(finished_at), 120) last_finished
                  FROM trx.scrape_job
                 WHERE status = 'running' OR finished_at >= DATEADD(HOUR, -12, SYSDATETIME())
                 GROUP BY worker_name""")},
        }
        conn.rollback()
    finally:
        conn.close()
    with ThreadPoolExecutor(8) as ex:
        hosts = dict(ex.map(lambda x: probe(*x), linux))
    return {"taken_at": datetime.now().isoformat(timespec="seconds"), "db": db, "hosts": hosts}


def _dt(s):
    try:
        return datetime.strptime((s or "")[:19], "%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def _jst(s, tz):
    """VPS の時刻（tz は date +%z の +0000 等）を日本時間にする（DB の時刻は日本時間）。"""
    t = _dt(s)
    if t is None:
        return None
    try:
        sign = -1 if tz.startswith("-") else 1
        off = timedelta(hours=int(tz[1:3]), minutes=int(tz[3:5])) * sign
    except Exception:
        return t
    return t - off + timedelta(hours=9)


def judge(prev, cur):
    problems, notes = [], []
    db = cur["db"]
    now = _dt(db["at"]) or datetime.now()
    accounts = db.get("accounts") or {}
    for pc, h in sorted(cur["hosts"].items()):
        p = (prev or {}).get("hosts", {}).get(pc, {})
        if h.get("ssh") != "ok":
            problems.append(f"{pc}: ssh できない（{h.get('ssh')}）")
            continue
        boot = _jst(h.get("boot", ""), h.get("tz", "+0900"))
        rebooted = bool(p.get("boot")) and h.get("boot") != p.get("boot")
        tm = [s for s in h.get("tmux", "").split(",") if s]
        acct = accounts.get(pc)
        notes.append(
            f"{pc}: 起動 {boot:%m/%d %H:%M}{'（再起動あり）' if rebooted else ''} unit={h.get('unit_active')}"
            f"/{h.get('unit_enabled')} tmux={tm} worker={h.get('scrape_worker')} watchdog={h.get('watchdog')} "
            f"publish={h.get('publish')} 出品担当={acct or 'なし'} remaining={h.get('check_remaining')} "
            f"tailscale={h.get('tailscaled')} git={h.get('git')} dirty={h.get('dirty')} disk={h.get('disk')} "
            f"mem={h.get('mem')}" if boot else f"{pc}: 起動時刻不明 {h}")
        if h.get("publish_log"):
            notes.append(f"  {pc}: 出品ログの最終更新 {h['publish_log']}")
        if prev and p and not rebooted:
            notes.append(f"  {pc}: まだ再起動していない（スナップショットと同じ起動時刻）")
        bad = []
        if h.get("unit_active") != "active":
            bad.append(f"apps-watchdog.service={h.get('unit_active')}（Result={h.get('unit_result')}）")
        if h.get("unit_enabled") != "enabled":
            bad.append(f"apps-watchdog.service が自動起動でない（{h.get('unit_enabled')}）")
        if "watchdog" not in tm:
            bad.append("tmux \"watchdog\" が無い")
        if (h.get("scrape_worker") or "0") == "0":
            bad.append("scrape_worker のプロセスが無い")
        if (h.get("watchdog") or "0") == "0":
            bad.append("watchdog のプロセスが無い")
        if h.get("tailscaled") != "active":
            bad.append(f"tailscaled={h.get('tailscaled')}")
        if acct and (h.get("publish") or "0") == "0":
            bad.append(f"出品担当 {acct} の割り当てが残っている（出品のプロセスが無い。途中で止まった出品の残り）")
        w = db["workers"].get(pc) or {}
        if boot and w.get("running") and _dt(w.get("oldest_running")) and _dt(w["oldest_running"]) < boot:
            bad.append(f"起動前からの running のジョブが残っている（最古 {w['oldest_running']}・{w['running']}件）")
        lf = _dt(w.get("last_finished"))
        if boot and db["pending"] and now - boot > timedelta(minutes=STALL_MIN) and (lf is None or lf < boot):
            bad.append(f"起動後{STALL_MIN}分以上ジョブを終えていない（最後 {w.get('last_finished')}・pending {db['pending']}件）")
        if p and p.get("ssh") == "ok":
            if (p.get("publish") or "0") != "0" and (h.get("publish") or "0") == "0":
                notes.append(f"  {pc}: 参考 メンテ前に動いていた出品（{p.get('publish')}）が今は無い（途中停止の可能性。"
                             "自動では再開しない。次の 03:00 の publish_daily で起動）")
            if "pub" in (p.get("tmux") or "") and "pub" not in tm:
                notes.append(f"  {pc}: 参考 tmux \"pub\"（出品ループ）がメンテ前にはあったが今は無い")
            if p.get("git") and p.get("git") != h.get("git"):
                notes.append(f"  {pc}: 参考 git HEAD {p.get('git')} → {h.get('git')}")
        for b in bad:
            problems.append(f"{pc}: {b}")
    for w, r in sorted(db["workers"].items()):
        if w and w not in cur["hosts"] and r.get("running") and _dt(r.get("oldest_running")) \
                and now - _dt(r["oldest_running"]) > timedelta(hours=2):
            notes.append(f"参考 {w}: running {r['running']}件が {r['oldest_running']} から残っている（VPS 以外）")
    return problems, notes


def _host(boot="2026-12-23 03:10:00", **kw):
    h = {"ssh": "ok", "boot": boot, "tz": "+0900", "unit_enabled": "enabled", "unit_active": "active",
         "tailscaled": "active", "tmux": "watchdog,", "scrape_worker": "2", "watchdog": "1", "publish": "0",
         "check_remaining": "0", "git": "abc1234", "dirty": "0"}
    h.update(kw)
    return h


def selftest():
    """判定の自己テスト（DB・ssh に触れない）。失敗した項目の一覧を返す。"""
    fails = []

    def case(name, prev, cur, expect):
        problems, _ = judge(prev, cur)
        got = " | ".join(problems)
        for e in expect:
            if e not in got:
                fails.append(f"{name}: 「{e}」が無い（{got or '異常なし'}）")
        if not expect and problems:
            fails.append(f"{name}: 異常なしのはずが {got}")

    db = {"at": "2026-12-23 08:15:00", "pending": 10, "accounts": {"vps1": None},
          "workers": {"vps1": {"running": 0, "oldest_running": None, "last_finished": "2026-12-23 08:10:00"}}}
    prev = {"hosts": {"vps1": _host(boot="2026-12-07 10:00:00", publish="1", tmux="watchdog,pub,")}}
    case("正常", prev, {"db": db, "hosts": {"vps1": _host()}}, [])
    case("ssh 失敗", prev, {"db": db, "hosts": {"vps1": {"ssh": "失敗 rc=255"}}}, ["ssh できない"])
    case("unit 停止", prev, {"db": db, "hosts": {"vps1": _host(unit_active="failed", unit_enabled="disabled")}},
         ["apps-watchdog.service=failed", "自動起動でない"])
    case("プロセス無し", prev, {"db": db, "hosts": {"vps1": _host(tmux="", scrape_worker="0", watchdog="0",
                                                                  tailscaled="inactive")}},
         ["tmux \"watchdog\" が無い", "scrape_worker のプロセスが無い", "watchdog のプロセスが無い", "tailscaled=inactive"])
    db2 = dict(db, accounts={"vps1": "川島"})
    case("出品担当の残り", prev, {"db": db2, "hosts": {"vps1": _host()}}, ["出品担当 川島 の割り当てが残っている"])
    case("出品中は残りでない", prev, {"db": db2, "hosts": {"vps1": _host(publish="1")}}, [])
    db3 = dict(db, workers={"vps1": {"running": 2, "oldest_running": "2026-12-23 01:50:00",
                                     "last_finished": "2026-12-23 08:10:00"}})
    case("起動前の running", prev, {"db": db3, "hosts": {"vps1": _host()}}, ["起動前からの running"])
    db4 = dict(db, workers={"vps1": {"running": 0, "oldest_running": None, "last_finished": "2026-12-23 01:59:00"}})
    case("起動後に止まっている", prev, {"db": db4, "hosts": {"vps1": _host()}}, ["起動後15分以上ジョブを終えていない"])
    # VPS が UTC の時も日本時間に直して比べる（12/22 18:10 UTC = 12/23 03:10 JST の起動は 01:50 JST の running より後）
    case("UTC の起動時刻", prev, {"db": db3, "hosts": {"vps1": _host(boot="2026-12-22 18:10:00", tz="+0000")}},
         ["起動前からの running"])
    _, notes = judge(prev, {"db": db, "hosts": {"vps1": _host()}})
    if not any("途中停止の可能性" in n for n in notes):
        fails.append("メンテ前の出品が止まった参考表示が無い")
    if judge(None, {"db": db, "hosts": {"vps1": _host()}})[0]:
        fails.append("スナップショット無しで異常になった")
    return fails


def main(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", nargs="?", default="check", choices=["snapshot", "check", "selftest"])
    ap.add_argument("--out-dir", default=None)
    a = ap.parse_args(argv)
    out_dir = Path(a.out_dir) if a.out_dir else (None if a.mode == "selftest" else DEFAULT_OUT_DIR)
    started = datetime.now()
    lines = [f"vps_maint_check {a.mode} 開始 {started:%Y-%m-%d %H:%M:%S} script={Path(__file__).resolve()}"
             f" user={os.environ.get('USERNAME') or os.environ.get('USER')} out_dir={out_dir}"]
    code = 0
    try:
        if a.mode == "selftest":
            fails = selftest()
            lines.append("自己テスト: " + ("OK" if not fails else f"失敗 {len(fails)}件"))
            lines += ["  - " + f for f in fails]
            code = 1 if fails else 0
        else:
            out_dir.mkdir(parents=True, exist_ok=True)
            cur = collect()
            if a.mode == "snapshot":
                path = out_dir / f"snapshot_{started:%Y%m%d_%H%M%S}.json"
                path.write_text(json.dumps(cur, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
                problems, notes = judge(None, cur)
                lines.append(f"保存: {path}")
            else:
                snaps = sorted(out_dir.glob("snapshot_*.json"))
                prev = json.loads(snaps[-1].read_text(encoding="utf-8")) if snaps else None
                lines.append(f"比較するスナップショット: {snaps[-1] if snaps else '(なし: 再起動の有無は判定しない)'}")
                (out_dir / f"check_{started:%Y%m%d_%H%M%S}.json").write_text(
                    json.dumps(cur, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
                problems, notes = judge(prev, cur)
            lines.append(f"DB {cur['db']['at']} pending {cur['db']['pending']}件")
            lines += notes
            lines.append("異常: " + ("なし" if not problems else f"{len(problems)}件"))
            lines += ["  - " + pr for pr in problems]
            code = 1 if problems else 0
    except Exception as e:
        lines.append(f"点検自体に失敗: {type(e).__name__}: {e}")
        code = 2
    lines.append(f"終了コード {code}（0=異常なし 1=異常あり 2=点検自体の失敗） {datetime.now():%H:%M:%S}")
    text = "\n".join(lines) + "\n"
    try:
        print(text, end="")
    except Exception:
        pass   # pythonw（画面なし）で実行した時
    if out_dir:
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / f"report_{a.mode}_{started:%Y%m%d_%H%M%S}.txt").write_text(text, encoding="utf-8")
            (out_dir / f"latest_{a.mode}.txt").write_text(text, encoding="utf-8")
        except Exception:
            code = 2
    return code


if __name__ == "__main__":
    if sys.stdout:
        try:
            sys.stdout.reconfigure(encoding="utf-8")
        except Exception:
            pass
    sys.exit(main(sys.argv[1:]))
