[CmdletBinding(DefaultParameterSetName='Run')]
param(
    [Parameter(Mandatory, ParameterSetName='Install')][switch]$Install,
    [Parameter(Mandatory, ParameterSetName='Run')][ValidateSet('remaining','publish')][string]$Kind,
    [Parameter(Mandatory, ParameterSetName='Update')][switch]$UpdateOnly,
    [string]$SharedRoot = '\\sqlserver.tail35bb80.ts.net\apps_nostock'
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = Join-Path $root '.venv\Scripts\python.exe'
Set-Location -LiteralPath $root

# 自動更新はこの端末だけ。mouse等の開発・親PCは対象外。
$AutoUpdatePcs = @('hp-pc')
$TrustedOrigin = '^https://github\.com/stanikawa1206/apps_nostock(\.git)?$'
$IdleCheckMinutes = 30
$JobPattern = 'apps\.publish\.publish_ebay\b|apps\.inventory\.check_remaining_ebay\b|run_requested_windows_worker'
$env:PYTHONIOENCODING = 'utf-8'
try { [Console]::OutputEncoding = [Text.Encoding]::UTF8 } catch { }
$logDir = Join-Path $root 'logs'
if (!(Test-Path -LiteralPath $logDir)) { New-Item -ItemType Directory -Path $logDir | Out-Null }

function Write-UpdateLog([string]$message) {
    $line = '{0} [{1}] {2}' -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $PID, $message
    Add-Content -LiteralPath (Join-Path $logDir ("windows_worker_update_{0}.log" -f (Get-Date -Format yyyyMMdd))) -Value $line -Encoding UTF8
}

function ConvertTo-LogText {
    # ネイティブコマンドの stderr 行を文字列化（空行が RemoteException と表示されるのを除く）。
    ($input | ForEach-Object { "$_" } | Where-Object { $_ -ne 'System.Management.Automation.RemoteException' }) -join "`n"
}

function Invoke-Git {
    # 認証画面や無期限待ちを出さない。出力は呼び出し元でログに残す。
    $env:GIT_TERMINAL_PROMPT = '0'
    $env:GCM_INTERACTIVE = 'never'
    $ErrorActionPreference = 'Continue'
    $out = & git -c http.lowSpeedLimit=1000 -c http.lowSpeedTime=60 @args 2>&1 | ConvertTo-LogText
    return [pscustomobject]@{ Code = $LASTEXITCODE; Out = $out.Trim() }
}

function Send-UpdateAlert([string]$reason) {
    # 同じ理由の通知は6時間に1回まで。通知失敗でも処理は止めない。
    $state = Join-Path $logDir 'windows_worker_update_alert.txt'
    $key = $reason -replace '\s+', ' '
    if (Test-Path -LiteralPath $state) {
        $last = Get-Item -LiteralPath $state
        if ((Get-Content -Raw -LiteralPath $state).Trim() -eq $key -and ((Get-Date) - $last.LastWriteTime).TotalHours -lt 6) { return }
    }
    Set-Content -LiteralPath $state -Value $key -Encoding UTF8
    $ErrorActionPreference = 'Continue'
    try {
        # 本文は引数だと PowerShell 5.1 で " を含むと分割されるため環境変数で渡す。
        $env:NOSTOCK_ALERT_SUBJECT = "[$env:COMPUTERNAME] worker自動更新失敗"
        $env:NOSTOCK_ALERT_BODY = $reason
        $out = & $python -c "import os, sys; from apps.common.utils import notify_windows_worker; notify_windows_worker(sys.argv[1], os.environ['NOSTOCK_ALERT_SUBJECT'], os.environ['NOSTOCK_ALERT_BODY'])" $SharedRoot 2>&1 | ConvertTo-LogText
        Write-UpdateLog ("alert sent={0}: {1} {2}" -f ($LASTEXITCODE -eq 0), $reason, $out.Trim())
    } catch { Write-UpdateLog "alert failed: $($_.Exception.Message)" }
}

function Test-RepoBusy {
    # 依頼で動く出品・在庫確認（再起動を繰り返しながら1回の依頼を処理する）の実行中は更新しない。
    # watchdog・scrape_worker 等の常駐は対象外: VPS の git pull と同じく、動いている版はメモリ上のまま続き、
    # 自然に再起動した時に新しい版になる（常駐を待つと永久に更新できないため。強制停止もしない）。
    $busy = @(Get-CimInstance Win32_Process -Filter "Name='python.exe' OR Name='pythonw.exe'" -ErrorAction SilentlyContinue | Where-Object {
        "$($_.CommandLine)" -match $JobPattern
    })
    foreach ($k in 'remaining','publish','recovery') {
        $marker = Join-Path $logDir "windows_worker_$k.running"
        if (Test-Path -LiteralPath $marker) {
            try { ([IO.File]::Open($marker, 'Open', 'ReadWrite', 'None')).Dispose() } catch { return $true }
        }
    }
    return ($busy.Count -gt 0)
}

function Test-Preflight {
    # 新しい版でこのスクリプトとworkerが読み込めること。失敗したら元の版へ戻す。
    $errs = $null
    [void][Management.Automation.Language.Parser]::ParseFile($PSCommandPath, [ref]$null, [ref]$errs)
    if ($errs) { return "ps1 parse error: $($errs[0].Message)" }
    $ErrorActionPreference = 'Continue'
    $out = & $python -c "import apps.inventory.source_recovery, apps.common.utils, apps.publish.publish_ebay, apps.inventory.check_remaining_ebay" 2>&1 | ConvertTo-LogText
    if ($LASTEXITCODE -ne 0) { return "python import failed: $(($out.Trim() -split "`n" | Select-Object -Last 3) -join ' / ')" }
    return $null
}

function Invoke-AutoUpdate([bool]$Requested) {
    if ($AutoUpdatePcs -notcontains $env:COMPUTERNAME.ToLowerInvariant()) { return }
    $stamp = Join-Path $logDir 'windows_worker_update_last_check.txt'
    $minutes = if ($Requested) { 1 } else { $IdleCheckMinutes }
    if ((Test-Path -LiteralPath $stamp) -and ((Get-Date) - (Get-Item -LiteralPath $stamp).LastWriteTime).TotalMinutes -lt $minutes) { return }
    if (Test-RepoBusy) { return }
    Set-Content -LiteralPath $stamp -Value (Get-Date -Format o) -Encoding ASCII

    $origin = Invoke-Git remote get-url origin
    if ($origin.Out -notmatch $TrustedOrigin) { Write-UpdateLog "skip: untrusted origin"; Send-UpdateAlert 'origin がGitHubの正規リポジトリではないため更新しません'; return }
    $branch = (Invoke-Git rev-parse --abbrev-ref HEAD).Out
    if ($branch -ne 'main') { Write-UpdateLog "skip: branch=$branch"; Send-UpdateAlert "ブランチが main ではないため更新しません: $branch"; return }
    $dirty = Invoke-Git status --porcelain --untracked-files=no
    if ($dirty.Code -ne 0 -or $dirty.Out) { Write-UpdateLog "skip: local changes`n$($dirty.Out)"; Send-UpdateAlert "手元に未コミットの変更があるため更新しません: $(($dirty.Out -split "`n" | Select-Object -First 5) -join ', ')"; return }

    $fetch = Invoke-Git fetch --quiet origin main
    if ($fetch.Code -ne 0) { Write-UpdateLog "fetch failed: $($fetch.Out)"; Send-UpdateAlert "git fetch 失敗（疎通/認証）: $($fetch.Out)"; return }
    $old = (Invoke-Git rev-parse HEAD).Out
    $new = (Invoke-Git rev-parse origin/main).Out
    if ($old -eq $new) { return }
    $badFile = Join-Path $logDir 'windows_worker_update_bad.txt'
    if ((Test-Path -LiteralPath $badFile) -and (Get-Content -Raw -LiteralPath $badFile).Trim() -eq $new) { return }
    if ((Invoke-Git merge-base --is-ancestor HEAD origin/main).Code -ne 0) { Write-UpdateLog "skip: not fast-forward $old -> $new"; Send-UpdateAlert "origin/main へ fast-forward できないため更新しません（手元にだけあるコミット）"; return }

    $merge = Invoke-Git merge --ff-only --quiet origin/main
    if ($merge.Code -ne 0) { Write-UpdateLog "merge failed: $($merge.Out)"; Send-UpdateAlert "git merge --ff-only 失敗: $($merge.Out)"; return }
    $problem = Test-Preflight
    if ($problem) {
        # 追跡ファイルのみ戻す（--keep は手元の変更を消さない。事前に変更なしも確認済み）。
        $back = Invoke-Git reset --keep $old
        Set-Content -LiteralPath $badFile -Value $new -Encoding ASCII
        Write-UpdateLog "rollback $new -> $old (code=$($back.Code)): $problem"
        Send-UpdateAlert "新しい版 $($new.Substring(0,7)) の起動前チェックに失敗したため $($old.Substring(0,7)) に戻しました: $problem"
        return
    }
    Write-UpdateLog "updated $old -> $new"
}

function Enter-UpdateLock([int]$waitMs) {
    $mutex = New-Object Threading.Mutex($false, 'Global\NostockWindowsWorkerUpdate')
    try { if (!$mutex.WaitOne($waitMs)) { $mutex.Dispose(); return $null } }
    catch [Threading.AbandonedMutexException] { }
    return $mutex
}

if ($Install) {
    if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw "Missing venv: $python" }
    if (-not (Test-Path -LiteralPath (Join-Path $SharedRoot 'logs') -PathType Container)) { throw "Cannot read shared logs: $SharedRoot" }
    & $python -c "import socket; from apps.common.utils import active_execute_pcs; assert any(p.casefold()==socket.gethostname().casefold() and o=='windows' for p,o,h in active_execute_pcs()), 'PC is not enabled'; import apps.publish.publish_ebay, apps.inventory.check_remaining_ebay"
    if ($LASTEXITCODE -ne 0) { throw 'Worker preflight failed' }
    $who = [Security.Principal.WindowsIdentity]::GetCurrent().Name
    $principal = New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
    $trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 1)
    foreach ($mode in 'remaining','publish') {
        $name = "NostockWorker-$mode"
        $arguments = "-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy RemoteSigned -File `"$PSCommandPath`" -Kind $mode -SharedRoot `"$SharedRoot`""
        $action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $arguments -WorkingDirectory $root
        Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
        Write-Output "Registered $name as $who"
    }
    return
}

$pc = $env:COMPUTERNAME.ToLowerInvariant()
$request = Join-Path $SharedRoot "logs\worker_requests\$pc\$Kind.request"
$receipt = Join-Path $root "logs\worker_${Kind}_last_request.txt"
$pending = $false
if (!$UpdateOnly) {
    try {
        if (Test-Path -LiteralPath $request -PathType Leaf) {
            $entry = Get-Item -LiteralPath $request
            $pending = ([datetime]::UtcNow - $entry.LastWriteTimeUtc -le [timespan]::FromMinutes(10)) -and
                !((Test-Path -LiteralPath $receipt) -and ((Get-Content -Raw -LiteralPath $request) -eq (Get-Content -Raw -LiteralPath $receipt)))
        }
    } catch { Write-UpdateLog "request check failed: $($_.Exception.Message)" }
}

# 更新は1プロセスだけ・ジョブ非稼働時だけ。更新の失敗は依頼処理を止めない（現行版で実行）。
$lock = Enter-UpdateLock 0
if ($lock) {
    try { Invoke-AutoUpdate $pending } catch { Write-UpdateLog "update error: $($_.Exception.Message)"; Send-UpdateAlert "更新処理の例外: $($_.Exception.Message)" }
    finally { $lock.ReleaseMutex(); $lock.Dispose() }
}
# 検索ワーカーのないHP-PC。通常依頼を優先し、空きタスクで復旧依頼を確認する。
if (!$pending) {
    if ($UpdateOnly -or $pc -ne 'hp-pc') { return }
    $lock = Enter-UpdateLock 0
    if (!$lock) { return }
    try {
        $marker = Join-Path $logDir 'windows_worker_recovery.running'
        if ((Test-Path -LiteralPath $marker) -and ((Get-Date) - (Get-Item -LiteralPath $marker).LastWriteTime).TotalSeconds -lt 45) { return }
        $probe = [IO.File]::Open($marker, 'Create', 'ReadWrite', 'None')
        $probe.WriteByte(1)
    } catch { return } finally { $lock.ReleaseMutex(); $lock.Dispose() }
    try {
        $ErrorActionPreference = 'Continue'
        & $python -u -m apps.inventory.source_recovery *>> (Join-Path $logDir 'windows_recovery.log')
        if ($LASTEXITCODE -ne 0) { Write-UpdateLog "recovery exit: $LASTEXITCODE" }
    } finally { $probe.Dispose() }
    return
}

# 更新中でないことを確認してから稼働中の印を持つ（印は処理終了まで排他オープンのまま）。
$lock = Enter-UpdateLock 300000
if (!$lock) { Write-UpdateLog "skip run: update lock timeout ($Kind)"; return }
try {
    $running = [IO.File]::Open((Join-Path $logDir "windows_worker_$Kind.running"), 'OpenOrCreate', 'ReadWrite', 'None')
} catch { Write-UpdateLog "skip run: $Kind already running"; $lock.ReleaseMutex(); $lock.Dispose(); return }
$lock.ReleaseMutex(); $lock.Dispose()
try {
    $log = Join-Path $root ("logs\windows_worker_{0}_{1}.log" -f $Kind,(Get-Date -Format yyyyMMdd))
    $ErrorActionPreference = 'Continue'
    & $python -u -c "import sys; from apps.common.utils import run_requested_windows_worker; run_requested_windows_worker(*sys.argv[1:])" $Kind $SharedRoot *>> $log
    $code = $LASTEXITCODE
} finally { $running.Dispose() }
exit $code
