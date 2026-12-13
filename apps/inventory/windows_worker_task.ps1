[CmdletBinding(DefaultParameterSetName='Run')]
param(
    [Parameter(Mandatory, ParameterSetName='Install')][switch]$Install,
    [Parameter(Mandatory, ParameterSetName='Run')][ValidateSet('remaining','publish')][string]$Kind,
    [string]$SharedRoot = '\\sqlserver.tail35bb80.ts.net\apps_nostock'
)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$python = Join-Path $root '.venv\Scripts\python.exe'
Set-Location -LiteralPath $root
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
if (!(Test-Path -LiteralPath $request -PathType Leaf)) { return }
$entry = Get-Item -LiteralPath $request
if ([datetime]::UtcNow - $entry.LastWriteTimeUtc -gt [timespan]::FromMinutes(10)) { return }
$receipt = Join-Path $root "logs\worker_${Kind}_last_request.txt"
if ((Test-Path -LiteralPath $receipt) -and ((Get-Content -Raw -LiteralPath $request) -eq (Get-Content -Raw -LiteralPath $receipt))) { return }
$log = Join-Path $root ("logs\windows_worker_{0}_{1}.log" -f $Kind,(Get-Date -Format yyyyMMdd))
$ErrorActionPreference = 'Continue'
& $python -u -c "import sys; from apps.common.utils import run_requested_windows_worker; run_requested_windows_worker(*sys.argv[1:])" $Kind $SharedRoot *>> $log
exit $LASTEXITCODE
