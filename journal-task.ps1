param(
    [Parameter(Mandatory)][ValidateSet('plan','install','remove')] [string]$Action,
    [string]$StartAfter,
    [string]$PythonPath,
    [switch]$LoginOnly,
    [switch]$Staged
)
$ErrorActionPreference = 'Stop'
$name = 'AgentMemoryMeshJournal'
$entry = Join-Path $PSScriptRoot 'journal_task.py'
if ($PythonPath) {
    $python = (Get-Item -LiteralPath $PythonPath).FullName
    if ((Split-Path $python -Leaf) -ine 'python.exe') { throw 'Expected python.exe.' }
} else {
    $python = (Get-Command python.exe -CommandType Application | Select-Object -First 1).Source
}
$pythonw = Join-Path (Split-Path $python) 'pythonw.exe'
$prefix = '-B -E -s "' + $entry + '" --start-after '
$format = 'yyyy-MM-ddTHH:mm:ss.fffZ'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
if ($Action -eq 'remove') {
    $task = Get-ScheduledTask -TaskPath '\' -TaskName $name
    if ($task.Actions.Count -ne 1 -or $task.Actions[0].Execute -ne $pythonw -or
        !$task.Actions[0].Arguments.StartsWith($prefix) -or $task.State -in 'Running','Queued') {
        throw 'Stop the matching installation gracefully before removal.'
    }
    Unregister-ScheduledTask -TaskName $name -TaskPath '\' -Confirm:$false
    return
}
if (!(Test-Path -LiteralPath $pythonw -PathType Leaf) -or !(Test-Path -LiteralPath $entry -PathType Leaf)) {
    throw 'Missing journal entry point or pythonw.exe'
}
if ($StartAfter -cnotmatch '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$') {
    throw 'Expected an explicit UTC handover time with milliseconds.'
}
$date = [datetime]::ParseExact($StartAfter,$format,[cultureinfo]::InvariantCulture)
if ($date.Year -lt 1970 -or $StartAfter -eq '1970-01-01T00:00:00.000Z') { throw 'Invalid handover' }
$argLine = $prefix + $StartAfter
if ($Staged) { $argLine += ' --staged' }
$job = New-ScheduledTaskAction -Execute $pythonw -Argument $argLine -WorkingDirectory $PSScriptRoot
$triggers = @(New-ScheduledTaskTrigger -AtLogOn -User $identity.Name)
$logon = 'Interactive'
if (!$LoginOnly) {
    $triggers += New-ScheduledTaskTrigger -AtStartup
    $logon = 'S4U'
}
$principal = New-ScheduledTaskPrincipal -UserId $identity.Name -LogonType $logon -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -Hidden -StartWhenAvailable -MultipleInstances IgnoreNew -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 2)
$definition = New-ScheduledTask -Action $job -Trigger $triggers -Principal $principal -Settings $settings
if ($Action -eq 'plan') { return $definition }
$extra = @()
if ($Staged) { $extra += '--staged' }
& $python -B -E -s $entry --start-after $StartAfter --check @extra
if ($LASTEXITCODE -ne 0) { throw 'Journal preflight failed.' }
Register-ScheduledTask -TaskName $name -TaskPath '\' -InputObject $definition
