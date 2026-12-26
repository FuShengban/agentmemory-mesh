param([Parameter(Mandatory)][ValidateSet('install','remove')] [string]$Action)
$ErrorActionPreference = 'Stop'
$name = 'AgentMemoryMesh'
if ($Action -eq 'remove') {
    $task = Get-ScheduledTask -TaskName $name -TaskPath '\'
    if ($task.Actions.Count -ne 1 -or $task.Actions[0].Arguments -ne ('"' + $PSScriptRoot + '\mesh.py" run')) { throw 'Task belongs to another installation.' }
    if ($task.State -eq 'Running') { throw 'Stop Mesh first.' }
    Unregister-ScheduledTask -TaskName $name -TaskPath '\' -Confirm:$false
    return
}
$python = (Get-Command python.exe).Source
$pythonw = Join-Path (Split-Path $python) 'pythonw.exe'
if (!(Test-Path $pythonw)) { throw 'pythonw.exe missing' }
if (!(Test-Path "$HOME\.agentmemory-mesh\peers.json")) { throw 'Prepare peers first.' }
$user = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$job = New-ScheduledTaskAction -Execute $pythonw -Argument ('"' + $PSScriptRoot + '\mesh.py" run')
$login = New-ScheduledTaskTrigger -AtLogOn -User $user
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 2)
Register-ScheduledTask -TaskName $name -Action $job -Trigger $login -Settings $settings -User $user -RunLevel Limited
