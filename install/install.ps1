# Installs (or updates) WinBag2Hiopos as a Windows service with NSSM.
# Started by install.bat in this folder - run that one instead.
# Must stay compatible with PowerShell 2.0 (Windows 7): no $PSScriptRoot,
# Get-CimInstance, Get-ChildItem -File, Unblock-File (without a check), etc.
#
# STANDARD LAYOUT (the same on every installation):
#   C:\ICG\WinBag2Hiopos\
#       App\        WinBag2HioposWatcher.exe, nssm.exe
#       Logs\       install.log, service_output.log
#   Windows service: ICG-WinBag2Hiopos  (shown as "ICG - WinBag2Hiopos")
#
# The program's own data folder (C:\winbag_export - Input_Files_Here,
# Imported_Files, Old Files, PCS_Archive, Logs) is separate and unaffected
# by this installer; it is where WinBag itself reads/writes files.

$Root        = "C:\ICG\WinBag2Hiopos"
$AppDir      = Join-Path $Root "App"
$LogDir      = Join-Path $Root "Logs"
$ServiceName = "ICG-WinBag2Hiopos"
$DisplayName = "ICG - WinBag2Hiopos"
$DataFolder  = "C:\winbag_export"

$ErrorActionPreference = "Stop"
# $PSScriptRoot does not exist in PowerShell 2.0 (Windows 7), so derive it.
$scriptDir  = Split-Path -Parent $MyInvocation.MyCommand.Definition
$projectDir = Split-Path $scriptDir -Parent

function Step($text) { Write-Host ""; Write-Host "==> $text" -ForegroundColor Cyan }
function Fail($text) {
    Write-Host ""
    Write-Host "ERROR: $text" -ForegroundColor Red
    try { Stop-Transcript | Out-Null } catch {}
    exit 1
}

function Nssm([string[]]$nssmArgs) {
    $out = & $script:nssm @nssmArgs 2>&1 | Out-String
    $out = ($out -replace "`0", "").Trim()
    if ($LASTEXITCODE -ne 0) { Fail "nssm $($nssmArgs -join ' ') failed: $out" }
}

function Stop-ServiceSafely($name) {
    # Stops the service; if it hangs, its NSSM process is killed instead.
    $svc = Get-WmiObject Win32_Service -Filter "Name='$name'"
    if (-not $svc -or $svc.State -eq "Stopped") { return }
    & sc.exe stop $name | Out-Null
    for ($i = 0; $i -lt 30; $i++) {
        if ((Get-Service -Name $name).Status -eq "Stopped") { return }
        Start-Sleep -Seconds 1
    }
    Write-Host "    Service did not stop within 30 seconds - forcing it."
    $svc = Get-WmiObject Win32_Service -Filter "Name='$name'"
    if ($svc.ProcessId) { Stop-Process -Id $svc.ProcessId -Force -ErrorAction SilentlyContinue }
    Start-Sleep -Seconds 2
}

function Remove-OurService {
    if (-not (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue)) { return }
    Stop-ServiceSafely $ServiceName
    & sc.exe delete $ServiceName | Out-Null
    for ($i = 0; $i -lt 20 -and (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue); $i++) {
        Start-Sleep -Milliseconds 500
    }
    if (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue) {
        Fail "The old service could not be removed. Close the 'Services' window (services.msc) if it is open, and run install.bat again."
    }
}

function Stop-OurProcesses {
    # A leftover program process would lock the .exe we are about to replace.
    # Only touch the copy in our own App folder.
    Get-Process -Name "WinBag2HioposWatcher" -ErrorAction SilentlyContinue |
        Where-Object { $_.Path -like "$AppDir\*" } | Stop-Process -Force
    Start-Sleep -Seconds 1
}

function Get-OurProcessIds {
    $ids = @(Get-Process -Name "WinBag2HioposWatcher" -ErrorAction SilentlyContinue |
        Where-Object { $_.Path -eq $exeTarget } | ForEach-Object { $_.Id } | Sort-Object)
    return ($ids -join ",")
}

function Test-ServiceStaysUp {
    # Starts the service and checks that the program really keeps running.
    # NSSM reports the service as "Running" even while it keeps restarting a
    # program that crashes on startup, so the program's process IDs are also
    # checked: they must exist and stay the same for 15 seconds.
    try {
        Start-Service -Name $ServiceName
        (Get-Service -Name $ServiceName).WaitForStatus("Running", [TimeSpan]::FromSeconds(30))
    } catch {
        Write-Host "    Service did not start: $($_.Exception.Message)" -ForegroundColor Yellow
        return $false
    }
    $firstIds = $null
    for ($i = 0; $i -lt 3; $i++) {
        Start-Sleep -Seconds 5
        if ((Get-Service -Name $ServiceName).Status -ne "Running") {
            Write-Host "    The service stopped by itself." -ForegroundColor Yellow
            return $false
        }
        $ids = Get-OurProcessIds
        if (-not $ids) {
            Write-Host "    The program is not running (it exits right after starting)." -ForegroundColor Yellow
            return $false
        }
        if ($firstIds -eq $null) { $firstIds = $ids }
        elseif ($ids -ne $firstIds) {
            Write-Host "    The program keeps crashing and being restarted." -ForegroundColor Yellow
            return $false
        }
    }
    return $true
}

# --- Checks ------------------------------------------------------------
$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Host "ERROR: Must be run as administrator. Double-click install.bat instead." -ForegroundColor Red
    exit 1
}

New-Item -ItemType Directory -Force -Path $AppDir, $LogDir | Out-Null
Start-Transcript -Path (Join-Path $LogDir "install.log") -Append | Out-Null
Write-Host "Installing from: $projectDir"

# --- Choose which build(s) to try ---------------------------------------
# dist\WinBag2HioposWatcher.exe       Python 3.13, 64-bit: Windows 8/10/11.
# dist\win7\WinBag2HioposWatcher.exe  Python 3.8, 32-bit: also runs on
#                                     Windows 7 and 32-bit Windows.
# The best build for this Windows is tried first; if it does not keep
# running, the next one is tried automatically.
$osVersion = [Environment]::OSVersion.Version
$osName    = (Get-WmiObject Win32_OperatingSystem).Caption
$is64BitOS = ($env:PROCESSOR_ARCHITECTURE -eq "AMD64" -or $env:PROCESSOR_ARCHITEW6432 -eq "AMD64")
if ($is64BitOS) { $bits = "64-bit" } else { $bits = "32-bit" }
Write-Host "Windows: $osName (version $osVersion, $bits)"

$standardBuild = @{ Name = "standard build";           Path = (Join-Path $projectDir "dist\WinBag2HioposWatcher.exe") }
$win7Build     = @{ Name = "Windows 7 / 32-bit build"; Path = (Join-Path $projectDir "dist\win7\WinBag2HioposWatcher.exe") }
if ($osVersion -lt (New-Object Version 6, 2) -or -not $is64BitOS) {
    # The standard build cannot run on Windows 7 or 32-bit Windows at all.
    $builds = @($win7Build)
} else {
    $builds = @($standardBuild, $win7Build)
}
foreach ($build in $builds) {
    if (-not (Test-Path $build.Path)) { Write-Host "    Not found, skipping: $($build.Path)" -ForegroundColor Yellow }
}
$builds = @($builds | Where-Object { Test-Path $_.Path })
if ($builds.Count -eq 0) { Fail "No program file that can run on this Windows was found in $projectDir\dist" }

$nssmSource = Join-Path $scriptDir "nssm.exe"
if (-not (Test-Path $nssmSource)) { Fail "Missing file: $nssmSource" }

$exeTarget     = Join-Path $AppDir "WinBag2HioposWatcher.exe"
$script:nssm   = Join-Path $AppDir "nssm.exe"
$serviceOutput = Join-Path $LogDir "service_output.log"

# --- Warn about any OTHER service that looks like it might also be
# watching $DataFolder (e.g. an old manual install from before this
# installer existed, under a different service name). Two copies both
# watching the same folder race each other for the same files, which looks
# like files vanishing/failing to process for no reason. This does not
# block the install - the user decides whether to remove the old one.
$otherWinbagServices = Get-WmiObject Win32_Service |
    Where-Object { $_.Name -ne $ServiceName -and ($_.Name -match "winbag" -or $_.PathName -match "winbag") }
if ($otherWinbagServices) {
    Write-Host ""
    Write-Host "WARNING: found other service(s) that look WinBag-related:" -ForegroundColor Yellow
    foreach ($svc in $otherWinbagServices) {
        Write-Host "    $($svc.Name)  ($($svc.State))  ->  $($svc.PathName)" -ForegroundColor Yellow
    }
    Write-Host "  If any of these also watch $DataFolder, it will race this new service" -ForegroundColor Yellow
    Write-Host "  for the same files. Stop/remove it (services.msc or 'sc delete <name>')" -ForegroundColor Yellow
    Write-Host "  if it's a leftover from an earlier install." -ForegroundColor Yellow
}

# --- Remove an existing service (update) --------------------------------
if (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue) {
    Step "Existing service '$ServiceName' found - replacing it"
    Remove-OurService
}
Stop-OurProcesses

# --- Try each build until one keeps running ---------------------------------
$installedBuild = $null
for ($n = 0; $n -lt $builds.Count; $n++) {
    $build = $builds[$n]
    if ($n -gt 0) {
        Step "Trying again with the $($build.Name)"
        Remove-OurService
        Stop-OurProcesses
    }

    Step "Copying program files ($($build.Name)) to $AppDir"
    Copy-Item $build.Path $exeTarget -Force
    Copy-Item $nssmSource $script:nssm -Force

    # Files from a downloaded ZIP are marked as 'from the internet'; clear that.
    # Unblock-File needs PowerShell 3.0+; on 2.0 (Windows 7) skip it - the
    # marker does not stop a service from starting.
    if (Get-Command Unblock-File -ErrorAction SilentlyContinue) {
        Get-ChildItem $AppDir | Where-Object { -not $_.PSIsContainer } | Unblock-File
    }

    Step "Installing service '$DisplayName'"
    Nssm @("install", $ServiceName, $exeTarget)
    Nssm @("set", $ServiceName, "AppDirectory", $AppDir)
    Nssm @("set", $ServiceName, "DisplayName", $DisplayName)
    Nssm @("set", $ServiceName, "Description", "Watches $DataFolder for WinBag export/import files and converts them for Hiopos. Logs: $DataFolder\Logs")
    Nssm @("set", $ServiceName, "Start", "SERVICE_AUTO_START")
    # Crashes / startup errors end up here. The program's own per-file activity
    # log is separate - see $DataFolder\Logs\winbag2hiopos.log.
    Nssm @("set", $ServiceName, "AppStdout", $serviceOutput)
    Nssm @("set", $ServiceName, "AppStderr", $serviceOutput)

    Step "Starting service and checking that it keeps running (about 20 seconds)"
    if (Test-ServiceStaysUp) {
        $installedBuild = $build
        break
    }
    Write-Host "    The $($build.Name) did not keep running on this computer." -ForegroundColor Yellow
}

if (-not $installedBuild) {
    Remove-OurService
    Stop-OurProcesses
    if (Test-Path $serviceOutput) {
        Write-Host ""
        Write-Host "Last lines of ${serviceOutput}:"
        Get-Content $serviceOutput | Select-Object -Last 15 | ForEach-Object { Write-Host "    $_" }
    }
    Fail "No build of the program kept running on this computer. Look in $serviceOutput and $DataFolder\Logs\winbag2hiopos.log"
}

# --- Done ------------------------------------------------------------------
Write-Host ""
Write-Host "=====================================================" -ForegroundColor Green
Write-Host " $DisplayName is installed and running." -ForegroundColor Green
Write-Host " Using the $($installedBuild.Name)." -ForegroundColor Green
Write-Host "=====================================================" -ForegroundColor Green
Write-Host " Export files land in: $DataFolder\Input_Files_Here"
Write-Host " Drop pcs.adm into:    $DataFolder"
Write-Host " Activity log:         $DataFolder\Logs\winbag2hiopos.log"
Write-Host " Service crash log:    $serviceOutput"
Stop-Transcript | Out-Null
exit 0
