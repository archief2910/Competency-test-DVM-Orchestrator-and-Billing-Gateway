<#
.SYNOPSIS
    Run every --role scenario in sequence and capture each run into
    results/<role>-run.txt so reviewers have reproducible evidence files.

.DESCRIPTION
    This is the Windows-native capture for the Summer of Bitcoin 2026 ·
    Nostream · Project 4 competency test (Autonomous DVM Orchestrator &
    Billing Gateway). Runs on Windows PowerShell 5+ or PowerShell 7+.

    Unix / macOS / WSL equivalent: scripts/capture-all.sh.

.EXAMPLE
    ./scripts/capture-all.ps1
#>

[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$here = Split-Path -Parent $PSScriptRoot
Set-Location $here

# Force UTF-8 throughout so captured output is byte-identical to what Node.js
# printed, irrespective of the host's OEM/ANSI codepage.
[System.Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[System.Console]::InputEncoding  = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding                  = [System.Text.UTF8Encoding]::new($false)
$PSDefaultParameterValues['Out-File:Encoding']    = 'utf8'
$PSDefaultParameterValues['Set-Content:Encoding'] = 'utf8'
$PSDefaultParameterValues['Add-Content:Encoding'] = 'utf8'

$resultsDir = Join-Path $here 'results'
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

$roles = @('selftest','normal','crash','timeout','oversize','concurrent','invalid-reply')

function Invoke-Scenario {
    param([string]$Role)

    $out = Join-Path $resultsDir "$Role-run.txt"
    Write-Host "[capture] role=$Role  ->  results/$Role-run.txt"

    $header = @"
================================================================================
 SoB 2026 - Nostream - Project 4 competency test - role=$Role
================================================================================
 host      : $(hostname)
 os        : $([System.Environment]::OSVersion.VersionString)
 node      : $(node --version)
 python    : $(python --version 2>&1)
 captured  : $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss zzz')
 cmd       : npx tsx poc-dvm-ipc.ts --role=$Role
--------------------------------------------------------------------------------

"@
    Set-Content -Path $out -Value $header -Encoding utf8

    # Temporarily relax error handling so native stderr is captured, not
    # treated as a PowerShell error. Scenarios intentionally write to
    # stderr (timeout warnings etc.) and those bytes are part of the
    # evidence we're preserving.
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lines = & npx.cmd tsx poc-dvm-ipc.ts "--role=$Role" 2>&1
        $exit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prev
    }

    # Stringify line-by-line so multi-line native output keeps its layout.
    $text = ($lines | ForEach-Object { "$_" }) -join [Environment]::NewLine
    Write-Host $text
    Add-Content -Path $out -Value $text -Encoding utf8
    Add-Content -Path $out -Value "" -Encoding utf8
    Write-Host "[capture] exit code: $exit"
    Write-Host ""
}

foreach ($role in $roles) {
    Invoke-Scenario -Role $role
}

Write-Host "================================================================================"
Write-Host " All scenarios captured under results/:"
Get-ChildItem $resultsDir -Filter '*-run.txt' | ForEach-Object {
    "{0,-30}  {1,8} B" -f $_.Name, $_.Length | Write-Host
}
Write-Host "================================================================================"
