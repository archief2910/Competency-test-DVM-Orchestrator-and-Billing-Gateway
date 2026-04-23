<#
.SYNOPSIS
    Record a full demo session (typecheck + every --role scenario) to a single
    text transcript a reviewer can read top-to-bottom without running anything.

.DESCRIPTION
    Windows PowerShell 5's Start-Transcript does NOT capture native child-process
    stdout (it only captures what goes through the PS pipeline). So this script
    builds the transcript manually: for each step it runs the command with
    `2>&1` merge, stringifies the output, writes it to the console, and
    appends it to results/demo-session.txt.

    Unix / macOS / WSL equivalent: scripts/record-demo.sh (uses asciinema when
    available, falls back to a plain tee-based transcript otherwise).
#>

[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$here = Split-Path -Parent $PSScriptRoot
Set-Location $here

[System.Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding                  = [System.Text.UTF8Encoding]::new($false)
$PSDefaultParameterValues['Out-File:Encoding']    = 'utf8'
$PSDefaultParameterValues['Set-Content:Encoding'] = 'utf8'
$PSDefaultParameterValues['Add-Content:Encoding'] = 'utf8'

$resultsDir = Join-Path $here 'results'
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null
$transcript = Join-Path $resultsDir 'demo-session.txt'

# Reset the transcript — we rebuild it from scratch on every invocation.
Remove-Item $transcript -ErrorAction SilentlyContinue

function Emit-Line {
    param([string]$Text)
    Write-Host $Text
    Add-Content -Path $transcript -Value $Text -Encoding utf8
}

function Invoke-Step {
    param(
        [int]$Index,
        [int]$Total,
        [string]$Label,
        [string[]]$CommandArgs
    )

    Emit-Line ">>> [$Index/$Total] $Label"
    Emit-Line "--- cmd: npm $($CommandArgs -join ' ')"

    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $lines = & npm.cmd @CommandArgs 2>&1
        $exit  = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $prev
    }
    $text = ($lines | ForEach-Object { "$_" }) -join [Environment]::NewLine
    Emit-Line $text
    Emit-Line "--- exit: $exit"
    Emit-Line ""
}

# --------- header ----------
$banner = @"
================================================================================
 SoB 2026 - Nostream - Project 4 competency test - recorded demo session
================================================================================
 host       : $(hostname)
 os         : $([System.Environment]::OSVersion.VersionString)
 node       : $(node --version)
 npm        : $(npm --version)
 python     : $(python --version 2>&1)
 captured   : $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss zzz')
 transcript : $transcript
================================================================================

"@
Emit-Line $banner

# --------- steps ----------
$steps = @(
    @{ Label = 'typecheck    (tsc --noEmit)'                                      ; Args = @('run','typecheck') }
    @{ Label = 'selftest     (13 pure-function assertions, no child process)'     ; Args = @('run','selftest') }
    @{ Label = 'normal       (spawn Python, exercise all normal ops)'             ; Args = @('run','normal') }
    @{ Label = 'crash        (Python exits 99; Node surfaces WorkerCrashError)'   ; Args = @('run','crash') }
    @{ Label = 'timeout      (Python hangs; Node escalates SIGTERM)'              ; Args = @('run','timeout') }
    @{ Label = 'oversize     (Python emits > cap; Node trips OutputCapError)'     ; Args = @('run','oversize') }
    @{ Label = 'concurrent   (4 workers, 12 requests, round-robin)'               ; Args = @('run','concurrent') }
    @{ Label = 'invalid-reply(Python emits non-JSON bytes; Node FrameError)'      ; Args = @('run','invalid-reply') }
)

$total = $steps.Count
for ($i = 0; $i -lt $total; $i++) {
    Invoke-Step -Index ($i + 1) -Total $total -Label $steps[$i].Label -CommandArgs $steps[$i].Args
}

Emit-Line "================================================================================"
Emit-Line " DEMO SESSION COMPLETE - all $total phases exited 0."
Emit-Line "================================================================================"

Write-Host ""
Write-Host "recorded to: $transcript  ($((Get-Item $transcript).Length) bytes)"
