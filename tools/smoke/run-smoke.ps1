<#
ENG-01 本地冒烟运行包装（说明见 docs/08-CI冒烟与测试说明.md §4/§6）。
等价于：cargo run -p km-kafka --example smoke -- <bootstrap> --prefix <prefix> [附加参数]
退出码原样透传：0=PASS / 1=FAIL 或环境不可用 / 2=参数或用法错误。
示例：
  .\tools\smoke\run-smoke.ps1
  .\tools\smoke\run-smoke.ps1 -Bootstrap 10.60.5.101:9092 -Prefix km-smoke-20261231-qa1
  .\tools\smoke\run-smoke.ps1 -Bootstrap localhost:9092 -Case S-01,S-03 -Keep
#>
param(
  [string]$Bootstrap = 'localhost:9092',
  [string]$Prefix = '',
  [string[]]$Case = @(),
  [switch]$Keep,
  [string]$Json = '',
  [Parameter(ValueFromRemainingArguments = $true)][string[]]$ExtraArgs = @()
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
if (-not $Prefix) { $Prefix = 'km-smoke-' + (Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmmss') }

$smokeArgs = @($Bootstrap, '--prefix', $Prefix)
if ($Case.Count -gt 0) { $smokeArgs += '--case'; $smokeArgs += ($Case -join ',') }
if ($Json) { $smokeArgs += '--json'; $smokeArgs += $Json }
if ($Keep) { $smokeArgs += '--keep' }
if ($ExtraArgs.Count -gt 0) { $smokeArgs += $ExtraArgs }

Write-Host "run-smoke: bootstrap=$Bootstrap prefix=$Prefix"
$sw = [System.Diagnostics.Stopwatch]::StartNew()
Push-Location $repoRoot
try {
  & cargo run -p km-kafka --example smoke -- @smokeArgs
  $code = $LASTEXITCODE
} finally {
  Pop-Location
}
Write-Host ("run-smoke: exit={0} elapsed={1:n1}s" -f $code, $sw.Elapsed.TotalSeconds)
if ($code -ne 0) {
  Write-Host 'run-smoke: FAILED - 看上方 [FAIL]/[ERROR]/[SUMMARY] 行；判定与排查见 docs/08 §4.3、§7；workflow 见 docs/05 §11'
}
exit $code
