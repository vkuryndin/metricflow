param([int]$Count = 5, [string]$BenchTime = '1s', [string]$Filter = '.')
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
if (-not (Test-Path -LiteralPath 'config.json' -PathType Leaf)) { throw 'Create config.json from config.example.json first.' }
New-Item -ItemType Directory -Force reports | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$path = "reports/bench-$stamp.txt"
go test -run '^$' -bench $Filter -benchmem -benchtime=$BenchTime -count=$Count ./... | Tee-Object -FilePath $path
if ($LASTEXITCODE -ne 0) { throw 'Benchmark failed' }
Write-Host "Benchmark report: $path"
