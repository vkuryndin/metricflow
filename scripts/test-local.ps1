# From project root, after creating config.json.
param([switch]$SkipRace)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
if (-not (Test-Path -LiteralPath 'config.json' -PathType Leaf)) { throw 'Create config.json from config.example.json first.' }
New-Item -ItemType Directory -Force reports | Out-Null
function Check([string]$Step) { if ($LASTEXITCODE -ne 0) { throw "$Step failed (exit code $LASTEXITCODE)" } }
go mod tidy; Check 'go mod tidy'
go mod verify; Check 'go mod verify'
$unformatted = @(gofmt -l cmd internal); Check 'gofmt'; if ($unformatted.Count -gt 0) { throw "Unformatted Go files: $unformatted" }
go vet ./...; Check 'go vet'
go test -buildvcs=false -count=1 -json '-coverprofile=reports/coverage.out' ./... | Tee-Object -Variable testOutput
$testExit = $LASTEXITCODE
$testOutput | Set-Content -LiteralPath reports/tests.jsonl -Encoding UTF8
if ($testExit -ne 0) { throw "go test failed (exit code $testExit)" }
go tool cover '-func=reports/coverage.out' | Tee-Object -FilePath reports/coverage.txt; Check 'coverage'
go tool cover '-html=reports/coverage.out' -o reports/coverage.html; Check 'coverage HTML'
go run -buildvcs=false ./cmd/verify-analytics | Tee-Object -Variable analyticsOutput
$analyticsExit = $LASTEXITCODE
$analyticsOutput | Set-Content -LiteralPath reports/analytics.json -Encoding UTF8
if ($analyticsExit -ne 0) { throw "analytics quality failed (exit code $analyticsExit)" }
go test -buildvcs=false ./internal/analytics -run '^$' -fuzz '^FuzzDecode$' -fuzztime 5s -parallel 2 | Tee-Object -FilePath reports/fuzz.txt; Check 'fuzzing'
# Python is optional for local runs; ignore Microsoft Store aliases.
$pythonCommand = $null
$pythonArgs = @()
foreach ($candidate in @('python', 'python3', 'py')) {
    $commands = @(Get-Command $candidate -CommandType Application -All -ErrorAction SilentlyContinue)
    foreach ($command in $commands) {
        if ($command.Source -match '[\\/]Microsoft[\\/]WindowsApps[\\/]') { continue }
        $candidateArgs = @()
        if ($candidate -eq 'py') { $candidateArgs = @('-3') }
        $oldPreference = $ErrorActionPreference
        try {
            $ErrorActionPreference = 'Continue'
            & $command.Source @candidateArgs -c 'import sys; sys.exit(0 if sys.version_info.major == 3 else 1)' *> $null
            $probeOK = ($LASTEXITCODE -eq 0)
        } catch {
            $probeOK = $false
        } finally {
            $ErrorActionPreference = $oldPreference
        }
        if ($probeOK) { $pythonCommand = $command.Source; $pythonArgs = $candidateArgs; break }
    }
    if ($pythonCommand) { break }
}
if ($pythonCommand) {
    & $pythonCommand @pythonArgs scripts/test-to-junit.py reports/tests.jsonl reports/junit.xml; Check 'JUnit report'
} else {
    Write-Warning 'Python 3 not available. JUnit XML skipped; JSONL and coverage reports are available. JUnit generation remains in CI.'
}
if (-not $SkipRace) {
    if (Get-Command gcc -ErrorAction SilentlyContinue) {
        $oldCGO = $env:CGO_ENABLED; $env:CGO_ENABLED = '1'
        try { go test -buildvcs=false -race -count=1 ./... | Tee-Object -FilePath reports/race.txt; Check 'race detector' } finally { $env:CGO_ENABLED = $oldCGO }
    } else { Write-Warning 'GCC not found. Race Detector not executed on Windows; mandatory in GitHub Actions.' }
}
New-Item -ItemType Directory -Force bin | Out-Null
$version = (Get-Content VERSION -Raw).Trim()
go build -buildvcs=false -trimpath -ldflags "-X main.version=$version" -o bin/metricflow.exe ./cmd/metricflow; Check 'build service'
go build -buildvcs=false -trimpath -o bin/loadtest.exe ./cmd/loadtest; Check 'build load generator'
Write-Host 'Local tests passed. Reports: reports/. Executables: bin/.'
