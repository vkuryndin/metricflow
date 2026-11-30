param([string]$BaseUrl = 'http://localhost:8080', [string]$Device = 'iot-demo', [int]$Count = 50)
$ErrorActionPreference = 'Stop'
if ($Count -lt 1) { throw 'Count must be positive' }
for ($i = 0; $i -lt $Count; $i++) {
    $body = @{ device_id = $Device; timestamp = [DateTime]::UtcNow.ToString('o'); cpu = 44 + ($i % 3); rps = 990 + 10 * ($i % 3) } | ConvertTo-Json -Compress
    $result = Invoke-RestMethod -Method Post -Uri "$BaseUrl/analyze" -ContentType 'application/json' -Body $body
}
$result | ConvertTo-Json -Depth 6
