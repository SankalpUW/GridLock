# Launches the full gridlock federation locally: gateway + three peered
# region servers (each in its own window so the logs are visible), plus a
# few bots for liveliness.
#
#   powershell scripts/demo.ps1            # start everything
#   powershell scripts/demo.ps1 -NoBots    # start without bots
#
# Then join from any terminal:
#   bin\client -gateway http://127.0.0.1:8000 -name you
#   bin\client -gateway http://127.0.0.1:8000 -name laggy -lag 250 -jitter 40 -loss 5
#
# Break things from another terminal:
#   bin\netctl -admin 127.0.0.1:8101 lag you -delay 300
#   bin\netctl -admin 127.0.0.1:8101 partition eu-west
#   bin\netctl -admin 127.0.0.1:8101 heal eu-west

param([switch]$NoBots)

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

Write-Host "building..." -ForegroundColor Cyan
go build -o bin/ ./cmd/...
if ($LASTEXITCODE -ne 0) { exit 1 }

$gatewayURL = "http://127.0.0.1:8000"

Start-Process -FilePath "$root\bin\gateway.exe" -ArgumentList '-listen', '127.0.0.1:8000'

$regions = @(
    @{ name = 'us-east';  id = 0; port = 7101; admin = 8101 },
    @{ name = 'eu-west';  id = 1; port = 7102; admin = 8102 },
    @{ name = 'ap-south'; id = 2; port = 7103; admin = 8103 }
)
foreach ($r in $regions) {
    $peers = ($regions | Where-Object { $_.name -ne $r.name } |
        ForEach-Object { "$($_.name)@127.0.0.1:$($_.port)" }) -join ','
    Start-Process -FilePath "$root\bin\server.exe" -ArgumentList `
        '-region', $r.name, '-region-id', $r.id, `
        '-listen', "127.0.0.1:$($r.port)", '-admin', "127.0.0.1:$($r.admin)", `
        '-gateway', $gatewayURL, '-peers', $peers
}

if (-not $NoBots) {
    Start-Sleep -Seconds 2   # let regions heartbeat in before bots ask for placement
    Start-Process -FilePath "$root\bin\bot.exe" -ArgumentList '-gateway', $gatewayURL, '-count', '6'
}

Write-Host ""
Write-Host "federation up:" -ForegroundColor Green
Write-Host "  gateway   $gatewayURL"
foreach ($r in $regions) {
    Write-Host ("  {0,-9} udp 127.0.0.1:{1}   admin 127.0.0.1:{2}" -f $r.name, $r.port, $r.admin)
}
Write-Host ""
Write-Host "join:   bin\client -gateway $gatewayURL -name you"
Write-Host "laggy:  bin\client -gateway $gatewayURL -name laggy -lag 250 -jitter 40 -loss 5"
Write-Host "break:  bin\netctl -admin 127.0.0.1:8101 partition eu-west"
