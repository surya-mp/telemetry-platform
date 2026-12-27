param([int]$EventsPerSecond = 500)

$compose = Join-Path $PSScriptRoot '..\infra\docker-compose.yml'
$env:EVENTS_PER_SECOND = $EventsPerSecond
docker compose -f $compose up -d --build producer
Write-Host "Producer redeployed at approximately $EventsPerSecond events/sec. Observe: http://localhost:9090 and http://localhost:8081"
