param(
    [ValidateSet('taskmanager-stop', 'producer-stop', 'all-up')]
    [string]$Experiment = 'taskmanager-stop'
)

$compose = Join-Path $PSScriptRoot '..\infra\docker-compose.yml'

switch ($Experiment) {
    'taskmanager-stop' {
        docker compose -f $compose stop taskmanager
        Write-Host 'TaskManager stopped. Watch the Flink UI at http://localhost:8081, then restore it with:'
        Write-Host "docker compose -f $compose start taskmanager"
    }
    'producer-stop' {
        docker compose -f $compose stop producer
        Write-Host 'Producer stopped. Consumer lag should drain; restore it with:'
        Write-Host "docker compose -f $compose start producer"
    }
    'all-up' {
        docker compose -f $compose up -d
    }
}
