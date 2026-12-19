param(
    [ValidateSet("ui", "pipeline", "simulate", "verify", "train", "windows", "raw", "status", "logs", "stop", "reset", "test", "demo")]
    [string]$Action = "status"
)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)

function Invoke-Compose {
    & docker compose @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose failed (exit $LASTEXITCODE)" }
}
function Wait-Api {
    $port = 8000
    if (Test-Path ".env") {
        $line = Get-Content ".env" | Where-Object { $_ -match '^API_PORT=\d+$' } | Select-Object -Last 1
        if ($line) { $port = [int]($line.Split('=')[1]) }
    }
    $url = "http://localhost:$port/ready"
    $deadline = (Get-Date).AddMinutes(3)
    do {
        try {
            $null = Invoke-RestMethod $url -TimeoutSec 8
            Write-Host "Storefront: http://localhost:$port"
            return
        } catch {
            Write-Host "Waiting for API and broker: $($_.Exception.Message)"
            Start-Sleep -Seconds 4
        }
    } while ((Get-Date) -lt $deadline)
    throw "API did not become ready. Run the logs action."
}
function Start-Ui {
    Invoke-Compose up -d --build api
    Wait-Api
}
function Start-Pipeline {
    Start-Ui
    Invoke-Compose --profile pipeline build streaming
    Invoke-Compose --profile pipeline up -d streaming
    Start-Sleep -Seconds 15
    $id = (& docker compose --profile pipeline ps -q streaming)
    if ($LASTEXITCODE -ne 0 -or -not $id) { throw "Streaming container is not running; inspect logs." }
    $running = (& docker inspect --format '{{.State.Running}}' $id)
    if ($LASTEXITCODE -ne 0 -or $running -ne "true") { throw "Spark exited; inspect logs." }
    Write-Host "Spark is running. The verify action checks end-to-end persistence."
}
function Run-Tool {
    Invoke-Compose run --rm --no-deps -v "${PWD}\data:/data" api python @args
}
function Test-Correctness {
    Start-Pipeline
    Run-Tool -m simulator.simulate_traffic --scenario correctness
    Invoke-Compose --profile pipeline kill -s SIGKILL streaming
    Invoke-Compose --profile pipeline up -d streaming
    Run-Tool -m reconciliation.reconcile --output /data/results-before-replay.json
    Run-Tool -m simulator.simulate_traffic --replay
    Run-Tool -m reconciliation.wait_for_drain
    Run-Tool -m reconciliation.reconcile --output /data/results-after-replay.json
}

if (-not (Test-Path ".env")) { Copy-Item ".env.example" ".env" }
New-Item -ItemType Directory -Force "data" | Out-Null
switch ($Action) {
    "ui" { Start-Ui }
    "pipeline" { Start-Pipeline }
    "simulate" { Run-Tool -m simulator.simulate_traffic }
    "verify" { Test-Correctness }
    "train" {
        Run-Tool -m reconciliation.wait_for_drain
        Invoke-Compose --profile pipeline stop streaming
        try {
            Invoke-Compose --profile batch build batch
            Invoke-Compose --profile batch run --rm batch
        } finally {
            Invoke-Compose --profile pipeline up -d streaming
        }
    }
    "windows" {
        Run-Tool -m reconciliation.wait_for_drain
        Invoke-Compose --profile pipeline stop streaming
        Invoke-Compose --profile pipeline run --rm streaming /app/streaming/jobs/aggregates_job.py
    }
    "raw" { Invoke-Compose --profile pipeline up -d streaming }
    "status" { Invoke-Compose --profile pipeline ps -a; & docker stats --no-stream }
    "logs" { Invoke-Compose --profile pipeline logs --tail 100 api streaming cassandra redpanda }
    "stop" { Invoke-Compose --profile pipeline --profile batch down }
    "reset" {
        $answer = Read-Host "Delete ALL ShopStream broker, database and checkpoint volumes? Type RESET"
        if ($answer -ne "RESET") { throw "Reset cancelled" }
        Invoke-Compose --profile pipeline --profile batch down --volumes
        Write-Host "Volumes removed. Host data reports/exports retained; old manifests no longer describe this database."
    }
    "test" {
        Invoke-Compose build api
        Invoke-Compose run --rm --no-deps api sh -c "pip install --no-cache-dir pytest==8.3.5 httpx==0.28.1 && python -m pytest -q"
    }
    "demo" {
        Test-Correctness
        Run-Tool -m simulator.simulate_traffic
        Run-Tool -m reconciliation.wait_for_drain
        & $PSCommandPath -Action train
        if (-not $?) { throw "Training stage failed" }
        Write-Host "Demo complete. Refresh recommendations in the storefront."
    }
}
