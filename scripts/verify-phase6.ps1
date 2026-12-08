<#
.SYNOPSIS
  Phase 6 end-to-end & chaos verification script.
.DESCRIPTION
  Starts Redis + Postgres via Docker Compose, launches Producer (:8080) and two Workers (:8081, :8082),
  and verifies:
    1. Happy path delivery + Postgres audit row + empty queue
    2. Permanent 404 -> immediate DLQ (NON_RETRIABLE_RESPONSE)
    3. Retriable 503 -> exponential backoff retries -> DLQ (RETRIES_EXHAUSTED)
    4. Poison pill -> immediate DLQ (UNPARSEABLE) with 0 Postgres rows
    5. Mid-flight worker kill (chaos drill) -> RecoverySweep reclaims & delivers with 0 lost events
#>
param(
    [string]$TargetBaseUrl = "https://httpbingo.org"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

# Ensure Java 21 is first on PATH
if ($env:JAVA_HOME) {
    $env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
}

# Load .env into current process environment
Get-Content "$Root\.env" | Where-Object { $_ -match '^[^#].*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), 'Process')
}

function Invoke-Redis {
    param([string[]]$CmdArgs)
    & docker exec webhook-redis redis-cli -a $env:REDIS_PASSWORD --no-auth-warning @CmdArgs
}

function Invoke-Psql {
    param([string]$Sql)
    & docker exec -e "PGPASSWORD=$env:POSTGRES_PASSWORD" webhook-postgres `
        psql -U $env:POSTGRES_USER -d $env:POSTGRES_DB -t -A -c $Sql
}

Write-Host "=== 1. Starting Docker Compose (Redis 7 + Postgres 16) ===" -ForegroundColor Cyan
docker compose up -d | Out-Null
for ($i = 0; $i -lt 30; $i++) {
    $r = (Invoke-Redis @("PING") 2>$null)
    $p = (& docker exec webhook-postgres pg_isready -U $env:POSTGRES_USER -d $env:POSTGRES_DB 2>$null)
    if ($r -eq "PONG" -and $LASTEXITCODE -eq 0) { break }
    Start-Sleep -Seconds 1
}
Write-Host "Redis & Postgres are healthy."

# Clean Redis & Postgres state for a deterministic Phase 6 run
Invoke-Redis @("DEL", "webhooks:queue", "webhooks:processing", "webhooks:inflight", "webhooks:retry", "webhooks:dlq") | Out-Null

$logsDir = "$Root\logs"
New-Item -ItemType Directory -Force -Path $logsDir | Out-Null

$producerJar = "$Root\producer\target\producer-0.0.1-SNAPSHOT.jar"
$workerJar   = "$Root\worker\target\worker-0.0.1-SNAPSHOT.jar"
if (-not (Test-Path $producerJar) -or -not (Test-Path $workerJar)) {
    throw "JARs missing — run 'mvn clean verify' first."
}

$procs = @()
try {
    Write-Host "`n=== 2. Launching Producer (:8080) and 2 Workers (:8081, :8082) ===" -ForegroundColor Cyan
    $pProd = Start-Process java -ArgumentList "-jar", $producerJar -PassThru -NoNewWindow `
        -RedirectStandardOutput "$logsDir\producer.log" -RedirectStandardError "$logsDir\producer.err.log"
    $pW1 = Start-Process java -ArgumentList "-jar", $workerJar -PassThru -NoNewWindow `
        -RedirectStandardOutput "$logsDir\worker1.log" -RedirectStandardError "$logsDir\worker1.err.log"
    $pW2 = Start-Process java -ArgumentList "-jar", $workerJar, "--server.port=8082" -PassThru -NoNewWindow `
        -RedirectStandardOutput "$logsDir\worker2.log" -RedirectStandardError "$logsDir\worker2.err.log"
    $procs = @($pProd, $pW1, $pW2)

    foreach ($url in @("http://localhost:8080/actuator/health/readiness", "http://localhost:8081/actuator/health/readiness", "http://localhost:8082/actuator/health/readiness")) {
        $ready = $false
        for ($i = 0; $i -lt 45; $i++) {
            try {
                $resp = Invoke-RestMethod -Uri $url -TimeoutSec 2 -NoProxy
                if ($resp.status -eq "UP") { $ready = $true; break }
            } catch {}
            Start-Sleep -Seconds 1
        }
        if (-not $ready) { throw "Service did not become ready: $url" }
    }
    Write-Host "Producer & both Workers are UP and READY."

    # Clear previous test rows if table exists
    Invoke-Psql "TRUNCATE TABLE delivery_attempts;" | Out-Null

    function Send-Event {
        param([string]$Url, [string]$Payload = '{"phase":6}')
        $id = [guid]::NewGuid().ToString()
        $body = @{ event_id = $id; subscriber_url = $Url; payload = $Payload } | ConvertTo-Json -Compress
        $resp = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/events" -ContentType "application/json" -Body $body -NoProxy
        Write-Host "  POST /events -> $($resp.status) (event_id=$id, url=$Url)"
        return $id
    }

    Write-Host "`n=== 3. Check 1: Happy Path (200) ===" -ForegroundColor Cyan
    $okUrl = if ($TargetBaseUrl -match "httpbingo|httpbin") { "$TargetBaseUrl/status/200" } else { "$TargetBaseUrl/ok" }
    $okId = Send-Event -Url $okUrl
    Start-Sleep -Seconds 4
    $okRows = Invoke-Psql "SELECT attempt_number, status_code, success, duration_ms FROM delivery_attempts WHERE event_id = '$okId';"
    Write-Host "  Postgres row: $okRows"

    Write-Host "`n=== 4. Check 2a: Permanent Failure (404 -> immediate DLQ) ===" -ForegroundColor Cyan
    $url404 = if ($TargetBaseUrl -match "httpbingo|httpbin") { "$TargetBaseUrl/status/404" } else { "$TargetBaseUrl/fail-404" }
    $id404 = Send-Event -Url $url404
    Start-Sleep -Seconds 3
    $rows404 = Invoke-Psql "SELECT count(*), max(status_code), bool_or(success) FROM delivery_attempts WHERE event_id = '$id404';"
    Write-Host "  Postgres summary (expect 1|404|f): $rows404"

    Write-Host "`n=== 5. Check 2b: Retriable Failure (503 -> 6 attempts over ~31s -> DLQ) ===" -ForegroundColor Cyan
    $url503 = if ($TargetBaseUrl -match "httpbingo|httpbin") { "$TargetBaseUrl/status/503" } else { "$TargetBaseUrl/fail-503" }
    $id503 = Send-Event -Url $url503
    Write-Host "  Waiting 40s for exponential backoff retries (1s+2s+4s+8s+16s)..."
    Start-Sleep -Seconds 40
    $rows503 = Invoke-Psql "SELECT count(*), min(attempt_number), max(attempt_number) FROM delivery_attempts WHERE event_id = '$id503';"
    Write-Host "  Postgres summary (expect 6|1|6): $rows503"

    Write-Host "`n=== 6. Check 3: Poison Pill (UNPARSEABLE) ===" -ForegroundColor Cyan
    Invoke-Redis @("LPUSH", "webhooks:queue", "not-json-poison-pill") | Out-Null
    Start-Sleep -Seconds 2
    $dlqLen = Invoke-Redis @("LLEN", "webhooks:dlq")
    $dlqEntries = Invoke-Redis @("LRANGE", "webhooks:dlq", "0", "5")
    Write-Host "  DLQ length (expect 3): $dlqLen"
    $dlqEntries | ForEach-Object { Write-Host "  DLQ entry: $_" }

    Write-Host "`n=== 7. Check 4: Chaos Drill (Kill Worker 1 mid-flight during 3s deliveries) ===" -ForegroundColor Cyan
    $slowUrl = if ($TargetBaseUrl -match "httpbingo|httpbin") { "$TargetBaseUrl/delay/3" } else { "$TargetBaseUrl/slow" }
    $chaosIds = @()
    1..4 | ForEach-Object { $chaosIds += (Send-Event -Url $slowUrl) }
    Start-Sleep -Milliseconds 1200
    $procDepth = Invoke-Redis @("LLEN", "webhooks:processing")
    Write-Host "  webhooks:processing depth before kill: $procDepth"
    Write-Host "  Force-killing Worker 1 (PID $($pW1.Id))..." -ForegroundColor Yellow
    Stop-Process -Id $pW1.Id -Force

    Write-Host "  Waiting up to 75s for Worker 2 RecoverySweep (stale-after=60s + poll=10s) to reclaim & deliver..."
    $deadline = (Get-Date).AddSeconds(75)
    while ((Get-Date) -lt $deadline) {
        $q = [int](Invoke-Redis @("LLEN", "webhooks:queue"))
        $p = [int](Invoke-Redis @("LLEN", "webhooks:processing"))
        $done = [int](Invoke-Psql "SELECT count(DISTINCT event_id) FROM delivery_attempts WHERE event_id IN ('$(($chaosIds -join "','"))') AND success = true;")
        if ($done -eq 4 -and $q -eq 0 -and $p -eq 0) { break }
        Start-Sleep -Seconds 3
    }
    $finalDone = Invoke-Psql "SELECT event_id, attempt_number, status_code, success, duration_ms FROM delivery_attempts WHERE event_id IN ('$(($chaosIds -join "','"))') ORDER BY id;"
    Write-Host "  Chaos events in Postgres:"
    $finalDone | ForEach-Object { Write-Host "    $_" }

    Write-Host "`n=== 8. Worker 2 Reclaim Logs & Metrics Check ===" -ForegroundColor Cyan
    Select-String -Path "$logsDir\worker2.log" -Pattern "RECLAIMED|Recovery sweep" | ForEach-Object { Write-Host "  $($_.Line)" }
    $prom = Invoke-RestMethod -Uri "http://localhost:8082/actuator/prometheus" -NoProxy
    ($prom -split "`n") | Where-Object { $_ -match '^webhook_' -and $_ -notmatch '^#' } | ForEach-Object { Write-Host "  $_" }
}
finally {
    Write-Host "`n=== Cleaning up Java processes ===" -ForegroundColor Cyan
    foreach ($p in $procs) {
        if ($p -and -not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
}
