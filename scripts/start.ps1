# One-command startup script for the Real-Time Fraud Detection System (Windows PowerShell)
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

Write-Host "=== Real-Time Fraud Detection System ==="
Write-Host "Working directory: $root"
Write-Host ""

Write-Host "[1/4] Building Docker images..."
docker compose build

if (-not (Test-Path "ml_model/model.pkl")) {
    Write-Host "[2/4] Training XGBoost model..."
    docker run --rm `
        -v "${root}/ml_model:/app/ml_model" `
        -v "${root}/docs:/app/docs" `
        fraud-spark:latest `
        python3 /app/ml_model/train_model.py
} else {
    Write-Host "[2/4] ML model already exists, skipping training."
}

Write-Host "[3/4] Starting all services..."
docker compose up -d

Write-Host "[4/4] Waiting for the dashboard to respond..."
for ($i = 0; $i -lt 30; $i++) {
    try {
        Invoke-WebRequest -Uri "http://localhost:8501" -UseBasicParsing -TimeoutSec 2 | Out-Null
        break
    } catch {
        Write-Host -NoNewline "."
        Start-Sleep -Seconds 2
    }
}
Write-Host ""

Write-Host ""
Write-Host "=== System Ready ==="
Write-Host "  Spark UI:  http://localhost:8080"
Write-Host "  Dashboard: http://localhost:8501"
Write-Host "  Kafka:     localhost:9092"
Write-Host ""
Write-Host "View logs:    docker compose logs -f"
Write-Host "Stop system:  docker compose down"
