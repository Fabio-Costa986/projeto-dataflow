# DataFlow — Start Development Environment (Windows PowerShell)
# Uso: .\scripts\start-dev.ps1

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

Write-Host "=== DataFlow Platform — Ambiente de Desenvolvimento ===" -ForegroundColor Cyan
Write-Host ""

# 1. Sobe infraestrutura
Write-Host "Subindo infraestrutura (PostgreSQL, Redis, MinIO, ClickHouse)..." -ForegroundColor Yellow
Set-Location "$root\infrastructure\docker"
docker compose -f docker-compose.infra.yml up -d

Write-Host "Aguardando servicos ficarem healthy..." -ForegroundColor Yellow
Start-Sleep -Seconds 12

# 2. Verifica status
Write-Host ""
docker compose -f docker-compose.infra.yml ps

# 3. Setup do banco (primeira vez)
Set-Location "$root\backend"

if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Arquivo .env criado a partir de .env.example" -ForegroundColor Green
}

Write-Host ""
Write-Host "Aplicando migrations Alembic..." -ForegroundColor Yellow
python -m alembic upgrade head

# 4. Inicia API em background
Write-Host ""
Write-Host "Iniciando FastAPI (porta 8000)..." -ForegroundColor Yellow
$apiJob = Start-Job -ScriptBlock {
    Set-Location $using:root\backend
    python -m uvicorn app.main:app --reload --port 8000
}

# 5. Inicia Celery worker em background
Write-Host "Iniciando Celery worker..." -ForegroundColor Yellow
$celeryJob = Start-Job -ScriptBlock {
    Set-Location $using:root\backend
    python -m celery -A app.workers.celery_app worker -Q ingestion,treatment,pipeline,full -c 4 --loglevel=info
}

Start-Sleep -Seconds 5

Write-Host ""
Write-Host "=== Ambiente pronto! ===" -ForegroundColor Green
Write-Host ""
Write-Host "  API Docs:       http://localhost:8000/docs" -ForegroundColor Cyan
Write-Host "  MinIO Console:  http://localhost:9001  (minioadmin / minioadmin)" -ForegroundColor Cyan
Write-Host "  ClickHouse:     http://localhost:8123" -ForegroundColor Cyan
Write-Host ""
Write-Host "Pressione Ctrl+C para encerrar" -ForegroundColor DarkGray
Write-Host ""

# Mantém vivo e exibe logs
try {
    while ($true) {
        Receive-Job $apiJob -Keep | Write-Host
        Receive-Job $celeryJob -Keep | Write-Host
        Start-Sleep -Seconds 2
    }
} finally {
    Stop-Job $apiJob, $celeryJob -ErrorAction SilentlyContinue
    Remove-Job $apiJob, $celeryJob -ErrorAction SilentlyContinue
    Write-Host "Workers encerrados." -ForegroundColor DarkGray
}
