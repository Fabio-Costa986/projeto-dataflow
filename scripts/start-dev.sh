#!/bin/bash
set -e

echo "🚀 Iniciando DataFlow Platform (modo desenvolvimento)..."

# Sobe infraestrutura
cd infrastructure/docker
docker compose up -d postgres redis minio clickhouse
echo "⏳ Aguardando serviços..."
sleep 8

# Aplica migrations
cd ../../backend
cp .env.example .env 2>/dev/null || true
poetry run alembic upgrade head

# Inicia API
echo "✅ Serviços prontos. Iniciando API..."
poetry run uvicorn app.main:app --reload --port 8000 &

# Inicia workers Celery
echo "⚙️  Iniciando Celery workers..."
poetry run celery -A app.workers.celery_app worker -Q ingestion,treatment,pipeline,full -c 4 --loglevel=info &

echo ""
echo "📚 Documentação: http://localhost:8000/docs"
echo "🌸 Flower (Celery): http://localhost:5555"
echo "🗄️  MinIO Console: http://localhost:9001  (minioadmin/minioadmin)"
echo ""
wait
