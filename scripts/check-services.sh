#!/bin/bash
# Verifica se todos os serviços estão respondendo corretamente

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

ok() { echo -e "${GREEN}✓${NC} $1"; }
fail() { echo -e "${RED}✗${NC} $1"; }
warn() { echo -e "${YELLOW}⚠${NC} $1"; }

echo "=== DataFlow — Verificação de Serviços ==="
echo ""

# PostgreSQL
if pg_isready -h localhost -p 5432 -U dataflow -d dataflow 2>/dev/null; then
  ok "PostgreSQL :5432"
else
  fail "PostgreSQL :5432 — não responde"
fi

# Redis
if redis-cli -h localhost -p 6379 ping 2>/dev/null | grep -q PONG; then
  ok "Redis :6379"
else
  fail "Redis :6379 — não responde"
fi

# MinIO
if curl -fs http://localhost:9000/minio/health/live > /dev/null 2>&1; then
  ok "MinIO :9000 (API S3)"
else
  fail "MinIO :9000 — não responde"
fi

# ClickHouse
if curl -fs http://localhost:8123/ping > /dev/null 2>&1; then
  ok "ClickHouse :8123 (HTTP)"
else
  fail "ClickHouse :8123 — não responde"
fi

# API FastAPI
if curl -fs http://localhost:8000/ > /dev/null 2>&1; then
  ok "FastAPI API :8000"
else
  warn "FastAPI :8000 — não iniciada ainda (normal se ainda não rodou uvicorn)"
fi

echo ""
echo "=== Links ==="
echo "  API Docs:       http://localhost:8000/docs"
echo "  MinIO Console:  http://localhost:9001  (minioadmin / minioadmin)"
echo "  Flower:         http://localhost:5555"
echo ""
