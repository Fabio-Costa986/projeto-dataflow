#!/bin/bash
# Aplica migrations Alembic e cria buckets MinIO

set -e
cd "$(dirname "$0")/../backend"

echo "=== Aplicando migrations PostgreSQL ==="
python -m alembic upgrade head
echo "✓ Migrations aplicadas"

echo ""
echo "=== Criando buckets MinIO ==="
python - <<'EOF'
from app.services.ingestion.storage import StorageService
s = StorageService()
print("✓ Buckets criados: dataflow-raw, dataflow-processed")
EOF

echo ""
echo "=== Inicializando schema ClickHouse ==="
python - <<'EOF'
from app.services.observability.metrics import ObservabilityService
ObservabilityService().initialize_schema()
print("✓ Tabelas ClickHouse criadas")
EOF

echo ""
echo "✅ Setup completo! Execute: uvicorn app.main:app --reload"
