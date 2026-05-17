"""
Endpoints de observabilidade: métricas de qualidade, tendências, drift de dados.
"""
from fastapi import APIRouter, Query, HTTPException
from app.services.observability.metrics import ObservabilityService

router = APIRouter(prefix="/observability", tags=["Observability"])
obs = ObservabilityService()


@router.get("/quality-trend/{data_source_id}", summary="Tendência de qualidade ao longo do tempo")
async def quality_trend(
    data_source_id: str,
    days: int = Query(default=30, ge=1, le=365),
):
    return obs.get_quality_trend(data_source_id, days)


@router.get("/column-drift/{column_name}", summary="Drift estatístico de uma coluna")
async def column_drift(
    column_name: str,
    days: int = Query(default=30, ge=1, le=365),
):
    return obs.get_column_drift(column_name, days)


@router.get("/pipeline-performance/{pipeline_id}", summary="Performance dos estágios da pipeline")
async def pipeline_performance(pipeline_id: str):
    return obs.get_pipeline_performance(pipeline_id)


@router.get("/health", summary="Health check de todos os serviços")
async def health_check():
    from app.core.database import check_db_connection
    import redis.asyncio as aioredis
    from app.core.config import settings

    pg_ok = await check_db_connection()
    try:
        r = aioredis.from_url(settings.REDIS_URL)
        await r.ping()
        redis_ok = True
        await r.aclose()
    except Exception:
        redis_ok = False

    try:
        obs.client.command("SELECT 1")
        ch_ok = True
    except Exception:
        ch_ok = False

    all_ok = pg_ok and redis_ok and ch_ok
    return {
        "status": "healthy" if all_ok else "degraded",
        "services": {
            "postgres": "up" if pg_ok else "down",
            "redis": "up" if redis_ok else "down",
            "clickhouse": "up" if ch_ok else "down",
        },
    }
