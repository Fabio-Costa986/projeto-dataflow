from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import time

from app.core.config import settings
from app.core.logging import configure_logging, get_logger
from app.core.database import engine, Base
from app.api.v1.router import api_router

configure_logging()
logger = get_logger("main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("startup", version=settings.APP_VERSION, env=settings.ENVIRONMENT)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Inicializa schema ClickHouse
    try:
        from app.services.observability.metrics import ObservabilityService
        ObservabilityService().initialize_schema()
    except Exception as e:
        logger.warning("clickhouse_init_failed", error=str(e))

    yield
    logger.info("shutdown")
    await engine.dispose()


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="""
## DataFlow Platform — Plataforma Inteligente de Integração de Dados

### Funcionalidades
- **Ingestão** de CSV, Excel, XML, JSON, PDF, Word, REST API, CRM (Salesforce/HubSpot), ERP, banco de dados
- **Tratamento** com detecção de outliers (IQR, Z-Score, Isolation Forest) + análise IA via Claude
- **Pipeline** visual com diff em cada estágio de transformação
- **Exportação** para PostgreSQL, ClickHouse, BigQuery, Snowflake, Redshift
- **Observabilidade** com tendências de qualidade e drift de dados
    """,
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_logging_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    logger.info(
        "http_request",
        method=request.method,
        path=request.url.path,
        status=response.status_code,
        duration_ms=round(duration_ms, 2),
    )
    return response


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error("unhandled_exception", path=request.url.path, error=str(exc), exc_info=True)
    return JSONResponse(status_code=500, content={"detail": "Erro interno do servidor", "error": str(exc)})


app.include_router(api_router, prefix=settings.API_V1_PREFIX)


@app.get("/", tags=["Root"])
async def root():
    return {"name": settings.APP_NAME, "version": settings.APP_VERSION, "docs": "/docs"}
