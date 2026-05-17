"""
Endpoints de ingestão: upload de arquivos, APIs externas, CRM/ERP, banco de dados.
"""
import uuid
from fastapi import APIRouter, UploadFile, File, Depends, HTTPException, BackgroundTasks, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.database import get_db
from app.core.config import settings
from app.core.logging import get_logger
from app.models.job import Job, JobType, JobStatus
from app.models.datasource import DataSource, DataSourceType, ConnectionStatus
from app.models.contracts import DataContract, ContractStatus, SchemaSnapshot, ContractValidation
from app.schemas.ingestion import (
    FileIngestionRequest, APIIngestionRequest, DatabaseIngestionRequest,
    CRMIngestionRequest, DataSourceCreate, DataSourceResponse, IngestionPreviewResponse,
)
from app.schemas.job import JobResponse
from app.services.ingestion.storage import StorageService
from app.services.ingestion.reader import DataReader
from app.services.contracts.loader import ContractLoader
from app.services.contracts.validator import ContractValidator
from app.services.contracts.evolution import SchemaEvolutionDetector
from app.workers.tasks import run_ingestion, run_full_job

_contract_loader = ContractLoader()
_contract_validator = ContractValidator()
_schema_detector = SchemaEvolutionDetector()

router = APIRouter(prefix="/ingestion", tags=["Ingestion"])
logger = get_logger("api.ingestion")
storage = StorageService()
reader = DataReader()


@router.post("/upload", response_model=IngestionPreviewResponse, summary="Upload de arquivo (CSV, Excel, XML, PDF, Word, JSON)")
async def upload_file(
    file: UploadFile = File(...),
    dataset: str | None = Query(default=None, description="Nome do dataset para auto-validação de contrato"),
    db: AsyncSession = Depends(get_db),
):
    if not file.filename:
        raise HTTPException(400, "Nome do arquivo é obrigatório")

    ext = "." + file.filename.rsplit(".", 1)[-1].lower()
    if ext not in DataReader.SUPPORTED_EXTENSIONS:
        raise HTTPException(400, f"Formato não suportado: {ext}. Suportados: {DataReader.SUPPORTED_EXTENSIONS}")

    content = await file.read()
    if len(content) > settings.MAX_FILE_SIZE_MB * 1024 * 1024:
        raise HTTPException(413, f"Arquivo excede {settings.MAX_FILE_SIZE_MB}MB")

    job = Job(name=f"upload_{file.filename}", job_type=JobType.INGESTION, status=JobStatus.RUNNING)
    db.add(job)
    await db.flush()

    file_path = storage.upload_raw(content, file.filename, job.id)
    job.raw_file_path = file_path

    try:
        df, schema = reader.read(content, file.filename)
    except Exception as e:
        job.status = JobStatus.FAILED
        job.error_message = str(e)
        await db.commit()
        raise HTTPException(422, f"Erro ao processar arquivo: {e}")

    parquet_path = storage.upload_parquet(df, job.id, stage="ingestion")
    job.total_rows = len(df)
    job.processed_file_path = parquet_path
    job.result_summary = {"schema": schema, "parquet_path": parquet_path}

    contract_validation_result = None
    if dataset:
        contract_validation_result = await _auto_validate_contract(db, df, dataset, job)

    job.status = JobStatus.SUCCESS
    await db.commit()

    preview = df.head(settings.MAX_ROWS_PREVIEW).to_dicts()
    logger.info("file_uploaded", job_id=str(job.id), rows=len(df), dataset=dataset)

    return IngestionPreviewResponse(
        job_id=job.id,
        filename=file.filename,
        rows=len(df),
        columns=len(df.columns),
        schema=schema,
        preview=preview,
        file_path=parquet_path,
        contract_validation=contract_validation_result,
    )


@router.post("/api-source", response_model=JobResponse, summary="Ingestão via REST API externa")
async def ingest_from_api(
    request: APIIngestionRequest,
    db: AsyncSession = Depends(get_db),
):
    from app.services.ingestion.connectors import APIConnector

    job = Job(name=request.name, job_type=JobType.INGESTION, status=JobStatus.RUNNING)
    db.add(job)
    await db.flush()

    try:
        connector = APIConnector({
            "base_url": request.base_url,
            "headers": request.headers,
            "auth": request.auth,
            "data_path": request.data_path,
            "pagination": request.pagination,
        })
        df = await connector.fetch(request.endpoint, request.params)
    except Exception as e:
        job.status = JobStatus.FAILED
        job.error_message = str(e)
        await db.commit()
        raise HTTPException(422, f"Erro ao buscar dados da API: {e}")

    from app.services.ingestion.reader import SchemaInferrer
    schema = SchemaInferrer.infer(df)
    parquet_path = storage.upload_parquet(df, job.id, stage="ingestion")

    job.status = JobStatus.SUCCESS
    job.total_rows = len(df)
    job.processed_file_path = parquet_path
    job.result_summary = {"schema": schema, "parquet_path": parquet_path}
    await db.commit()

    return JobResponse.model_validate(job)


@router.post("/database", response_model=JobResponse, summary="Ingestão via banco de dados")
async def ingest_from_database(
    request: DatabaseIngestionRequest,
    db: AsyncSession = Depends(get_db),
):
    from app.services.ingestion.connectors import DatabaseConnector

    job = Job(name=request.name, job_type=JobType.INGESTION, status=JobStatus.RUNNING)
    db.add(job)
    await db.flush()

    try:
        connector = DatabaseConnector({
            "connection_string": request.connection_string,
            "query": request.query,
            "table": request.table,
        })
        df = await connector.fetch()
    except Exception as e:
        job.status = JobStatus.FAILED
        job.error_message = str(e)
        await db.commit()
        raise HTTPException(422, f"Erro ao conectar ao banco: {e}")

    from app.services.ingestion.reader import SchemaInferrer
    schema = SchemaInferrer.infer(df)
    parquet_path = storage.upload_parquet(df, job.id, stage="ingestion")

    job.status = JobStatus.SUCCESS
    job.total_rows = len(df)
    job.processed_file_path = parquet_path
    job.result_summary = {"schema": schema, "parquet_path": parquet_path}
    await db.commit()

    return JobResponse.model_validate(job)


@router.post("/crm", response_model=JobResponse, summary="Ingestão via CRM (Salesforce, HubSpot)")
async def ingest_from_crm(
    request: CRMIngestionRequest,
    db: AsyncSession = Depends(get_db),
):
    from app.services.ingestion.connectors import CRMConnector

    job = Job(name=request.name, job_type=JobType.INGESTION, status=JobStatus.RUNNING)
    db.add(job)
    await db.flush()

    try:
        connector = CRMConnector({
            "provider": request.provider,
            "credentials": request.credentials,
            "entity": request.entity,
        })
        df = await connector.fetch()
    except Exception as e:
        job.status = JobStatus.FAILED
        job.error_message = str(e)
        await db.commit()
        raise HTTPException(422, f"Erro ao conectar ao CRM: {e}")

    from app.services.ingestion.reader import SchemaInferrer
    schema = SchemaInferrer.infer(df)
    parquet_path = storage.upload_parquet(df, job.id, stage="ingestion")

    job.status = JobStatus.SUCCESS
    job.total_rows = len(df)
    job.processed_file_path = parquet_path
    job.result_summary = {"schema": schema, "parquet_path": parquet_path}
    await db.commit()

    return JobResponse.model_validate(job)


@router.post("/async-upload", response_model=JobResponse, summary="Upload assíncrono (arquivos grandes)")
async def async_upload(
    file: UploadFile = File(...),
    pipeline_id: uuid.UUID | None = None,
    db: AsyncSession = Depends(get_db),
):
    """Para arquivos grandes: faz upload para MinIO e dispara Celery task."""
    content = await file.read()
    job = Job(name=f"async_{file.filename}", job_type=JobType.FULL if pipeline_id else JobType.INGESTION)
    db.add(job)
    await db.flush()

    file_path = storage.upload_raw(content, file.filename, job.id)
    job.raw_file_path = file_path
    await db.commit()

    if pipeline_id:
        task = run_full_job.delay(str(job.id), file_path, file.filename, str(pipeline_id))
    else:
        task = run_ingestion.delay(str(job.id), file_path, file.filename)

    job.celery_task_id = task.id
    await db.commit()

    return JobResponse.model_validate(job)


@router.get("/sources", response_model=list[DataSourceResponse], summary="Lista fontes de dados cadastradas")
async def list_sources(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(DataSource).where(DataSource.is_active == True))
    return [DataSourceResponse.model_validate(s) for s in result.scalars().all()]


@router.post("/sources", response_model=DataSourceResponse, summary="Cadastra nova fonte de dados")
async def create_source(payload: DataSourceCreate, db: AsyncSession = Depends(get_db)):
    source = DataSource(**payload.model_dump())
    db.add(source)
    await db.commit()
    await db.refresh(source)
    return DataSourceResponse.model_validate(source)


# ──────────────────────────────────────────────────────────────────
# Helper: auto-validação de contrato após ingestão
# ──────────────────────────────────────────────────────────────────

async def _auto_validate_contract(db: AsyncSession, df, dataset: str, job: Job) -> dict | None:
    """
    Procura o contrato ACTIVE para o dataset. Se existir, valida o DataFrame.
    Persiste SchemaSnapshot + ContractValidation. Retorna resumo ou None se não há contrato.
    """
    import json
    import xxhash
    from sqlalchemy import select

    result = await db.execute(
        select(DataContract).where(
            DataContract.dataset == dataset,
            DataContract.status == ContractStatus.ACTIVE,
        )
    )
    contract_record = result.scalar_one_or_none()
    if not contract_record:
        return None

    contract_def = _contract_loader.from_dict(contract_record.contract_json)

    current_snapshot = _schema_detector.capture_snapshot(df)
    snap_hash = xxhash.xxh64(json.dumps(current_snapshot, default=str).encode()).hexdigest()[:16]

    prev_result = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.dataset == dataset)
        .order_by(SchemaSnapshot.created_at.desc())
        .limit(1)
    )
    prev_snap = prev_result.scalar_one_or_none()

    evolution_diff = None
    has_breaking = False
    if prev_snap:
        evolution_report = _schema_detector.detect_evolution(
            prev_snap.schema_json, current_snapshot, contract_def, dataset
        )
        evolution_diff = evolution_report.to_dict()
        has_breaking = evolution_report.has_breaking_changes

    validation_result = _contract_validator.validate(df, contract_def)

    snap = SchemaSnapshot(
        contract_id=contract_record.id,
        dataset=dataset,
        job_id=job.id,
        schema_json=current_snapshot,
        schema_hash=snap_hash,
        row_count=len(df),
        column_count=len(df.columns),
        previous_snapshot_id=prev_snap.id if prev_snap else None,
        evolution_diff=evolution_diff,
        has_breaking_changes=has_breaking,
    )
    db.add(snap)

    q = validation_result.quality
    val_record = ContractValidation(
        contract_id=contract_record.id,
        job_id=job.id,
        dataset=dataset,
        snapshot_id=snap.id,
        passed=validation_result.passed,
        blocked=validation_result.blocked,
        completeness_pct=q.completeness_pct if q else None,
        validity_pct=q.validity_pct if q else None,
        uniqueness_pct=q.uniqueness_pct if q else None,
        consistency_score=q.consistency_score if q else None,
        timeliness_hours=q.timeliness_hours if q else None,
        total_violations=len(validation_result.violations),
        block_violations=validation_result.block_count,
        warn_violations=validation_result.warn_count,
        flag_violations=validation_result.flag_count,
        violations=[v.to_dict() for v in validation_result.violations],
        schema_evolution=evolution_diff,
    )
    db.add(val_record)

    contract_record.times_validated += 1
    contract_record.last_validation_passed = validation_result.passed

    logger.info(
        "contract_auto_validated",
        dataset=dataset,
        passed=validation_result.passed,
        blocked=validation_result.blocked,
        violations=len(validation_result.violations),
    )

    return {
        "contract_id": str(contract_record.id),
        "dataset": dataset,
        "passed": validation_result.passed,
        "blocked": validation_result.blocked,
        "total_violations": len(validation_result.violations),
        "block_violations": validation_result.block_count,
        "warn_violations": validation_result.warn_count,
        "flag_violations": validation_result.flag_count,
        "quality_score": q.overall_score if q else None,
        "has_breaking_schema_changes": has_breaking,
    }
