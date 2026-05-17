"""
API de Data Contracts e Schema Evolution.
"""
from __future__ import annotations
import uuid
import difflib
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.core.database import get_db
from app.core.logging import get_logger
from app.models.contracts import DataContract, SchemaSnapshot, ContractValidation, ContractStatus
from app.services.contracts.loader import ContractLoader, ContractValidationError
from app.services.contracts.validator import ContractValidator
from app.services.contracts.evolution import SchemaEvolutionDetector
from app.services.ingestion.storage import StorageService

router = APIRouter(prefix="/contracts", tags=["Data Contracts"])
logger = get_logger("api.contracts")
loader = ContractLoader()
validator = ContractValidator()
detector = SchemaEvolutionDetector()
storage = StorageService()


# ──────────────────────────────────────────────────────────────────
# Schemas de request/response
# ──────────────────────────────────────────────────────────────────

class ContractCreateRequest(BaseModel):
    yaml_content: str
    description: str | None = None
    owner: str | None = None
    activate: bool = False


class ContractResponse(BaseModel):
    id: uuid.UUID
    dataset: str
    version: str
    contract_hash: str
    status: ContractStatus
    description: str | None
    owner: str | None
    tags: list[str]
    pii_columns: list[str]
    times_validated: int
    last_validation_passed: bool | None

    model_config = {"from_attributes": True}


class ValidateRequest(BaseModel):
    job_id: uuid.UUID
    contract_id: uuid.UUID | None = None
    dataset: str | None = None


class ValidationResponse(BaseModel):
    contract_id: uuid.UUID
    dataset: str
    passed: bool
    blocked: bool
    total_violations: int
    block_violations: int
    warn_violations: int
    flag_violations: int
    violations: list[dict]
    quality: dict | None
    schema_evolution: dict | None


class SnapshotResponse(BaseModel):
    id: uuid.UUID
    dataset: str
    job_id: uuid.UUID | None
    row_count: int
    column_count: int
    schema_hash: str
    has_breaking_changes: bool
    evolution_diff: dict | None

    model_config = {"from_attributes": True}


class QualityDimensionsResponse(BaseModel):
    completeness_pct: float
    validity_pct: float
    uniqueness_pct: float
    consistency_score: float
    timeliness_hours: float | None
    overall_score: float
    row_count: int
    column_count: int


# ──────────────────────────────────────────────────────────────────
# CRUD de Contratos
# ──────────────────────────────────────────────────────────────────

@router.post("/", response_model=ContractResponse, summary="Cria novo contrato de dados a partir de YAML")
async def create_contract(payload: ContractCreateRequest, db: AsyncSession = Depends(get_db)):
    try:
        contract_def = loader.from_yaml(payload.yaml_content)
    except ContractValidationError as e:
        raise HTTPException(422, {"detail": "YAML inválido", "errors": e.errors})

    contract_hash = loader.compute_hash(contract_def)

    # Próxima versão
    existing = await db.execute(
        select(DataContract).where(DataContract.dataset == contract_def.dataset).order_by(DataContract.created_at.desc())
    )
    versions = existing.scalars().all()
    next_version = _next_version(versions)

    # PII columns
    pii_cols = [col for col, cc in contract_def.columns.items() if cc.pii]

    if payload.activate:
        await db.execute(
            update(DataContract)
            .where(DataContract.dataset == contract_def.dataset, DataContract.status == ContractStatus.ACTIVE)
            .values(status=ContractStatus.DEPRECATED)
        )

    record = DataContract(
        dataset=contract_def.dataset,
        version=next_version,
        contract_hash=contract_hash,
        yaml_content=payload.yaml_content,
        contract_json=contract_def.model_dump(exclude_none=True),
        status=ContractStatus.ACTIVE if payload.activate else ContractStatus.DRAFT,
        description=payload.description or contract_def.description,
        owner=payload.owner or contract_def.owner,
        tags=contract_def.tags,
        pii_columns=pii_cols,
    )
    db.add(record)
    await db.commit()
    await db.refresh(record)
    logger.info("contract_created", dataset=contract_def.dataset, version=next_version)
    return ContractResponse.model_validate(record)


@router.get("/", response_model=list[ContractResponse], summary="Lista contratos")
async def list_contracts(
    dataset: str | None = Query(default=None),
    status: ContractStatus | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    q = select(DataContract).order_by(DataContract.created_at.desc())
    if dataset:
        q = q.where(DataContract.dataset == dataset)
    if status:
        q = q.where(DataContract.status == status)
    result = await db.execute(q)
    return [ContractResponse.model_validate(r) for r in result.scalars().all()]


@router.get("/{contract_id}", response_model=ContractResponse)
async def get_contract(contract_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    c = await _get_contract(db, contract_id)
    return ContractResponse.model_validate(c)


@router.get("/{contract_id}/yaml", summary="Retorna o YAML original do contrato")
async def get_contract_yaml(contract_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    c = await _get_contract(db, contract_id)
    return {"dataset": c.dataset, "version": c.version, "yaml": c.yaml_content}


@router.post("/{contract_id}/activate", response_model=ContractResponse, summary="Ativa versão do contrato")
async def activate_contract(contract_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    c = await _get_contract(db, contract_id)
    await db.execute(
        update(DataContract)
        .where(DataContract.dataset == c.dataset, DataContract.status == ContractStatus.ACTIVE)
        .values(status=ContractStatus.DEPRECATED)
    )
    c.status = ContractStatus.ACTIVE
    await db.commit()
    await db.refresh(c)
    return ContractResponse.model_validate(c)


# ──────────────────────────────────────────────────────────────────
# Validação e Schema Snapshot
# ──────────────────────────────────────────────────────────────────

@router.post("/validate", response_model=ValidationResponse, summary="Valida um job contra o contrato do dataset")
async def validate_job(payload: ValidateRequest, db: AsyncSession = Depends(get_db)):
    # Resolve contrato
    if payload.contract_id:
        contract_record = await _get_contract(db, payload.contract_id)
    elif payload.dataset:
        result = await db.execute(
            select(DataContract).where(DataContract.dataset == payload.dataset, DataContract.status == ContractStatus.ACTIVE)
        )
        contract_record = result.scalar_one_or_none()
        if not contract_record:
            raise HTTPException(404, f"Nenhum contrato ACTIVE para dataset '{payload.dataset}'")
    else:
        raise HTTPException(400, "Informe contract_id ou dataset")

    # Carrega DataFrame
    from app.models.job import Job
    job_result = await db.execute(select(Job).where(Job.id == payload.job_id))
    job = job_result.scalar_one_or_none()
    if not job or not job.processed_file_path:
        raise HTTPException(404, "Job não encontrado ou sem dados")

    df = storage.load_parquet(job.processed_file_path)
    contract_def = loader.from_dict(contract_record.contract_json)

    # Captura snapshot atual
    current_snapshot = detector.capture_snapshot(df)
    import xxhash, json
    snap_hash = xxhash.xxh64(json.dumps(current_snapshot, default=str).encode()).hexdigest()[:16]

    # Busca snapshot anterior para detecção de evolução
    prev_result = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.dataset == contract_record.dataset)
        .order_by(SchemaSnapshot.created_at.desc())
        .limit(1)
    )
    prev_snap = prev_result.scalar_one_or_none()

    evolution_report = None
    evolution_diff = None
    has_breaking = False
    if prev_snap:
        evolution_report = detector.detect_evolution(
            prev_snap.schema_json, current_snapshot, contract_def, contract_record.dataset
        )
        evolution_diff = evolution_report.to_dict()
        has_breaking = evolution_report.has_breaking_changes

    # Valida contrato
    validation_result = validator.validate(df, contract_def)

    # Persiste snapshot
    snap = SchemaSnapshot(
        contract_id=contract_record.id,
        dataset=contract_record.dataset,
        job_id=payload.job_id,
        schema_json=current_snapshot,
        schema_hash=snap_hash,
        row_count=len(df),
        column_count=len(df.columns),
        previous_snapshot_id=prev_snap.id if prev_snap else None,
        evolution_diff=evolution_diff,
        has_breaking_changes=has_breaking,
    )
    db.add(snap)

    # Persiste validação
    q = validation_result.quality
    val_record = ContractValidation(
        contract_id=contract_record.id,
        job_id=payload.job_id,
        dataset=contract_record.dataset,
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
    await db.commit()

    quality_dict = None
    if q:
        quality_dict = {
            "completeness_pct": q.completeness_pct,
            "validity_pct": q.validity_pct,
            "uniqueness_pct": q.uniqueness_pct,
            "consistency_score": q.consistency_score,
            "timeliness_hours": q.timeliness_hours,
            "overall_score": q.overall_score,
            "row_count": q.row_count,
        }

    return ValidationResponse(
        contract_id=contract_record.id,
        dataset=contract_record.dataset,
        passed=validation_result.passed,
        blocked=validation_result.blocked,
        total_violations=len(validation_result.violations),
        block_violations=validation_result.block_count,
        warn_violations=validation_result.warn_count,
        flag_violations=validation_result.flag_count,
        violations=[v.to_dict() for v in validation_result.violations],
        quality=quality_dict,
        schema_evolution=evolution_diff,
    )


@router.get("/{contract_id}/snapshots", response_model=list[SnapshotResponse], summary="Histórico de snapshots do contrato")
async def list_snapshots(
    contract_id: uuid.UUID,
    limit: int = Query(default=20, le=100),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        select(SchemaSnapshot)
        .where(SchemaSnapshot.contract_id == contract_id)
        .order_by(SchemaSnapshot.created_at.desc())
        .limit(limit)
    )
    return [SnapshotResponse.model_validate(s) for s in result.scalars().all()]


@router.get("/snapshots/{snapshot_a_id}/diff/{snapshot_b_id}", summary="Diff detalhado entre dois snapshots")
async def diff_snapshots(snapshot_a_id: uuid.UUID, snapshot_b_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    sa = await _get_snapshot(db, snapshot_a_id)
    sb = await _get_snapshot(db, snapshot_b_id)
    evolution = detector.detect_evolution(sa.schema_json, sb.schema_json, dataset=sa.dataset)
    return {
        "snapshot_a": {"id": str(sa.id), "created_at": sa.created_at.isoformat(), "rows": sa.row_count},
        "snapshot_b": {"id": str(sb.id), "created_at": sb.created_at.isoformat(), "rows": sb.row_count},
        "evolution": evolution.to_dict(),
        "has_breaking_changes": evolution.has_breaking_changes,
    }


@router.get("/dataset/{dataset}/quality-history", summary="Histórico das 6 dimensões de qualidade")
async def quality_history(dataset: str, limit: int = Query(default=30, le=200), db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(ContractValidation)
        .where(ContractValidation.dataset == dataset)
        .order_by(ContractValidation.created_at.desc())
        .limit(limit)
    )
    records = result.scalars().all()
    return [
        {
            "validated_at": r.created_at.isoformat(),
            "passed": r.passed,
            "blocked": r.blocked,
            "completeness_pct": r.completeness_pct,
            "validity_pct": r.validity_pct,
            "uniqueness_pct": r.uniqueness_pct,
            "consistency_score": r.consistency_score,
            "timeliness_hours": r.timeliness_hours,
            "total_violations": r.total_violations,
            "block_violations": r.block_violations,
        }
        for r in records
    ]


@router.post("/validate/yaml", summary="Valida YAML de contrato sem persistir")
async def validate_contract_yaml(yaml_content: str = Body(..., media_type="text/plain")):
    try:
        contract_def = loader.from_yaml(yaml_content)
        contract_hash = loader.compute_hash(contract_def)
        return {
            "valid": True,
            "dataset": contract_def.dataset,
            "contract_hash": contract_hash,
            "columns_count": len(contract_def.columns),
            "pii_columns": [c for c, cc in contract_def.columns.items() if cc.pii],
            "errors": [],
        }
    except ContractValidationError as e:
        return {"valid": False, "errors": e.errors}


# ──────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────

async def _get_contract(db: AsyncSession, contract_id: uuid.UUID) -> DataContract:
    result = await db.execute(select(DataContract).where(DataContract.id == contract_id))
    c = result.scalar_one_or_none()
    if not c:
        raise HTTPException(404, "Contrato não encontrado")
    return c


async def _get_snapshot(db: AsyncSession, snapshot_id: uuid.UUID) -> SchemaSnapshot:
    result = await db.execute(select(SchemaSnapshot).where(SchemaSnapshot.id == snapshot_id))
    s = result.scalar_one_or_none()
    if not s:
        raise HTTPException(404, "Snapshot não encontrado")
    return s


def _next_version(existing: list) -> str:
    if not existing:
        return "1.0.0"
    latest = existing[0].version
    parts = latest.split(".")
    try:
        return f"{parts[0]}.{parts[1]}.{int(parts[2]) + 1}"
    except (ValueError, IndexError):
        return f"{latest}.1"
