"""
API do Rules Engine.
CRUD de rules versionadas + aplicação + validação + diff entre versões.
"""
from __future__ import annotations
import uuid
import difflib
from fastapi import APIRouter, Depends, HTTPException, UploadFile, File, Query
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.core.database import get_db
from app.core.logging import get_logger
from app.models.rules import RulesRegistry, RulesApplication, RulesStatus
from app.services.rules.loader import RulesLoader, RulesValidationError
from app.services.rules.executor import RulesExecutor
from app.services.ingestion.storage import StorageService

router = APIRouter(prefix="/rules", tags=["Rules Engine"])
logger = get_logger("api.rules")
loader = RulesLoader()
executor = RulesExecutor()
storage = StorageService()


# ──────────────────────────────────────────────────────────────────
# Schemas
# ──────────────────────────────────────────────────────────────────

class RulesCreateRequest(BaseModel):
    yaml_content: str
    description: str | None = None
    owner: str | None = None
    activate: bool = False         # já ativa esta versão


class RulesResponse(BaseModel):
    id: uuid.UUID
    dataset: str
    version: str
    rules_hash: str
    status: RulesStatus
    description: str | None
    owner: str | None
    tags: list[str]
    times_applied: int
    last_quality_score: float | None

    model_config = {"from_attributes": True}


class ApplyRulesRequest(BaseModel):
    job_id: uuid.UUID | None = None
    rules_id: uuid.UUID | None = None   # se None, usa a versão ACTIVE do dataset
    dataset: str | None = None
    dry_run: bool = False               # só simula, não persiste resultado


class ApplyRulesResponse(BaseModel):
    rules_id: uuid.UUID
    dataset: str
    rows_input: int
    rows_output: int
    rows_removed: int
    quality_score_before: float
    quality_score_after: float
    quality_delta: float
    changes: list[dict]
    alerts_fired: list[dict]
    warnings: list[dict]
    duration_ms: float
    dry_run: bool
    output_path: str | None = None


class ValidateRulesRequest(BaseModel):
    yaml_content: str
    df_columns: list[str] = Field(default_factory=list)


class DiffResponse(BaseModel):
    rules_a_id: uuid.UUID
    rules_b_id: uuid.UUID
    diff_lines: list[str]
    changed: bool


# ──────────────────────────────────────────────────────────────────
# CRUD
# ──────────────────────────────────────────────────────────────────

@router.post("/", response_model=RulesResponse, summary="Cria nova versão de rules a partir de YAML")
async def create_rules(payload: RulesCreateRequest, db: AsyncSession = Depends(get_db)):
    try:
        rules_def = loader.from_yaml(payload.yaml_content)
    except RulesValidationError as e:
        raise HTTPException(422, {"detail": "YAML inválido", "errors": e.errors})

    rules_hash = loader.compute_hash(rules_def)

    # Calcula próxima versão semântica
    existing = await db.execute(
        select(RulesRegistry).where(RulesRegistry.dataset == rules_def.dataset).order_by(RulesRegistry.created_at.desc())
    )
    versions = existing.scalars().all()
    next_version = _next_version(versions)

    registry = RulesRegistry(
        dataset=rules_def.dataset,
        version=next_version,
        rules_hash=rules_hash,
        yaml_content=payload.yaml_content,
        rules_json=rules_def.model_dump(exclude_none=True, by_alias=True),
        status=RulesStatus.ACTIVE if payload.activate else RulesStatus.DRAFT,
        description=payload.description or rules_def.description,
        owner=payload.owner or rules_def.owner,
        tags=rules_def.tags,
    )

    if payload.activate:
        # Depreca versão anterior ativa
        await db.execute(
            update(RulesRegistry)
            .where(RulesRegistry.dataset == rules_def.dataset, RulesRegistry.status == RulesStatus.ACTIVE)
            .values(status=RulesStatus.DEPRECATED)
        )

    db.add(registry)
    await db.commit()
    await db.refresh(registry)
    logger.info("rules_created", dataset=rules_def.dataset, version=next_version, hash=rules_hash)
    return RulesResponse.model_validate(registry)


@router.post("/upload", response_model=RulesResponse, summary="Upload de arquivo .rules.yml")
async def upload_rules_file(
    file: UploadFile = File(...),
    activate: bool = Query(default=False),
    description: str | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    content = (await file.read()).decode("utf-8")
    return await create_rules(RulesCreateRequest(yaml_content=content, activate=activate, description=description), db)


@router.get("/", response_model=list[RulesResponse], summary="Lista todos os rules (opcionalmente filtrado por dataset)")
async def list_rules(
    dataset: str | None = Query(default=None),
    status: RulesStatus | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    q = select(RulesRegistry).order_by(RulesRegistry.created_at.desc())
    if dataset:
        q = q.where(RulesRegistry.dataset == dataset)
    if status:
        q = q.where(RulesRegistry.status == status)
    result = await db.execute(q)
    return [RulesResponse.model_validate(r) for r in result.scalars().all()]


@router.get("/{rules_id}", response_model=RulesResponse, summary="Detalhe de um rules")
async def get_rules(rules_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    r = await _get_registry(db, rules_id)
    return RulesResponse.model_validate(r)


@router.get("/{rules_id}/yaml", response_model=dict, summary="Retorna o YAML original do rules")
async def get_rules_yaml(rules_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    r = await _get_registry(db, rules_id)
    return {"dataset": r.dataset, "version": r.version, "yaml": r.yaml_content}


@router.post("/{rules_id}/activate", response_model=RulesResponse, summary="Ativa uma versão (depreca a anterior)")
async def activate_rules(rules_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    r = await _get_registry(db, rules_id)
    await db.execute(
        update(RulesRegistry)
        .where(RulesRegistry.dataset == r.dataset, RulesRegistry.status == RulesStatus.ACTIVE)
        .values(status=RulesStatus.DEPRECATED)
    )
    r.status = RulesStatus.ACTIVE
    await db.commit()
    await db.refresh(r)
    return RulesResponse.model_validate(r)


@router.delete("/{rules_id}", summary="Depreca um rules (não remove do histórico)")
async def deprecate_rules(rules_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    r = await _get_registry(db, rules_id)
    if r.status == RulesStatus.ACTIVE:
        raise HTTPException(400, "Não é possível deprecar rules ativos. Ative outro primeiro.")
    r.status = RulesStatus.DEPRECATED
    await db.commit()
    return {"status": "deprecated", "rules_id": str(rules_id)}


# ──────────────────────────────────────────────────────────────────
# Aplicação e Validação
# ──────────────────────────────────────────────────────────────────

@router.post("/apply", response_model=ApplyRulesResponse, summary="Aplica rules a um dataset (job_id ou upload)")
async def apply_rules(payload: ApplyRulesRequest, db: AsyncSession = Depends(get_db)):
    # Resolve qual rules usar
    if payload.rules_id:
        registry = await _get_registry(db, payload.rules_id)
    elif payload.dataset:
        result = await db.execute(
            select(RulesRegistry)
            .where(RulesRegistry.dataset == payload.dataset, RulesRegistry.status == RulesStatus.ACTIVE)
        )
        registry = result.scalar_one_or_none()
        if not registry:
            raise HTTPException(404, f"Nenhum rules ACTIVE encontrado para dataset '{payload.dataset}'")
    else:
        raise HTTPException(400, "Informe rules_id ou dataset")

    # Carrega DataFrame
    if payload.job_id:
        from app.models.job import Job
        job_result = await db.execute(select(Job).where(Job.id == payload.job_id))
        job = job_result.scalar_one_or_none()
        if not job or not job.processed_file_path:
            raise HTTPException(404, "Job não encontrado ou sem dados processados")
        df = storage.load_parquet(job.processed_file_path)
    else:
        raise HTTPException(400, "job_id é obrigatório")

    # Carrega e aplica rules
    rules_def = loader.from_dict(registry.rules_json)
    df_result, report = executor.apply(df, rules_def)

    output_path = None
    if not payload.dry_run and payload.job_id:
        output_path = storage.upload_parquet(df_result, payload.job_id, stage="rules_applied")

        # Persiste aplicação
        app_record = RulesApplication(
            rules_id=registry.id,
            job_id=payload.job_id,
            dataset=registry.dataset,
            rows_input=report.rows_input,
            rows_output=report.rows_output,
            quality_score_before=report.quality_score_before,
            quality_score_after=report.quality_score_after,
            changes_count=len(report.changes),
            alerts_fired=len(report.alerts_fired),
            duration_ms=report.total_duration_ms,
            report_json=_report_to_dict(report),
            changes_summary=[
                {"rule": c.rule_type, "column": c.column, "rows": c.rows_affected, "desc": c.description}
                for c in report.changes
            ],
            success=True,
        )
        db.add(app_record)
        registry.times_applied += 1
        registry.last_quality_score = report.quality_score_after
        await db.commit()

    logger.info("rules_applied", dataset=registry.dataset, version=registry.version, dry_run=payload.dry_run, quality_delta=report.quality_score_after - report.quality_score_before)

    return ApplyRulesResponse(
        rules_id=registry.id,
        dataset=registry.dataset,
        rows_input=report.rows_input,
        rows_output=report.rows_output,
        rows_removed=report.total_rows_removed,
        quality_score_before=report.quality_score_before,
        quality_score_after=report.quality_score_after,
        quality_delta=round(report.quality_score_after - report.quality_score_before, 1),
        changes=[{"rule": c.rule_type, "column": c.column, "rows": c.rows_affected, "desc": c.description, "error": c.error} for c in report.changes],
        alerts_fired=report.alerts_fired,
        warnings=report.warnings,
        duration_ms=round(report.total_duration_ms, 1),
        dry_run=payload.dry_run,
        output_path=output_path,
    )


@router.post("/validate", summary="Valida um YAML de rules sem persistir")
async def validate_rules(payload: ValidateRulesRequest):
    try:
        rules_def = loader.from_yaml(payload.yaml_content)
    except RulesValidationError as e:
        return {"valid": False, "errors": e.errors, "warnings": []}

    warnings = loader.validate_against_schema(rules_def, payload.df_columns)
    rules_hash = loader.compute_hash(rules_def)

    return {
        "valid": True,
        "errors": [],
        "warnings": warnings,
        "dataset": rules_def.dataset,
        "rules_hash": rules_hash,
        "column_rules_count": len(rules_def.columns),
        "custom_rules_count": len(rules_def.custom_rules),
        "alerts_count": len(rules_def.alerts),
    }


# ──────────────────────────────────────────────────────────────────
# Histórico e Diff
# ──────────────────────────────────────────────────────────────────

@router.get("/{rules_id}/history", summary="Histórico de aplicações deste rules")
async def get_application_history(rules_id: uuid.UUID, limit: int = Query(default=20, le=100), db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(RulesApplication)
        .where(RulesApplication.rules_id == rules_id)
        .order_by(RulesApplication.created_at.desc())
        .limit(limit)
    )
    apps = result.scalars().all()
    return [
        {
            "id": str(a.id),
            "job_id": str(a.job_id) if a.job_id else None,
            "dataset": a.dataset,
            "rows_input": a.rows_input,
            "rows_output": a.rows_output,
            "quality_before": a.quality_score_before,
            "quality_after": a.quality_score_after,
            "changes_count": a.changes_count,
            "alerts_fired": a.alerts_fired,
            "duration_ms": a.duration_ms,
            "success": a.success,
            "applied_at": a.created_at.isoformat(),
        }
        for a in apps
    ]


@router.get("/diff/{rules_a_id}/{rules_b_id}", response_model=DiffResponse, summary="Diff YAML entre duas versões de rules")
async def diff_rules(rules_a_id: uuid.UUID, rules_b_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    ra = await _get_registry(db, rules_a_id)
    rb = await _get_registry(db, rules_b_id)

    diff = list(difflib.unified_diff(
        ra.yaml_content.splitlines(keepends=True),
        rb.yaml_content.splitlines(keepends=True),
        fromfile=f"{ra.dataset} v{ra.version}",
        tofile=f"{rb.dataset} v{rb.version}",
    ))
    return DiffResponse(
        rules_a_id=rules_a_id,
        rules_b_id=rules_b_id,
        diff_lines=diff,
        changed=bool(diff),
    )


# ──────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────

async def _get_registry(db: AsyncSession, rules_id: uuid.UUID) -> RulesRegistry:
    result = await db.execute(select(RulesRegistry).where(RulesRegistry.id == rules_id))
    r = result.scalar_one_or_none()
    if not r:
        raise HTTPException(404, "Rules não encontrado")
    return r


def _next_version(existing: list[RulesRegistry]) -> str:
    if not existing:
        return "1.0.0"
    latest = existing[0].version
    parts = latest.split(".")
    try:
        major, minor, patch = int(parts[0]), int(parts[1]), int(parts[2])
        return f"{major}.{minor}.{patch + 1}"
    except (ValueError, IndexError):
        return f"{latest}.1"


def _report_to_dict(report) -> dict:
    return {
        "dataset": report.dataset,
        "rules_version": report.rules_version,
        "rows_input": report.rows_input,
        "rows_output": report.rows_output,
        "quality_score_before": report.quality_score_before,
        "quality_score_after": report.quality_score_after,
        "total_duration_ms": report.total_duration_ms,
        "changes": [
            {"rule_type": c.rule_type, "column": c.column, "description": c.description, "rows_affected": c.rows_affected, "error": c.error}
            for c in report.changes
        ],
        "alerts_fired": report.alerts_fired,
        "warnings": report.warnings,
    }
