"""
API do Workflow Engine — Data Process Engine estilo Camunda.
"""
from __future__ import annotations
import uuid
from datetime import datetime, timezone
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, update

from app.core.database import get_db
from app.core.logging import get_logger
from app.models.workflow import (
    WorkflowDefinitionModel, WorkflowRun, WorkflowStageRun, HumanTask,
    WorkflowStatus, RunStatus, TaskStatus,
)
from app.models.job import Job
from app.services.workflow.loader import WorkflowLoader, WorkflowValidationError
from app.services.workflow.engine import WorkflowEngine

router = APIRouter(prefix="/workflows", tags=["Workflow Engine"])
logger = get_logger("api.workflows")
loader = WorkflowLoader()
engine = WorkflowEngine()


# ──────────────────────────────────────────────────────────────────
# Schemas
# ──────────────────────────────────────────────────────────────────

class WorkflowCreateRequest(BaseModel):
    yaml_content: str
    description: str | None = None
    owner: str | None = None
    activate: bool = False


class WorkflowResponse(BaseModel):
    id: uuid.UUID
    name: str
    version: str
    workflow_hash: str
    status: WorkflowStatus
    description: str | None
    owner: str | None
    tags: list[str]
    times_executed: int
    last_success_rate: float | None

    model_config = {"from_attributes": True}


class RunRequest(BaseModel):
    job_id: uuid.UUID
    dataset: str | None = None
    initial_context: dict | None = None


class RunResponse(BaseModel):
    id: uuid.UUID
    workflow_id: uuid.UUID
    job_id: uuid.UUID | None
    dataset: str | None
    status: RunStatus
    current_stage: str | None
    quality_score_final: float | None
    total_rows_input: int | None
    total_rows_output: int | None
    duration_seconds: float | None
    error_message: str | None
    started_at: str | None
    finished_at: str | None

    model_config = {"from_attributes": True}


class StageRunResponse(BaseModel):
    id: uuid.UUID
    stage_name: str
    stage_type: str
    status: RunStatus
    attempt: int
    next_stage: str | None
    duration_ms: float | None
    error_message: str | None
    output: dict

    model_config = {"from_attributes": True}


class TaskResponse(BaseModel):
    id: uuid.UUID
    run_id: uuid.UUID
    job_id: uuid.UUID | None
    dataset: str | None
    title: str
    description: str | None
    assignee_role: str | None
    status: TaskStatus
    timeout_hours: int
    due_at: str | None
    review_context: dict
    decided_by: str | None
    decided_at: str | None
    decision_notes: str | None

    model_config = {"from_attributes": True}


class TaskDecisionRequest(BaseModel):
    decision: str    # "approve" ou "reject"
    decided_by: str = "anonymous"
    notes: str | None = None


# ──────────────────────────────────────────────────────────────────
# CRUD de Workflows
# ──────────────────────────────────────────────────────────────────

@router.post("/", response_model=WorkflowResponse, summary="Cria novo workflow a partir de YAML")
async def create_workflow(payload: WorkflowCreateRequest, db: AsyncSession = Depends(get_db)):
    try:
        workflow_def = loader.from_yaml(payload.yaml_content)
    except WorkflowValidationError as e:
        raise HTTPException(422, {"detail": "YAML inválido", "errors": e.errors})

    workflow_hash = loader.compute_hash(workflow_def)

    existing = await db.execute(
        select(WorkflowDefinitionModel)
        .where(WorkflowDefinitionModel.name == workflow_def.workflow)
        .order_by(WorkflowDefinitionModel.created_at.desc())
    )
    versions = existing.scalars().all()
    next_version = _next_version(versions)

    if payload.activate:
        await db.execute(
            update(WorkflowDefinitionModel)
            .where(
                WorkflowDefinitionModel.name == workflow_def.workflow,
                WorkflowDefinitionModel.status == WorkflowStatus.ACTIVE,
            )
            .values(status=WorkflowStatus.DEPRECATED)
        )

    record = WorkflowDefinitionModel(
        name=workflow_def.workflow,
        version=next_version,
        workflow_hash=workflow_hash,
        yaml_content=payload.yaml_content,
        workflow_json=workflow_def.model_dump(exclude_none=True),
        status=WorkflowStatus.ACTIVE if payload.activate else WorkflowStatus.DRAFT,
        description=payload.description or workflow_def.description,
        owner=payload.owner or workflow_def.owner,
        tags=workflow_def.tags,
    )
    db.add(record)
    await db.commit()
    await db.refresh(record)
    logger.info("workflow_created", name=workflow_def.workflow, version=next_version)
    return WorkflowResponse.model_validate(record)


@router.get("/", response_model=list[WorkflowResponse], summary="Lista workflows")
async def list_workflows(
    status: WorkflowStatus | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    q = select(WorkflowDefinitionModel).order_by(WorkflowDefinitionModel.created_at.desc())
    if status:
        q = q.where(WorkflowDefinitionModel.status == status)
    result = await db.execute(q)
    return [WorkflowResponse.model_validate(r) for r in result.scalars().all()]


@router.get("/{workflow_id}", response_model=WorkflowResponse)
async def get_workflow(workflow_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    w = await _get_workflow(db, workflow_id)
    return WorkflowResponse.model_validate(w)


@router.get("/{workflow_id}/yaml", summary="Retorna o YAML do workflow")
async def get_workflow_yaml(workflow_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    w = await _get_workflow(db, workflow_id)
    return {"name": w.name, "version": w.version, "yaml": w.yaml_content}


@router.post("/{workflow_id}/activate", response_model=WorkflowResponse, summary="Ativa versão do workflow")
async def activate_workflow(workflow_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    w = await _get_workflow(db, workflow_id)
    await db.execute(
        update(WorkflowDefinitionModel)
        .where(
            WorkflowDefinitionModel.name == w.name,
            WorkflowDefinitionModel.status == WorkflowStatus.ACTIVE,
        )
        .values(status=WorkflowStatus.DEPRECATED)
    )
    w.status = WorkflowStatus.ACTIVE
    await db.commit()
    await db.refresh(w)
    return WorkflowResponse.model_validate(w)


# ──────────────────────────────────────────────────────────────────
# Execução
# ──────────────────────────────────────────────────────────────────

@router.post("/{workflow_id}/execute", response_model=RunResponse, summary="Executa workflow em um job")
async def execute_workflow(
    workflow_id: uuid.UUID,
    payload: RunRequest,
    db: AsyncSession = Depends(get_db),
):
    w = await _get_workflow(db, workflow_id)
    if w.status != WorkflowStatus.ACTIVE:
        raise HTTPException(400, f"Workflow não está ACTIVE (status: {w.status.value})")

    # Verifica job
    job_result = await db.execute(select(Job).where(Job.id == payload.job_id))
    job = job_result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")

    workflow_def = loader.from_dict(w.workflow_json)

    run = WorkflowRun(
        workflow_id=workflow_id,
        job_id=payload.job_id,
        dataset=payload.dataset or job.result_summary.get("dataset") if job.result_summary else None,
        total_rows_input=job.total_rows,
    )
    db.add(run)
    await db.flush()

    initial_ctx = payload.initial_context or {}
    if payload.dataset:
        initial_ctx["dataset"] = payload.dataset

    run = await engine.start(run, workflow_def, db, initial_context=initial_ctx)

    w.times_executed += 1
    await db.commit()

    logger.info("workflow_executed", workflow=w.name, run_id=str(run.id), status=run.status.value)
    return RunResponse.model_validate(run)


@router.get("/{workflow_id}/runs", response_model=list[RunResponse], summary="Histórico de execuções")
async def list_runs(
    workflow_id: uuid.UUID,
    limit: int = Query(default=20, le=100),
    status: RunStatus | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    q = (
        select(WorkflowRun)
        .where(WorkflowRun.workflow_id == workflow_id)
        .order_by(WorkflowRun.created_at.desc())
        .limit(limit)
    )
    if status:
        q = q.where(WorkflowRun.status == status)
    result = await db.execute(q)
    return [RunResponse.model_validate(r) for r in result.scalars().all()]


@router.get("/runs/{run_id}", response_model=RunResponse, summary="Status de uma execução")
async def get_run(run_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    run = await _get_run(db, run_id)
    return RunResponse.model_validate(run)


@router.get("/runs/{run_id}/stages", response_model=list[StageRunResponse], summary="Histórico de stages da execução")
async def list_stage_runs(run_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    await _get_run(db, run_id)
    result = await db.execute(
        select(WorkflowStageRun)
        .where(WorkflowStageRun.run_id == run_id)
        .order_by(WorkflowStageRun.created_at)
    )
    return [StageRunResponse.model_validate(s) for s in result.scalars().all()]


# ──────────────────────────────────────────────────────────────────
# Human Tasks
# ──────────────────────────────────────────────────────────────────

@router.get("/tasks/pending", response_model=list[TaskResponse], summary="Lista tarefas humanas pendentes")
async def list_pending_tasks(
    dataset: str | None = Query(default=None),
    assignee_role: str | None = Query(default=None),
    db: AsyncSession = Depends(get_db),
):
    q = select(HumanTask).where(HumanTask.status == TaskStatus.PENDING).order_by(HumanTask.due_at)
    if dataset:
        q = q.where(HumanTask.dataset == dataset)
    if assignee_role:
        q = q.where(HumanTask.assignee_role == assignee_role)
    result = await db.execute(q)
    return [TaskResponse.model_validate(t) for t in result.scalars().all()]


@router.get("/tasks/{task_id}", response_model=TaskResponse, summary="Detalhes de uma task")
async def get_task(task_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    t = await _get_task(db, task_id)
    return TaskResponse.model_validate(t)


@router.post("/tasks/{task_id}/decide", response_model=RunResponse, summary="Aprova ou rejeita uma human task")
async def decide_task(
    task_id: uuid.UUID,
    payload: TaskDecisionRequest,
    db: AsyncSession = Depends(get_db),
):
    task = await _get_task(db, task_id)
    if task.status != TaskStatus.PENDING:
        raise HTTPException(400, f"Task já foi resolvida (status: {task.status.value})")

    approved = payload.decision.lower() == "approve"
    task.status = TaskStatus.APPROVED if approved else TaskStatus.REJECTED
    task.decided_by = payload.decided_by
    task.decided_at = datetime.now(timezone.utc).isoformat()
    task.decision_notes = payload.notes
    await db.flush()

    # Busca o run e resume
    run = await _get_run(db, task.run_id)
    w = await _get_workflow(db, run.workflow_id)
    workflow_def = loader.from_dict(w.workflow_json)

    # Determina qual stage executar após decisão
    stage_run_result = await db.execute(
        select(WorkflowStageRun).where(WorkflowStageRun.id == task.stage_run_id)
    )
    stage_run = stage_run_result.scalar_one_or_none()

    if approved:
        next_stage = stage_run.output.get("pending_stage") if stage_run else None
    else:
        next_stage = stage_run.output.get("reject_stage") if stage_run else None

    if not next_stage:
        run.status = RunStatus.SUCCESS if approved else RunStatus.FAILED
        run.finished_at = datetime.now(timezone.utc).isoformat()
        await db.commit()
        return RunResponse.model_validate(run)

    run = await engine.resume(run, workflow_def, next_stage, db)
    await db.commit()

    logger.info(
        "human_task_decided",
        task_id=str(task_id),
        decision=payload.decision,
        decided_by=payload.decided_by,
        next_stage=next_stage,
    )
    return RunResponse.model_validate(run)


# ──────────────────────────────────────────────────────────────────
# Validate YAML
# ──────────────────────────────────────────────────────────────────

@router.post("/validate/yaml", summary="Valida YAML de workflow sem persistir")
async def validate_workflow_yaml(yaml_content: str = Body(..., media_type="text/plain")):
    try:
        workflow_def = loader.from_yaml(yaml_content)
        workflow_hash = loader.compute_hash(workflow_def)
        return {
            "valid": True,
            "workflow": workflow_def.workflow,
            "workflow_hash": workflow_hash,
            "stages_count": len(workflow_def.stages),
            "stage_types": list({s.type.value for s in workflow_def.stages}),
            "has_gateways": any(s.type.value == "gateway" for s in workflow_def.stages),
            "has_human_tasks": any(s.type.value == "human_task" for s in workflow_def.stages),
            "errors": [],
        }
    except WorkflowValidationError as e:
        return {"valid": False, "errors": e.errors}


# ──────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────

async def _get_workflow(db: AsyncSession, workflow_id: uuid.UUID) -> WorkflowDefinitionModel:
    result = await db.execute(select(WorkflowDefinitionModel).where(WorkflowDefinitionModel.id == workflow_id))
    w = result.scalar_one_or_none()
    if not w:
        raise HTTPException(404, "Workflow não encontrado")
    return w


async def _get_run(db: AsyncSession, run_id: uuid.UUID) -> WorkflowRun:
    result = await db.execute(select(WorkflowRun).where(WorkflowRun.id == run_id))
    r = result.scalar_one_or_none()
    if not r:
        raise HTTPException(404, "WorkflowRun não encontrado")
    return r


async def _get_task(db: AsyncSession, task_id: uuid.UUID) -> HumanTask:
    result = await db.execute(select(HumanTask).where(HumanTask.id == task_id))
    t = result.scalar_one_or_none()
    if not t:
        raise HTTPException(404, "HumanTask não encontrada")
    return t


def _next_version(existing: list) -> str:
    if not existing:
        return "1.0.0"
    latest = existing[0].version
    parts = latest.split(".")
    try:
        return f"{parts[0]}.{parts[1]}.{int(parts[2]) + 1}"
    except (ValueError, IndexError):
        return f"{latest}.1"
