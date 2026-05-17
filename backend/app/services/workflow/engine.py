"""
WorkflowEngine — orquestra a execução de um WorkflowRun stage por stage.

Funciona como um interpretador de grafo dirigido:
  1. Inicia no primeiro stage
  2. Executa o stage via StageExecutors
  3. Determina o próximo stage (next / gateway / human_task)
  4. Persiste o resultado de cada stage em WorkflowStageRun
  5. Pausa em human_task até decisão humana (assíncrono via Celery)

Contexto de execução (dict passado entre stages):
  quality_score           float   0-100
  completeness_pct        float
  validity_pct            float
  uniqueness_pct          float
  consistency_score       float
  has_block_violations    bool
  has_warn_violations     bool
  total_violations        int
  block_violations        int
  row_count               int
  row_count_output        int
  ai_suggestions_total    int
  ai_suggestions_auto     int    (aplicadas automaticamente)
  ai_suggestions_pending  int    (na fila de revisão humana)
  has_breaking_schema     bool
  contract_passed         bool
  parquet_path            str    (MinIO path do dado atual)
  job_id                  str
  dataset                 str
"""
from __future__ import annotations
import time
from datetime import datetime, timezone, timedelta
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.logging import get_logger
from app.models.workflow import (
    WorkflowDefinitionModel, WorkflowRun, WorkflowStageRun, HumanTask,
    RunStatus, TaskStatus
)
from .definition import StageDefinition, StageType, WorkflowDefinition
from .stages import StageExecutor

logger = get_logger("workflow.engine")


class WorkflowEngine:

    def __init__(self):
        self.executor = StageExecutor()

    async def start(
        self,
        run: WorkflowRun,
        workflow_def: WorkflowDefinition,
        db: AsyncSession,
        initial_context: dict | None = None,
    ) -> WorkflowRun:
        """
        Inicia um WorkflowRun a partir do primeiro stage.
        Executa sincronicamente até encontrar um human_task ou terminar.
        Retorna o run (possivelmente em estado AWAITING_HUMAN).
        """
        run.status = RunStatus.RUNNING
        run.started_at = _now()
        run.execution_context = initial_context or {}
        run.current_stage = workflow_def.entry_stage().name
        await db.commit()

        return await self._run_from_stage(run, workflow_def, workflow_def.entry_stage(), db)

    async def resume(
        self,
        run: WorkflowRun,
        workflow_def: WorkflowDefinition,
        next_stage_name: str,
        db: AsyncSession,
    ) -> WorkflowRun:
        """
        Retoma um workflow pausado em human_task após decisão humana.
        """
        run.status = RunStatus.RUNNING
        stage = workflow_def.get_stage(next_stage_name)
        if not stage:
            return await self._fail(run, f"Stage '{next_stage_name}' não encontrado", db)
        return await self._run_from_stage(run, workflow_def, stage, db)

    async def _run_from_stage(
        self,
        run: WorkflowRun,
        workflow_def: WorkflowDefinition,
        stage: StageDefinition,
        db: AsyncSession,
    ) -> WorkflowRun:
        """Loop principal de execução."""
        while stage:
            run.current_stage = stage.name
            await db.commit()

            logger.info("workflow_stage_start", run_id=str(run.id), stage=stage.name, type=stage.type.value)
            t0 = time.monotonic()

            stage_run = WorkflowStageRun(
                run_id=run.id,
                stage_name=stage.name,
                stage_type=stage.type.value,
                status=RunStatus.RUNNING,
                attempt=1,
            )
            db.add(stage_run)
            await db.flush()

            # Executa com retry
            output, error = await self._execute_with_retry(stage, run.execution_context, run, db)

            stage_run.duration_ms = (time.monotonic() - t0) * 1000

            if error:
                stage_run.status = RunStatus.FAILED
                stage_run.error_message = error
                await db.commit()

                # Tenta fallback
                if stage.on_failure and (fallback := workflow_def.get_stage(stage.on_failure)):
                    logger.warning("workflow_stage_failed_fallback", stage=stage.name, fallback=fallback.name)
                    stage = fallback
                    continue
                elif workflow_def.on_failure and (fallback := workflow_def.get_stage(workflow_def.on_failure)):
                    stage = fallback
                    continue
                else:
                    return await self._fail(run, f"Stage '{stage.name}' falhou: {error}", db)

            # Stage OK — atualiza contexto
            run.execution_context.update(output.get("context_update", {}))
            stage_run.status = RunStatus.SUCCESS
            stage_run.output = output

            # human_task → pausa
            if stage.type == StageType.HUMAN_TASK:
                task = await self._create_human_task(stage, stage_run, run, db)
                stage_run.output["task_id"] = str(task.id)
                next_stage_name = output.get("pending_stage")   # registra qual stage executar quando aprovado
                stage_run.next_stage = next_stage_name
                run.status = RunStatus.AWAITING_HUMAN
                await db.commit()
                logger.info("workflow_paused_human_task", run_id=str(run.id), task_id=str(task.id))
                return run

            # gateway → bifurcação
            if stage.type == StageType.GATEWAY:
                next_name = output.get("next")
                stage_run.next_stage = next_name
                await db.commit()
                stage = workflow_def.get_stage(next_name) if next_name else None
                continue

            # Estágio terminal (archive)
            if stage.type == StageType.ARCHIVE:
                stage_run.next_stage = None
                await db.commit()
                return await self._finish(run, RunStatus.FAILED if output.get("failed") else RunStatus.SUCCESS, db)

            # Próximo stage normal
            next_name = output.get("next") or stage.next
            stage_run.next_stage = next_name
            await db.commit()
            stage = workflow_def.get_stage(next_name) if next_name else None

        # Sem mais stages → sucesso
        return await self._finish(run, RunStatus.SUCCESS, db)

    async def _execute_with_retry(
        self,
        stage: StageDefinition,
        context: dict,
        run: WorkflowRun,
        db: AsyncSession,
    ) -> tuple[dict, str | None]:
        """Executa o stage com retry conforme política definida."""
        policy = stage.retry
        max_attempts = policy.max_attempts if policy else 1
        backoff = policy.backoff_seconds if policy else 0

        for attempt in range(1, max_attempts + 1):
            try:
                output = await self.executor.execute(stage, context, run, db)
                return output, None
            except Exception as e:
                logger.warning(
                    "workflow_stage_error",
                    stage=stage.name,
                    attempt=attempt,
                    max_attempts=max_attempts,
                    error=str(e),
                )
                if attempt == max_attempts:
                    return {}, str(e)
                if backoff:
                    import asyncio
                    await asyncio.sleep(min(backoff * attempt, 300))

        return {}, "Max tentativas atingidas"

    async def _create_human_task(
        self,
        stage: StageDefinition,
        stage_run: WorkflowStageRun,
        run: WorkflowRun,
        db: AsyncSession,
    ) -> HumanTask:
        due_at = (datetime.now(timezone.utc) + timedelta(hours=stage.timeout_hours)).isoformat()

        ctx = run.execution_context
        task = HumanTask(
            run_id=run.id,
            stage_run_id=stage_run.id,
            job_id=run.job_id,
            dataset=run.dataset,
            title=stage.title or f"Revisão: {stage.name}",
            description=stage.description,
            assignee_role=stage.assignee_role,
            timeout_hours=stage.timeout_hours,
            due_at=due_at,
            review_context={
                "quality_score": ctx.get("quality_score"),
                "block_violations": ctx.get("block_violations", 0),
                "warn_violations": ctx.get("warn_violations", 0),
                "total_violations": ctx.get("total_violations", 0),
                "row_count": ctx.get("row_count"),
                "ai_suggestions_pending": ctx.get("ai_suggestions_pending", 0),
                "has_breaking_schema": ctx.get("has_breaking_schema", False),
                "violations": ctx.get("violations_detail", [])[:10],
            },
        )
        db.add(task)
        await db.flush()
        return task

    async def _finish(self, run: WorkflowRun, status: RunStatus, db: AsyncSession) -> WorkflowRun:
        run.status = status
        run.finished_at = _now()
        if run.started_at:
            try:
                started = datetime.fromisoformat(run.started_at)
                run.duration_seconds = (datetime.now(timezone.utc) - started).total_seconds()
            except Exception:
                pass
        run.current_stage = None
        await db.commit()
        logger.info("workflow_finished", run_id=str(run.id), status=status.value)
        return run

    async def _fail(self, run: WorkflowRun, message: str, db: AsyncSession) -> WorkflowRun:
        run.error_message = message
        return await self._finish(run, RunStatus.FAILED, db)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()
