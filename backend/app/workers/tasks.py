"""
Tasks Celery — executam ingestão, tratamento e pipeline de forma assíncrona.
Cada task atualiza o Job no banco e registra métricas no ClickHouse.
"""
import asyncio
import time
import uuid
from typing import Any

from .celery_app import celery_app
from app.core.logging import get_logger

logger = get_logger("workers.tasks")


def _run_async(coro):
    """Executa corrotina async dentro do contexto síncrono do Celery."""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


@celery_app.task(bind=True, name="app.workers.tasks.run_ingestion", max_retries=3)
def run_ingestion(self, job_id: str, file_path: str, filename: str, options: dict | None = None) -> dict:
    """Task de ingestão: lê arquivo do MinIO, persiste schema, notifica conclusão."""
    logger.info("task_ingestion_start", job_id=job_id, filename=filename)
    return _run_async(_ingestion_async(self, job_id, file_path, filename, options or {}))


@celery_app.task(bind=True, name="app.workers.tasks.run_treatment", max_retries=2)
def run_treatment(self, job_id: str, parquet_path: str, config: dict | None = None) -> dict:
    logger.info("task_treatment_start", job_id=job_id)
    return _run_async(_treatment_async(self, job_id, parquet_path, config or {}))


@celery_app.task(bind=True, name="app.workers.tasks.run_pipeline", max_retries=2)
def run_pipeline(self, job_id: str, pipeline_id: str, parquet_path: str) -> dict:
    logger.info("task_pipeline_start", job_id=job_id, pipeline_id=pipeline_id)
    return _run_async(_pipeline_async(self, job_id, pipeline_id, parquet_path))


@celery_app.task(bind=True, name="app.workers.tasks.run_full_job", max_retries=2)
def run_full_job(self, job_id: str, file_path: str, filename: str, pipeline_id: str | None, options: dict | None = None) -> dict:
    """Full ETL: ingestion → treatment → pipeline em sequência."""
    logger.info("task_full_job_start", job_id=job_id)
    return _run_async(_full_job_async(self, job_id, file_path, filename, pipeline_id, options or {}))


# ──────────────────────────────────────────────────────────────────
# Implementações async
# ──────────────────────────────────────────────────────────────────

async def _ingestion_async(task, job_id: str, file_path: str, filename: str, options: dict) -> dict:
    from app.core.database import AsyncSessionLocal
    from app.models.job import Job, JobStatus
    from app.services.ingestion.reader import DataReader
    from app.services.ingestion.storage import StorageService
    from app.services.observability.metrics import ObservabilityService
    from sqlalchemy import select

    start = time.perf_counter()
    storage = StorageService()
    obs = ObservabilityService()

    async with AsyncSessionLocal() as db:
        job = (await db.execute(select(Job).where(Job.id == uuid.UUID(job_id)))).scalar_one()
        job.status = JobStatus.RUNNING
        job.celery_task_id = task.request.id
        await db.commit()

        try:
            raw_bytes = storage.download("dataflow-raw", file_path)
            reader = DataReader()
            df, schema = reader.read(raw_bytes, filename, options)

            parquet_path = storage.upload_parquet(df, uuid.UUID(job_id), stage="ingestion")

            job.status = JobStatus.SUCCESS
            job.total_rows = len(df)
            job.processed_file_path = parquet_path
            job.duration_seconds = time.perf_counter() - start
            job.result_summary = {"schema": schema, "parquet_path": parquet_path}
            await db.commit()

            obs.record_job_metrics({
                "job_id": job_id, "job_type": "ingestion", "status": "success",
                "total_rows": len(df), "duration_seconds": job.duration_seconds,
            })

            logger.info("task_ingestion_success", job_id=job_id, rows=len(df))
            return {"job_id": job_id, "rows": len(df), "parquet_path": parquet_path, "schema": schema}

        except Exception as e:
            job.status = JobStatus.FAILED
            job.error_message = str(e)
            await db.commit()
            logger.error("task_ingestion_failed", job_id=job_id, error=str(e))
            raise


async def _treatment_async(task, job_id: str, parquet_path: str, config: dict) -> dict:
    from app.core.database import AsyncSessionLocal
    from app.models.job import Job, JobStatus
    from app.services.ingestion.reader import SchemaInferrer
    from app.services.ingestion.storage import StorageService
    from app.services.treatment.treatment_service import TreatmentService
    from app.services.observability.metrics import ObservabilityService
    from sqlalchemy import select

    start = time.perf_counter()
    storage = StorageService()
    obs = ObservabilityService()

    async with AsyncSessionLocal() as db:
        job = (await db.execute(select(Job).where(Job.id == uuid.UUID(job_id)))).scalar_one()
        job.status = JobStatus.RUNNING
        await db.commit()

        try:
            df = storage.load_parquet(parquet_path)
            schema = SchemaInferrer.infer(df)

            service = TreatmentService(db)
            df_treated, report = await service.run(job, df, schema, config)

            treated_path = storage.upload_parquet(df_treated, uuid.UUID(job_id), stage="treatment")
            job.status = JobStatus.SUCCESS
            job.processed_file_path = treated_path
            job.duration_seconds = time.perf_counter() - start
            job.result_summary = {
                "quality_score": report.quality_score,
                "outliers_found": report.outliers_found,
                "nulls_found": report.nulls_found,
                "treated_path": treated_path,
            }
            await db.commit()

            obs.record_job_metrics({
                "job_id": job_id, "job_type": "treatment", "status": "success",
                "total_rows": report.total_rows, "quality_score": report.quality_score or 0.0,
                "outliers_found": report.outliers_found, "nulls_found": report.nulls_found,
                "duration_seconds": job.duration_seconds,
            })
            obs.record_column_quality(job_id, report.column_stats)

            logger.info("task_treatment_success", job_id=job_id, quality=report.quality_score)
            return {"job_id": job_id, "quality_score": report.quality_score, "treated_path": treated_path}

        except Exception as e:
            job.status = JobStatus.FAILED
            job.error_message = str(e)
            await db.commit()
            logger.error("task_treatment_failed", job_id=job_id, error=str(e))
            raise


async def _pipeline_async(task, job_id: str, pipeline_id: str, parquet_path: str) -> dict:
    from app.core.database import AsyncSessionLocal
    from app.models.job import Job, JobStatus
    from app.models.pipeline import Pipeline, PipelineRun
    from app.services.ingestion.storage import StorageService
    from app.services.pipeline.executor import PipelineExecutor
    from app.services.observability.metrics import ObservabilityService
    from sqlalchemy import select

    start = time.perf_counter()
    storage = StorageService()
    obs = ObservabilityService()

    async with AsyncSessionLocal() as db:
        job = (await db.execute(select(Job).where(Job.id == uuid.UUID(job_id)))).scalar_one()
        pipeline = (await db.execute(select(Pipeline).where(Pipeline.id == uuid.UUID(pipeline_id)))).scalar_one()
        job.status = JobStatus.RUNNING
        await db.commit()

        try:
            df = storage.load_parquet(parquet_path)
            executor = PipelineExecutor()
            result = executor.execute(df, pipeline.stages, pipeline_id)

            output_path = storage.upload_parquet(result.df_final, uuid.UUID(job_id), stage="pipeline_output")

            run = PipelineRun(
                pipeline_id=uuid.UUID(pipeline_id),
                job_id=uuid.UUID(job_id),
                status="success" if result.success else "failed",
                total_rows_input=result.total_rows_input,
                total_rows_output=result.total_rows_output,
                stage_diffs={d.stage_id: {
                    "name": d.stage_name,
                    "rows_before": d.rows_before,
                    "rows_after": d.rows_after,
                    "cols_added": d.columns_added,
                    "cols_removed": d.columns_removed,
                    "sample_changes": d.sample_changes,
                    "duration_ms": d.duration_ms,
                    "error": d.error,
                } for d in result.stage_diffs},
                schema_before=result.schema_before,
                schema_after=result.schema_after,
            )
            db.add(run)

            job.status = JobStatus.SUCCESS if result.success else JobStatus.FAILED
            job.processed_file_path = output_path
            job.duration_seconds = time.perf_counter() - start
            await db.commit()

            obs.record_pipeline_stage_metrics(result.run_id, pipeline_id, result.stage_diffs)

            logger.info("task_pipeline_success", job_id=job_id, stages=len(result.stage_diffs))
            return {"job_id": job_id, "run_id": result.run_id, "output_path": output_path, "success": result.success}

        except Exception as e:
            job.status = JobStatus.FAILED
            job.error_message = str(e)
            await db.commit()
            logger.error("task_pipeline_failed", job_id=job_id, error=str(e))
            raise


async def _full_job_async(task, job_id: str, file_path: str, filename: str, pipeline_id: str | None, options: dict) -> dict:
    """Orquestra ingestion + treatment + pipeline sequencialmente."""
    ing_result = await _ingestion_async(task, job_id, file_path, filename, options)
    treat_result = await _treatment_async(task, job_id, ing_result["parquet_path"], options.get("treatment", {}))

    if pipeline_id:
        pipe_result = await _pipeline_async(task, job_id, pipeline_id, treat_result["treated_path"])
        return {**ing_result, **treat_result, **pipe_result, "job_type": "full"}

    return {**ing_result, **treat_result, "job_type": "full"}
