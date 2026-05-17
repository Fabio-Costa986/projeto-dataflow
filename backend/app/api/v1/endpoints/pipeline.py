"""
Endpoints de pipeline: CRUD, execução, diff por estágio, exportação para warehouse.
"""
import uuid
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.database import get_db
from app.core.logging import get_logger
from app.models.pipeline import Pipeline, PipelineStage, PipelineRun, PipelineStatus
from app.schemas.pipeline import (
    PipelineCreate, PipelineResponse, PipelineRunResponse,
    DDLResponse, WarehouseExportRequest,
)
from app.services.ingestion.storage import StorageService
from app.services.pipeline.executor import PipelineExecutor
from app.services.pipeline.warehouse_exporter import WarehouseExporter

router = APIRouter(prefix="/pipelines", tags=["Pipeline"])
logger = get_logger("api.pipeline")
storage = StorageService()


@router.post("/", response_model=PipelineResponse, summary="Cria nova pipeline")
async def create_pipeline(payload: PipelineCreate, db: AsyncSession = Depends(get_db)):
    pipeline = Pipeline(
        name=payload.name,
        description=payload.description,
        target_warehouse=payload.target_warehouse,
        target_schema=payload.target_schema,
        target_table=payload.target_table,
        schedule_cron=payload.schedule_cron,
    )
    db.add(pipeline)
    await db.flush()

    for stage_data in payload.stages:
        stage = PipelineStage(pipeline_id=pipeline.id, **stage_data.model_dump())
        db.add(stage)

    await db.commit()
    await db.refresh(pipeline)
    return PipelineResponse.model_validate(pipeline)


@router.get("/", response_model=list[PipelineResponse], summary="Lista pipelines")
async def list_pipelines(db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Pipeline).where(Pipeline.status != PipelineStatus.ARCHIVED))
    return [PipelineResponse.model_validate(p) for p in result.scalars().all()]


@router.get("/{pipeline_id}", response_model=PipelineResponse, summary="Detalhe da pipeline")
async def get_pipeline(pipeline_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    pipeline = await _get_pipeline(db, pipeline_id)
    return PipelineResponse.model_validate(pipeline)


@router.put("/{pipeline_id}", response_model=PipelineResponse, summary="Atualiza pipeline")
async def update_pipeline(pipeline_id: uuid.UUID, payload: PipelineCreate, db: AsyncSession = Depends(get_db)):
    pipeline = await _get_pipeline(db, pipeline_id)
    for field, value in payload.model_dump(exclude={"stages"}).items():
        setattr(pipeline, field, value)

    # Reconstroi estágios
    for stage in pipeline.stages:
        await db.delete(stage)
    await db.flush()

    for stage_data in payload.stages:
        db.add(PipelineStage(pipeline_id=pipeline.id, **stage_data.model_dump()))

    await db.commit()
    await db.refresh(pipeline)
    return PipelineResponse.model_validate(pipeline)


@router.post("/{pipeline_id}/execute/{job_id}", response_model=PipelineRunResponse, summary="Executa pipeline em dados de um job")
async def execute_pipeline(
    pipeline_id: uuid.UUID,
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
):
    pipeline = await _get_pipeline(db, pipeline_id)

    from app.models.job import Job
    job_result = await db.execute(select(Job).where(Job.id == job_id))
    job = job_result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")
    if not job.processed_file_path:
        raise HTTPException(400, "Job não possui dados processados para aplicar a pipeline")

    df = storage.load_parquet(job.processed_file_path)
    executor = PipelineExecutor()
    result = executor.execute(df, pipeline.stages, str(pipeline_id))

    output_path = storage.upload_parquet(result.df_final, job.id, stage="pipeline_output")

    run = PipelineRun(
        pipeline_id=pipeline_id,
        job_id=job_id,
        status="success" if result.success else "failed",
        total_rows_input=result.total_rows_input,
        total_rows_output=result.total_rows_output,
        stage_diffs={d.stage_id: {
            "name": d.stage_name,
            "type": d.stage_type,
            "rows_before": d.rows_before,
            "rows_after": d.rows_after,
            "cols_added": d.columns_added,
            "cols_removed": d.columns_removed,
            "types_changed": {k: list(v) for k, v in d.columns_type_changed.items()},
            "sample_changes": d.sample_changes,
            "duration_ms": d.duration_ms,
            "error": d.error,
        } for d in result.stage_diffs},
        schema_before=result.schema_before,
        schema_after=result.schema_after,
    )
    db.add(run)
    await db.commit()
    await db.refresh(run)

    logger.info("pipeline_executed", pipeline_id=str(pipeline_id), job_id=str(job_id), stages=len(result.stage_diffs))
    return PipelineRunResponse.model_validate(run)


@router.get("/{pipeline_id}/runs", response_model=list[PipelineRunResponse], summary="Histórico de execuções")
async def list_runs(pipeline_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(PipelineRun).where(PipelineRun.pipeline_id == pipeline_id).order_by(PipelineRun.created_at.desc()).limit(50)
    )
    return [PipelineRunResponse.model_validate(r) for r in result.scalars().all()]


@router.get("/{pipeline_id}/runs/{run_id}/diff", summary="Diff detalhado por estágio de uma execução")
async def get_run_diff(pipeline_id: uuid.UUID, run_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(PipelineRun).where(PipelineRun.id == run_id))
    run = result.scalar_one_or_none()
    if not run:
        raise HTTPException(404, "Execução não encontrada")
    return {
        "run_id": str(run_id),
        "pipeline_id": str(pipeline_id),
        "rows_in": run.total_rows_input,
        "rows_out": run.total_rows_output,
        "stage_diffs": run.stage_diffs,
        "schema_before": run.schema_before,
        "schema_after": run.schema_after,
    }


@router.post("/{pipeline_id}/generate-ddl", response_model=DDLResponse, summary="Gera DDL para warehouse destino")
async def generate_ddl(
    pipeline_id: uuid.UUID,
    job_id: uuid.UUID,
    target: str = "postgres",
    db: AsyncSession = Depends(get_db),
):
    pipeline = await _get_pipeline(db, pipeline_id)
    from app.models.job import Job
    job_result = await db.execute(select(Job).where(Job.id == job_id))
    job = job_result.scalar_one_or_none()
    if not job or not job.processed_file_path:
        raise HTTPException(400, "Job sem dados processados")

    df = storage.load_parquet(job.processed_file_path)
    exporter = WarehouseExporter()
    table_name = pipeline.target_table or pipeline.name.lower().replace(" ", "_")
    ddl = exporter.generate_ddl(df, table_name, target)

    return DDLResponse(table_name=table_name, target=target, ddl=ddl)


@router.post("/export", summary="Exporta dados para warehouse")
async def export_to_warehouse(payload: WarehouseExportRequest, db: AsyncSession = Depends(get_db)):
    from app.models.job import Job
    job_result = await db.execute(select(Job).where(Job.id == payload.job_id))
    job = job_result.scalar_one_or_none()
    if not job or not job.processed_file_path:
        raise HTTPException(400, "Job sem dados processados")

    df = storage.load_parquet(job.processed_file_path)
    exporter = WarehouseExporter()
    config = {**payload.connection_config, "target": payload.target, "table": payload.table}
    result = exporter.export(df, config)

    return {"status": "success", **result}


async def _get_pipeline(db: AsyncSession, pipeline_id: uuid.UUID) -> Pipeline:
    result = await db.execute(select(Pipeline).where(Pipeline.id == pipeline_id))
    pipeline = result.scalar_one_or_none()
    if not pipeline:
        raise HTTPException(404, "Pipeline não encontrada")
    return pipeline
