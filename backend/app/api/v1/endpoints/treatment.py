"""
Endpoints de tratamento: relatório de qualidade, outliers, sugestões IA, comparação.
"""
import uuid
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from app.core.database import get_db
from app.core.logging import get_logger
from app.models.job import Job
from app.models.treatment import TreatmentReport, AISuggestion, SuggestionStatus
from app.schemas.treatment import (
    TreatmentReportResponse, ComparisonResponse,
    ApproveSuggestionRequest, SuggestionApplyResult,
)
from app.services.ingestion.storage import StorageService
from app.services.treatment.treatment_service import TreatmentService

router = APIRouter(prefix="/treatment", tags=["Treatment"])
logger = get_logger("api.treatment")
storage = StorageService()


@router.post("/run/{job_id}", response_model=TreatmentReportResponse, summary="Executa tratamento em um job já ingerido")
async def run_treatment(
    job_id: uuid.UUID,
    config: dict | None = None,
    db: AsyncSession = Depends(get_db),
):
    job = await _get_job(db, job_id)
    if not job.processed_file_path:
        raise HTTPException(400, "Job não possui dados ingeridos ainda")

    df = storage.load_parquet(job.processed_file_path)
    from app.services.ingestion.reader import SchemaInferrer
    schema = SchemaInferrer.infer(df)

    service = TreatmentService(db)
    _, report = await service.run(job, df, schema, config)

    return TreatmentReportResponse.model_validate(report)


@router.get("/report/{job_id}", response_model=TreatmentReportResponse, summary="Busca relatório de tratamento de um job")
async def get_report(job_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(TreatmentReport).where(TreatmentReport.job_id == job_id)
    )
    report = result.scalar_one_or_none()
    if not report:
        raise HTTPException(404, "Relatório não encontrado para este job")
    return TreatmentReportResponse.model_validate(report)


@router.get("/compare/{job_id}", response_model=ComparisonResponse, summary="Comparação lado a lado: original vs. tratado")
async def compare_datasets(job_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    job = await _get_job(db, job_id)

    if not job.raw_file_path or not job.processed_file_path:
        raise HTTPException(400, "Job não possui dados brutos e tratados para comparar")

    raw_bytes = storage.download(settings_raw_bucket(), job.raw_file_path)
    from app.services.ingestion.reader import DataReader
    reader = DataReader()
    filename = job.raw_file_path.split("/")[-1]
    df_original, _ = reader.read(raw_bytes, filename)
    df_treated = storage.load_parquet(job.processed_file_path)

    common_cols = [c for c in df_original.columns if c in df_treated.columns]
    changed_cols = [
        c for c in common_cols
        if str(df_original[c].dtype) != str(df_treated[c].dtype)
        or df_original[c].null_count() != df_treated[c].null_count()
    ]

    null_reduction = {
        col: round(
            (df_original[col].null_count() - df_treated[col].null_count()) / max(df_original[col].null_count(), 1) * 100, 1
        )
        for col in common_cols if df_original[col].null_count() > 0
    }

    type_changes = {
        col: {"before": str(df_original[col].dtype), "after": str(df_treated[col].dtype)}
        for col in common_cols
        if str(df_original[col].dtype) != str(df_treated[col].dtype)
    }

    return ComparisonResponse(
        job_id=job_id,
        original_sample=df_original.head(50).to_dicts(),
        treated_sample=df_treated.head(50).to_dicts(),
        columns_changed=changed_cols,
        rows_removed=max(0, len(df_original) - len(df_treated)),
        rows_added=max(0, len(df_treated) - len(df_original)),
        null_reduction=null_reduction,
        type_changes=type_changes,
    )


@router.post("/suggestions/approve", response_model=list[SuggestionApplyResult], summary="Aprova e opcionalmente aplica sugestões da IA")
async def approve_suggestions(
    payload: ApproveSuggestionRequest,
    db: AsyncSession = Depends(get_db),
):
    results: list[SuggestionApplyResult] = []
    for sug_id in payload.suggestion_ids:
        result_obj = await db.execute(select(AISuggestion).where(AISuggestion.id == sug_id))
        sug = result_obj.scalar_one_or_none()
        if not sug:
            results.append(SuggestionApplyResult(suggestion_id=sug_id, status="not_found", rows_affected=None, error="Sugestão não encontrada"))
            continue

        sug.status = SuggestionStatus.APPROVED

        if payload.apply_immediately and sug.correction_code:
            report = (await db.execute(
                select(TreatmentReport).where(TreatmentReport.id == sug.report_id)
            )).scalar_one()
            job = await _get_job(db, report.job_id)

            if job.processed_file_path:
                df = storage.load_parquet(job.processed_file_path)
                service = TreatmentService(db)
                try:
                    df_corrected = await service.apply_suggestion(sug, df)
                    storage.upload_parquet(df_corrected, job.id, stage="treatment")
                    results.append(SuggestionApplyResult(suggestion_id=sug_id, status="applied", rows_affected=sug.rows_affected, error=None))
                except Exception as e:
                    results.append(SuggestionApplyResult(suggestion_id=sug_id, status="error", rows_affected=None, error=str(e)))
                    continue
        else:
            results.append(SuggestionApplyResult(suggestion_id=sug_id, status="approved", rows_affected=sug.rows_affected, error=None))

    await db.commit()
    return results


@router.post("/suggestions/{suggestion_id}/reject", summary="Rejeita sugestão da IA")
async def reject_suggestion(suggestion_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(AISuggestion).where(AISuggestion.id == suggestion_id))
    sug = result.scalar_one_or_none()
    if not sug:
        raise HTTPException(404, "Sugestão não encontrada")
    sug.status = SuggestionStatus.REJECTED
    await db.commit()
    return {"status": "rejected", "suggestion_id": str(suggestion_id)}


async def _get_job(db: AsyncSession, job_id: uuid.UUID) -> Job:
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")
    return job


def settings_raw_bucket() -> str:
    from app.core.config import settings
    return settings.MINIO_BUCKET_RAW
