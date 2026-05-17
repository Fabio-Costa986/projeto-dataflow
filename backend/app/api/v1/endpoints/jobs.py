from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc

from app.core.database import get_db
from app.models.job import Job, JobStatus, JobType
from app.schemas.job import JobResponse, JobStatusResponse
from app.workers.celery_app import celery_app

router = APIRouter(prefix="/jobs", tags=["Jobs"])


@router.get("/", response_model=list[JobResponse], summary="Lista todos os jobs")
async def list_jobs(
    status: JobStatus | None = None,
    job_type: JobType | None = None,
    limit: int = Query(default=50, le=200),
    db: AsyncSession = Depends(get_db),
):
    q = select(Job).order_by(desc(Job.created_at)).limit(limit)
    if status:
        q = q.where(Job.status == status)
    if job_type:
        q = q.where(Job.job_type == job_type)
    result = await db.execute(q)
    return [JobResponse.model_validate(j) for j in result.scalars().all()]


@router.get("/{job_id}", response_model=JobResponse, summary="Detalhe de um job")
async def get_job(job_id: UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")
    return JobResponse.model_validate(job)


@router.get("/{job_id}/status", response_model=JobStatusResponse, summary="Status atual (inclui progresso Celery)")
async def job_status(job_id: UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")

    progress = None
    if job.celery_task_id:
        task_result = celery_app.AsyncResult(job.celery_task_id)
        if task_result.state == "PROGRESS":
            progress = task_result.info.get("percent")

    return JobStatusResponse(
        job_id=job.id,
        status=job.status,
        progress_pct=progress,
        message=job.error_message,
    )


@router.delete("/{job_id}", summary="Cancela job em execução")
async def cancel_job(job_id: UUID, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(404, "Job não encontrado")

    if job.celery_task_id:
        celery_app.control.revoke(job.celery_task_id, terminate=True)

    job.status = JobStatus.CANCELLED
    await db.commit()
    return {"status": "cancelled", "job_id": str(job_id)}
