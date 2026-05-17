from pydantic import BaseModel, Field
from datetime import datetime
from uuid import UUID
from app.models.job import JobStatus, JobType


class JobCreate(BaseModel):
    name: str
    job_type: JobType
    data_source_id: UUID | None = None
    pipeline_id: UUID | None = None
    config: dict = Field(default_factory=dict)


class JobResponse(BaseModel):
    id: UUID
    name: str
    job_type: JobType
    status: JobStatus
    data_source_id: UUID | None
    pipeline_id: UUID | None
    celery_task_id: str | None
    total_rows: int | None
    processed_rows: int | None
    error_rows: int | None
    duration_seconds: float | None
    result_summary: dict | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class JobStatusResponse(BaseModel):
    job_id: UUID
    status: JobStatus
    progress_pct: float | None = None
    message: str | None = None
