from pydantic import BaseModel, Field
from uuid import UUID
from datetime import datetime
from app.models.pipeline import StageType, PipelineStatus


class PipelineStageCreate(BaseModel):
    name: str
    stage_type: StageType
    order: int
    config: dict = Field(default_factory=dict)
    description: str | None = None
    is_enabled: bool = True


class PipelineCreate(BaseModel):
    name: str
    description: str | None = None
    target_warehouse: str | None = None
    target_schema: str | None = None
    target_table: str | None = None
    schedule_cron: str | None = None
    stages: list[PipelineStageCreate] = Field(default_factory=list)


class PipelineStageResponse(BaseModel):
    id: UUID
    name: str
    stage_type: StageType
    order: int
    config: dict
    description: str | None
    is_enabled: bool

    model_config = {"from_attributes": True}


class PipelineResponse(BaseModel):
    id: UUID
    name: str
    description: str | None
    status: PipelineStatus
    target_warehouse: str | None
    target_schema: str | None
    target_table: str | None
    schedule_cron: str | None
    is_scheduled: bool
    stages: list[PipelineStageResponse]
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class StageDiffResponse(BaseModel):
    stage_id: str
    stage_name: str
    stage_type: str
    rows_before: int
    rows_after: int
    columns_added: list[str]
    columns_removed: list[str]
    columns_type_changed: dict[str, list[str]]
    rows_removed: int
    rows_added: int
    hash_before: str
    hash_after: str
    sample_changes: list[dict]
    error: str | None
    duration_ms: float


class PipelineRunResponse(BaseModel):
    id: UUID
    pipeline_id: UUID
    status: str
    total_rows_input: int | None
    total_rows_output: int | None
    stage_diffs: dict | None
    schema_before: dict | None
    schema_after: dict | None
    created_at: datetime

    model_config = {"from_attributes": True}


class DDLResponse(BaseModel):
    table_name: str
    target: str
    ddl: str


class WarehouseExportRequest(BaseModel):
    job_id: UUID
    target: str  # postgres, clickhouse, bigquery, snowflake, parquet
    connection_config: dict
    table: str
