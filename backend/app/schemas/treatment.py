from pydantic import BaseModel
from uuid import UUID
from datetime import datetime
from app.models.treatment import SuggestionStatus


class OutlierRecordResponse(BaseModel):
    id: UUID
    column_name: str
    row_index: int
    original_value: str | None
    detection_method: str
    score: float | None
    is_corrected: bool
    corrected_value: str | None

    model_config = {"from_attributes": True}


class AISuggestionResponse(BaseModel):
    id: UUID
    suggestion_type: str
    column_name: str | None
    title: str
    description: str
    correction_code: str | None
    confidence: float | None
    status: SuggestionStatus
    rows_affected: int | None

    model_config = {"from_attributes": True}


class TreatmentReportResponse(BaseModel):
    id: UUID
    job_id: UUID
    total_rows: int
    total_columns: int
    outliers_found: int
    nulls_found: int
    duplicates_found: int
    quality_score: float | None
    column_stats: dict
    ai_analysis: str | None
    ai_model_used: str | None
    status: str
    outliers: list[OutlierRecordResponse]
    suggestions: list[AISuggestionResponse]
    created_at: datetime

    model_config = {"from_attributes": True}


class ComparisonResponse(BaseModel):
    """Comparação lado a lado: dados originais vs. tratados."""
    job_id: UUID
    original_sample: list[dict]
    treated_sample: list[dict]
    columns_changed: list[str]
    rows_removed: int
    rows_added: int
    null_reduction: dict[str, float]  # col -> % de nulos removidos
    type_changes: dict[str, dict]     # col -> {before, after}


class ApproveSuggestionRequest(BaseModel):
    suggestion_ids: list[UUID]
    apply_immediately: bool = False


class SuggestionApplyResult(BaseModel):
    suggestion_id: UUID
    status: str
    rows_affected: int | None
    error: str | None
