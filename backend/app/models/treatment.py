import uuid
import enum
from sqlalchemy import String, JSON, Enum, Text, Float, Integer, Boolean, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class OutlierMethod(str, enum.Enum):
    IQR = "iqr"
    ZSCORE = "zscore"
    ISOLATION_FOREST = "isolation_forest"
    AI = "ai"


class SuggestionStatus(str, enum.Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    APPLIED = "applied"


class TreatmentReport(UUIDMixin, TimestampMixin, Base):
    """Relatório completo de tratamento de dados de um job."""
    __tablename__ = "treatment_reports"

    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, unique=True
    )

    total_rows: Mapped[int] = mapped_column(Integer, nullable=False)
    total_columns: Mapped[int] = mapped_column(Integer, nullable=False)
    outliers_found: Mapped[int] = mapped_column(Integer, default=0)
    nulls_found: Mapped[int] = mapped_column(Integer, default=0)
    duplicates_found: Mapped[int] = mapped_column(Integer, default=0)
    type_errors_found: Mapped[int] = mapped_column(Integer, default=0)

    # Qualidade geral (0-100)
    quality_score: Mapped[float | None] = mapped_column(Float)

    # Análise por coluna: {col: {null_pct, unique_count, type, min, max, mean, std}}
    column_stats: Mapped[dict] = mapped_column(JSON, default=dict)

    # Análise de IA
    ai_analysis: Mapped[str | None] = mapped_column(Text)
    ai_model_used: Mapped[str | None] = mapped_column(String(100))

    status: Mapped[str] = mapped_column(String(50), default="completed")

    job: Mapped["Job"] = relationship("Job", back_populates="treatment_report")  # type: ignore[name-defined]
    outliers: Mapped[list["OutlierRecord"]] = relationship("OutlierRecord", back_populates="report", lazy="selectin")
    suggestions: Mapped[list["AISuggestion"]] = relationship("AISuggestion", back_populates="report", lazy="selectin")


class OutlierRecord(UUIDMixin, TimestampMixin, Base):
    """Registro individual de um outlier detectado."""
    __tablename__ = "outlier_records"

    report_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("treatment_reports.id", ondelete="CASCADE"), nullable=False
    )
    column_name: Mapped[str] = mapped_column(String(255), nullable=False)
    row_index: Mapped[int] = mapped_column(Integer, nullable=False)
    original_value: Mapped[str | None] = mapped_column(String(1000))
    detection_method: Mapped[OutlierMethod] = mapped_column(Enum(OutlierMethod), nullable=False)
    score: Mapped[float | None] = mapped_column(Float)  # z-score ou anomaly score
    is_corrected: Mapped[bool] = mapped_column(Boolean, default=False)
    corrected_value: Mapped[str | None] = mapped_column(String(1000))

    report: Mapped["TreatmentReport"] = relationship("TreatmentReport", back_populates="outliers")


class AISuggestion(UUIDMixin, TimestampMixin, Base):
    """Sugestão de correção gerada pela IA."""
    __tablename__ = "ai_suggestions"

    report_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("treatment_reports.id", ondelete="CASCADE"), nullable=False
    )
    suggestion_type: Mapped[str] = mapped_column(String(100), nullable=False)
    column_name: Mapped[str | None] = mapped_column(String(255))
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)

    # Código/SQL de correção sugerido
    correction_code: Mapped[str | None] = mapped_column(Text)
    correction_params: Mapped[dict | None] = mapped_column(JSON)

    confidence: Mapped[float | None] = mapped_column(Float)  # 0.0 - 1.0
    status: Mapped[SuggestionStatus] = mapped_column(Enum(SuggestionStatus), default=SuggestionStatus.PENDING)
    rows_affected: Mapped[int | None] = mapped_column(Integer)

    report: Mapped["TreatmentReport"] = relationship("TreatmentReport", back_populates="suggestions")
