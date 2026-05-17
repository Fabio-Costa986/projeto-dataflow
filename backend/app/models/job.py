import uuid
import enum
from sqlalchemy import String, JSON, Enum, Text, Float, Integer, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class JobStatus(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    AWAITING_APPROVAL = "awaiting_approval"  # aguardando aprovação de correções IA


class JobType(str, enum.Enum):
    INGESTION = "ingestion"
    TREATMENT = "treatment"
    PIPELINE = "pipeline"
    EXPORT = "export"
    FULL = "full"  # ingestion + treatment + pipeline


class Job(UUIDMixin, TimestampMixin, Base):
    __tablename__ = "jobs"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    job_type: Mapped[JobType] = mapped_column(Enum(JobType), nullable=False)
    status: Mapped[JobStatus] = mapped_column(Enum(JobStatus), default=JobStatus.PENDING)

    data_source_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_sources.id", ondelete="SET NULL")
    )
    pipeline_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("pipelines.id", ondelete="SET NULL")
    )

    # Celery task ID para rastreamento
    celery_task_id: Mapped[str | None] = mapped_column(String(255))

    # Localização do arquivo no MinIO
    raw_file_path: Mapped[str | None] = mapped_column(String(1000))
    processed_file_path: Mapped[str | None] = mapped_column(String(1000))

    # Métricas do job
    total_rows: Mapped[int | None] = mapped_column(Integer)
    processed_rows: Mapped[int | None] = mapped_column(Integer)
    error_rows: Mapped[int | None] = mapped_column(Integer)
    duration_seconds: Mapped[float | None] = mapped_column(Float)

    # Configuração e resultado
    config: Mapped[dict] = mapped_column(JSON, default=dict)
    result_summary: Mapped[dict | None] = mapped_column(JSON)
    error_message: Mapped[str | None] = mapped_column(Text)

    # Logs estruturados do job
    logs: Mapped[list[dict] | None] = mapped_column(JSON)

    data_source: Mapped["DataSource | None"] = relationship("DataSource", back_populates="jobs")  # type: ignore[name-defined]
    pipeline: Mapped["Pipeline | None"] = relationship("Pipeline", back_populates="jobs")  # type: ignore[name-defined]
    lineage: Mapped[list["DataLineage"]] = relationship("DataLineage", back_populates="job", lazy="selectin")  # type: ignore[name-defined]
    treatment_report: Mapped["TreatmentReport | None"] = relationship("TreatmentReport", back_populates="job", uselist=False)  # type: ignore[name-defined]
