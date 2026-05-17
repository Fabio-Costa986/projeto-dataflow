import uuid
import enum
from sqlalchemy import String, JSON, Enum, Text, Integer, Boolean, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class StageType(str, enum.Enum):
    FILTER = "filter"
    RENAME = "rename"
    CAST = "cast"           # conversão de tipo
    NORMALIZE = "normalize"
    AGGREGATE = "aggregate"
    JOIN = "join"
    DEDUPLICATE = "deduplicate"
    DERIVE = "derive"       # coluna derivada
    MASK = "mask"           # mascaramento PII
    CUSTOM_SQL = "custom_sql"
    AI_ENRICH = "ai_enrich" # enriquecimento via IA


class PipelineStatus(str, enum.Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    ARCHIVED = "archived"


class Pipeline(UUIDMixin, TimestampMixin, Base):
    __tablename__ = "pipelines"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    status: Mapped[PipelineStatus] = mapped_column(Enum(PipelineStatus), default=PipelineStatus.DRAFT)

    # Destino warehouse
    target_warehouse: Mapped[str | None] = mapped_column(String(100))  # snowflake, bigquery, redshift, postgres
    target_schema: Mapped[str | None] = mapped_column(String(255))
    target_table: Mapped[str | None] = mapped_column(String(255))

    # Configuração de agendamento (cron)
    schedule_cron: Mapped[str | None] = mapped_column(String(100))
    is_scheduled: Mapped[bool] = mapped_column(Boolean, default=False)

    stages: Mapped[list["PipelineStage"]] = relationship(
        "PipelineStage", back_populates="pipeline", order_by="PipelineStage.order", lazy="selectin"
    )
    runs: Mapped[list["PipelineRun"]] = relationship("PipelineRun", back_populates="pipeline")
    jobs: Mapped[list["Job"]] = relationship("Job", back_populates="pipeline")  # type: ignore[name-defined]


class PipelineStage(UUIDMixin, TimestampMixin, Base):
    __tablename__ = "pipeline_stages"

    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("pipelines.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    stage_type: Mapped[StageType] = mapped_column(Enum(StageType), nullable=False)
    order: Mapped[int] = mapped_column(Integer, nullable=False)
    config: Mapped[dict] = mapped_column(JSON, default=dict)
    description: Mapped[str | None] = mapped_column(Text)
    is_enabled: Mapped[bool] = mapped_column(Boolean, default=True)

    pipeline: Mapped["Pipeline"] = relationship("Pipeline", back_populates="stages")


class PipelineRun(UUIDMixin, TimestampMixin, Base):
    """Cada execução da pipeline — armazena o diff de cada estágio."""
    __tablename__ = "pipeline_runs"

    pipeline_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("pipelines.id", ondelete="CASCADE"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))

    status: Mapped[str] = mapped_column(String(50), default="running")
    total_rows_input: Mapped[int | None] = mapped_column(Integer)
    total_rows_output: Mapped[int | None] = mapped_column(Integer)

    # Diff por estágio: {stage_id: {rows_before, rows_after, changes_summary, sample_diff}}
    stage_diffs: Mapped[dict | None] = mapped_column(JSON)

    # Schema antes e depois de toda a pipeline
    schema_before: Mapped[dict | None] = mapped_column(JSON)
    schema_after: Mapped[dict | None] = mapped_column(JSON)

    pipeline: Mapped["Pipeline"] = relationship("Pipeline", back_populates="runs")
