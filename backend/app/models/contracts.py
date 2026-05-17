"""
Modelos de persistência para Data Contracts e Schema Snapshots.
"""
import uuid
import enum
from sqlalchemy import String, JSON, Text, Integer, Float, Boolean, ForeignKey, Enum
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class ContractStatus(str, enum.Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    DEPRECATED = "deprecated"


class ViolationSeverity(str, enum.Enum):
    BLOCK = "block"
    WARN = "warn"
    FLAG = "flag"


class DataContract(UUIDMixin, TimestampMixin, Base):
    """
    Contrato de dados de um dataset.
    Define o schema esperado, políticas de evolução e thresholds de qualidade.
    Versionado — apenas um ACTIVE por dataset.
    """
    __tablename__ = "data_contracts"

    dataset: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    version: Mapped[str] = mapped_column(String(50), nullable=False)
    contract_hash: Mapped[str] = mapped_column(String(32), nullable=False)

    yaml_content: Mapped[str] = mapped_column(Text, nullable=False)
    contract_json: Mapped[dict] = mapped_column(JSON, nullable=False)

    status: Mapped[ContractStatus] = mapped_column(Enum(ContractStatus), default=ContractStatus.DRAFT)
    description: Mapped[str | None] = mapped_column(String(1000))
    owner: Mapped[str | None] = mapped_column(String(255))
    tags: Mapped[list[str]] = mapped_column(JSON, default=list)

    # PII — colunas marcadas como dados pessoais (LGPD)
    pii_columns: Mapped[list[str]] = mapped_column(JSON, default=list)

    times_validated: Mapped[int] = mapped_column(Integer, default=0)
    last_validation_passed: Mapped[bool | None] = mapped_column(Boolean)

    snapshots: Mapped[list["SchemaSnapshot"]] = relationship(
        "SchemaSnapshot", back_populates="contract", lazy="dynamic"
    )
    validations: Mapped[list["ContractValidation"]] = relationship(
        "ContractValidation", back_populates="contract", lazy="dynamic"
    )


class SchemaSnapshot(UUIDMixin, TimestampMixin, Base):
    """
    Fotografia do schema real de um dataset em um ponto no tempo.
    Criada automaticamente a cada ingestão.
    Compara-se com o snapshot anterior para detectar drift.
    """
    __tablename__ = "schema_snapshots"

    contract_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_contracts.id", ondelete="SET NULL")
    )
    dataset: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)

    # Schema capturado: {col_name: {dtype, nullable, null_pct, unique_count, min, max, mean, sample}}
    schema_json: Mapped[dict] = mapped_column(JSON, nullable=False)
    schema_hash: Mapped[str] = mapped_column(String(32), nullable=False)

    row_count: Mapped[int] = mapped_column(Integer, nullable=False)
    column_count: Mapped[int] = mapped_column(Integer, nullable=False)

    # Evolução em relação ao snapshot anterior
    previous_snapshot_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("schema_snapshots.id", ondelete="SET NULL")
    )
    evolution_diff: Mapped[dict | None] = mapped_column(JSON)   # {added, removed, type_changed, nullable_changed}
    has_breaking_changes: Mapped[bool] = mapped_column(Boolean, default=False)

    contract: Mapped["DataContract | None"] = relationship("DataContract", back_populates="snapshots")


class ContractValidation(UUIDMixin, TimestampMixin, Base):
    """
    Resultado de uma validação de contrato executada contra um job.
    Armazena todas as violações encontradas.
    """
    __tablename__ = "contract_validations"

    contract_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_contracts.id", ondelete="CASCADE"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    dataset: Mapped[str] = mapped_column(String(255), nullable=False)
    snapshot_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))

    passed: Mapped[bool] = mapped_column(Boolean, nullable=False)
    blocked: Mapped[bool] = mapped_column(Boolean, default=False)  # violação BLOCK encontrada

    # Métricas das 6 dimensões de qualidade
    completeness_pct: Mapped[float | None] = mapped_column(Float)
    validity_pct: Mapped[float | None] = mapped_column(Float)
    uniqueness_pct: Mapped[float | None] = mapped_column(Float)
    consistency_score: Mapped[float | None] = mapped_column(Float)
    timeliness_hours: Mapped[float | None] = mapped_column(Float)

    total_violations: Mapped[int] = mapped_column(Integer, default=0)
    block_violations: Mapped[int] = mapped_column(Integer, default=0)
    warn_violations: Mapped[int] = mapped_column(Integer, default=0)
    flag_violations: Mapped[int] = mapped_column(Integer, default=0)

    # Lista completa de violações
    violations: Mapped[list[dict]] = mapped_column(JSON, default=list)
    # [{column, rule, expected, actual, severity, rows_affected, message}]

    # Resumo de evolução de schema detectado nessa validação
    schema_evolution: Mapped[dict | None] = mapped_column(JSON)

    contract: Mapped["DataContract"] = relationship("DataContract", back_populates="validations")
