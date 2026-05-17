"""
Modelo de persistência do Rules Engine.
Armazena versões de rules, histórico de aplicações e relatórios.
"""
import uuid
import enum
from sqlalchemy import String, JSON, Text, Integer, Float, Boolean, ForeignKey, Enum
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class RulesStatus(str, enum.Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    DEPRECATED = "deprecated"


class RulesRegistry(UUIDMixin, TimestampMixin, Base):
    """
    Catálogo de rules versionadas.
    Cada dataset pode ter múltiplas versões; apenas uma é ACTIVE por vez.
    """
    __tablename__ = "rules_registry"

    dataset: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    version: Mapped[str] = mapped_column(String(50), nullable=False)
    rules_hash: Mapped[str] = mapped_column(String(32), nullable=False)  # SHA-256 curto

    # Conteúdo YAML original (versionável, pode ser comparado via diff)
    yaml_content: Mapped[str] = mapped_column(Text, nullable=False)

    # Parsed como JSON para consultas
    rules_json: Mapped[dict] = mapped_column(JSON, nullable=False)

    status: Mapped[RulesStatus] = mapped_column(Enum(RulesStatus), default=RulesStatus.DRAFT)
    description: Mapped[str | None] = mapped_column(String(1000))
    owner: Mapped[str | None] = mapped_column(String(255))
    tags: Mapped[list[str]] = mapped_column(JSON, default=list)

    # Metadados de uso
    times_applied: Mapped[int] = mapped_column(Integer, default=0)
    last_quality_score: Mapped[float | None] = mapped_column(Float)

    # Herança
    extends_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("rules_registry.id", ondelete="SET NULL")
    )

    applications: Mapped[list["RulesApplication"]] = relationship(
        "RulesApplication", back_populates="rules", lazy="dynamic"
    )


class RulesApplication(UUIDMixin, TimestampMixin, Base):
    """
    Registro de cada vez que um rules foi aplicado a um job.
    Armazena o relatório completo (diff de cada regra).
    """
    __tablename__ = "rules_applications"

    rules_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("rules_registry.id", ondelete="CASCADE"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    dataset: Mapped[str] = mapped_column(String(255), nullable=False)

    rows_input: Mapped[int] = mapped_column(Integer, nullable=False)
    rows_output: Mapped[int] = mapped_column(Integer, nullable=False)
    quality_score_before: Mapped[float] = mapped_column(Float, nullable=False)
    quality_score_after: Mapped[float] = mapped_column(Float, nullable=False)

    changes_count: Mapped[int] = mapped_column(Integer, default=0)
    alerts_fired: Mapped[int] = mapped_column(Integer, default=0)
    duration_ms: Mapped[float | None] = mapped_column(Float)

    # Relatório completo serializado
    report_json: Mapped[dict] = mapped_column(JSON, nullable=False)

    # Diff por regra: [{rule_type, column, rows_affected, description}]
    changes_summary: Mapped[list[dict]] = mapped_column(JSON, default=list)

    success: Mapped[bool] = mapped_column(Boolean, default=True)
    error_message: Mapped[str | None] = mapped_column(Text)

    rules: Mapped["RulesRegistry"] = relationship("RulesRegistry", back_populates="applications")
