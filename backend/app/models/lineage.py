import uuid
import enum
from sqlalchemy import String, JSON, Enum, Text, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class LineageNodeType(str, enum.Enum):
    SOURCE = "source"
    INGESTION = "ingestion"
    TREATMENT = "treatment"
    TRANSFORMATION = "transformation"
    WAREHOUSE = "warehouse"


class DataLineage(UUIDMixin, TimestampMixin, Base):
    """Rastreia a linhagem completa de um dado — de origem ao destino."""
    __tablename__ = "data_lineages"

    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False
    )
    data_hash: Mapped[str] = mapped_column(String(64), nullable=False)  # xxhash do dataset
    schema_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)

    job: Mapped["Job"] = relationship("Job", back_populates="lineage")  # type: ignore[name-defined]
    nodes: Mapped[list["LineageNode"]] = relationship(
        "LineageNode", back_populates="lineage", order_by="LineageNode.sequence", lazy="selectin"
    )


class LineageNode(UUIDMixin, TimestampMixin, Base):
    """Cada nó na cadeia de linhagem (uma etapa de transformação)."""
    __tablename__ = "lineage_nodes"

    lineage_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("data_lineages.id", ondelete="CASCADE"), nullable=False
    )
    node_type: Mapped[LineageNodeType] = mapped_column(Enum(LineageNodeType), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    sequence: Mapped[int] = mapped_column(nullable=False)

    # Hash do estado dos dados neste ponto
    data_hash: Mapped[str] = mapped_column(String(64), nullable=False)

    # Metadados do nó
    metadata: Mapped[dict] = mapped_column(JSON, default=dict)

    # Resumo das mudanças em relação ao nó anterior
    changes_summary: Mapped[dict | None] = mapped_column(JSON)

    lineage: Mapped["DataLineage"] = relationship("DataLineage", back_populates="nodes")
