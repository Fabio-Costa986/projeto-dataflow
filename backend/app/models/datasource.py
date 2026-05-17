import uuid
import enum
from sqlalchemy import String, JSON, Enum, Boolean, Integer
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class DataSourceType(str, enum.Enum):
    CSV = "csv"
    EXCEL = "excel"
    XML = "xml"
    JSON = "json"
    PDF = "pdf"
    WORD = "word"
    REST_API = "rest_api"
    DATABASE = "database"
    CRM = "crm"
    ERP = "erp"
    FTP = "ftp"
    S3 = "s3"


class ConnectionStatus(str, enum.Enum):
    ACTIVE = "active"
    INACTIVE = "inactive"
    ERROR = "error"
    TESTING = "testing"


class DataSource(UUIDMixin, TimestampMixin, Base):
    __tablename__ = "data_sources"

    name: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str | None] = mapped_column(String(1000))
    source_type: Mapped[DataSourceType] = mapped_column(Enum(DataSourceType), nullable=False)
    status: Mapped[ConnectionStatus] = mapped_column(
        Enum(ConnectionStatus), default=ConnectionStatus.INACTIVE
    )

    # Configuração de conexão (criptografada em produção)
    connection_config: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)

    # Metadados do schema inferido
    inferred_schema: Mapped[dict | None] = mapped_column(JSON)
    total_rows: Mapped[int | None] = mapped_column(Integer)
    total_columns: Mapped[int | None] = mapped_column(Integer)

    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    owner: Mapped[str | None] = mapped_column(String(255))

    jobs: Mapped[list["Job"]] = relationship("Job", back_populates="data_source", lazy="selectin")  # type: ignore[name-defined]
