from pydantic import BaseModel, Field, HttpUrl
from uuid import UUID
from app.models.datasource import DataSourceType


class FileIngestionRequest(BaseModel):
    name: str
    options: dict = Field(default_factory=dict)
    enable_treatment: bool = True
    pipeline_id: UUID | None = None


class APIIngestionRequest(BaseModel):
    name: str
    base_url: str
    endpoint: str
    headers: dict = Field(default_factory=dict)
    params: dict = Field(default_factory=dict)
    auth: dict | None = None
    data_path: str | None = None
    pagination: dict | None = None
    enable_treatment: bool = True
    pipeline_id: UUID | None = None


class DatabaseIngestionRequest(BaseModel):
    name: str
    connection_string: str
    query: str = ""
    table: str | None = None
    enable_treatment: bool = True
    pipeline_id: UUID | None = None


class CRMIngestionRequest(BaseModel):
    name: str
    provider: str  # salesforce, hubspot, pipedrive
    credentials: dict
    entity: str = "contacts"
    enable_treatment: bool = True


class DataSourceCreate(BaseModel):
    name: str
    description: str | None = None
    source_type: DataSourceType
    connection_config: dict = Field(default_factory=dict)
    owner: str | None = None


class DataSourceResponse(BaseModel):
    id: UUID
    name: str
    source_type: DataSourceType
    status: str
    total_rows: int | None
    total_columns: int | None
    inferred_schema: dict | None
    owner: str | None

    model_config = {"from_attributes": True}


class IngestionPreviewResponse(BaseModel):
    job_id: UUID
    filename: str
    rows: int
    columns: int
    schema: dict
    preview: list[dict]
    file_path: str
    contract_validation: dict | None = None
