"""
Schema Pydantic para arquivos .workflow.yml
Define um pipeline de qualidade de dados com stages, gateways e human tasks.

Analogia: é um Camunda BPMN simplificado para dados.

Estágios disponíveis:
  ingest       — lê dados de uma fonte
  validate     — valida contra um Data Contract
  rules        — aplica Rules Engine
  ai_analysis  — análise de IA + sugestões
  gateway      — bifurcação condicional (if/else por expressão)
  human_task   — pausa para aprovação humana
  export       — exporta para destino (silver/gold/warehouse)
  notify       — notificação (webhook/email/log)
  archive      — arquiva job em estado final (failed/rejected)
"""
from __future__ import annotations
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field, model_validator


class StageType(str, Enum):
    INGEST = "ingest"
    VALIDATE = "validate"
    RULES = "rules"
    AI_ANALYSIS = "ai_analysis"
    GATEWAY = "gateway"
    HUMAN_TASK = "human_task"
    EXPORT = "export"
    NOTIFY = "notify"
    ARCHIVE = "archive"


class RetryPolicy(BaseModel):
    max_attempts: int = 3
    backoff_seconds: int = 60


class StageDefinition(BaseModel):
    name: str
    type: StageType
    description: str | None = None

    # Roteamento
    next: str | None = None           # nome do próximo stage (se não gateway)
    on_failure: str | None = None     # stage a executar em caso de erro

    # Retry
    retry: RetryPolicy | None = None

    # ── ingest ──────────────────────────────────────────────────
    source_type: Literal["file", "api", "database", "crm"] | None = None

    # ── validate ────────────────────────────────────────────────
    contract: str | None = None       # dataset do contrato (usa ACTIVE)
    on_block: str | None = None       # stage ao encontrar violação BLOCK

    # ── rules ───────────────────────────────────────────────────
    dataset: str | None = None        # para lookup de rules ACTIVE
    rules_id: str | None = None       # ID específico das rules

    # ── ai_analysis ─────────────────────────────────────────────
    confidence_threshold: float = 0.80       # abaixo disso → fila humana
    auto_apply_threshold: float = 0.95       # acima disso → aplica automático
    max_ai_suggestions: int = 20

    # ── gateway ─────────────────────────────────────────────────
    # Expressão Python avaliada com contexto de execução
    # Ex: "quality_score >= 80 and not has_block_violations"
    condition: str | None = None
    on_true: str | None = None
    on_false: str | None = None

    # ── human_task ──────────────────────────────────────────────
    title: str | None = None
    assignee_role: str | None = None          # papel que pode aprovar
    timeout_hours: int = 24
    on_approve: str | None = None
    on_reject: str | None = None
    on_timeout: str | None = None

    # ── export ──────────────────────────────────────────────────
    destination: Literal["silver", "gold", "warehouse", "parquet"] | None = None
    table: str | None = None                  # nome da tabela no warehouse
    warehouse_type: Literal["postgresql", "clickhouse", "bigquery", "snowflake"] | None = None

    # ── notify ──────────────────────────────────────────────────
    channel: Literal["webhook", "email", "log"] | None = None
    webhook_url: str | None = None
    email_to: str | None = None
    message: str | None = None               # suporta {placeholders}

    # ── archive ─────────────────────────────────────────────────
    archive_reason: str | None = None

    # Extra livre (para stages customizados futuros)
    config: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_stage(self) -> "StageDefinition":
        if self.type == StageType.GATEWAY and not self.condition:
            raise ValueError(f"Stage '{self.name}' do tipo gateway requer 'condition'")
        if self.type == StageType.GATEWAY and not (self.on_true or self.on_false):
            raise ValueError(f"Stage '{self.name}' gateway requer 'on_true' ou 'on_false'")
        if self.type == StageType.HUMAN_TASK and not self.title:
            raise ValueError(f"Stage '{self.name}' human_task requer 'title'")
        return self


class NotificationConfig(BaseModel):
    """Configuração de notificação global do workflow."""
    channel: Literal["webhook", "email", "log"] = "log"
    webhook_url: str | None = None
    email_to: str | None = None


class WorkflowDefinition(BaseModel):
    """Estrutura completa de um arquivo .workflow.yml"""

    workflow: str = Field(..., description="Identificador único do workflow")
    version: str = "1.0.0"
    description: str | None = None
    owner: str | None = None
    tags: list[str] = Field(default_factory=list)

    # Dataset padrão (pode ser sobrescrito por stage)
    dataset: str | None = None

    # Tempo máximo total de execução antes de timeout
    timeout_hours: int = 72

    # Notificação global em caso de falha
    on_failure: str | None = None            # nome de stage de fallback
    notifications: NotificationConfig = Field(default_factory=NotificationConfig)

    # Lista de stages em ordem de definição (grafo dirigido)
    stages: list[StageDefinition] = Field(..., min_length=1)

    @model_validator(mode="after")
    def validate_stage_graph(self) -> "WorkflowDefinition":
        names = {s.name for s in self.stages}
        for stage in self.stages:
            refs = [stage.next, stage.on_failure, stage.on_block,
                    stage.on_true, stage.on_false,
                    stage.on_approve, stage.on_reject, stage.on_timeout]
            for ref in refs:
                if ref and ref not in names:
                    raise ValueError(
                        f"Stage '{stage.name}' referencia '{ref}' que não existe no workflow"
                    )
        return self

    def get_stage(self, name: str) -> StageDefinition | None:
        return next((s for s in self.stages if s.name == name), None)

    def entry_stage(self) -> StageDefinition:
        return self.stages[0]
