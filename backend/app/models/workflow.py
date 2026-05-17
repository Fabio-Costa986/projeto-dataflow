"""
Modelos de persistência para o Workflow Engine.
"""
import uuid
import enum
from sqlalchemy import String, JSON, Text, Integer, Float, Boolean, ForeignKey, Enum
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.dialects.postgresql import UUID
from app.core.database import Base
from .base import UUIDMixin, TimestampMixin


class WorkflowStatus(str, enum.Enum):
    DRAFT = "draft"
    ACTIVE = "active"
    DEPRECATED = "deprecated"


class RunStatus(str, enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    AWAITING_HUMAN = "awaiting_human"   # pausado em human_task
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


class TaskStatus(str, enum.Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    ESCALATED = "escalated"
    TIMED_OUT = "timed_out"


class WorkflowDefinitionModel(UUIDMixin, TimestampMixin, Base):
    """
    Definição versionada de um workflow (.workflow.yml).
    Apenas um ACTIVE por nome de workflow.
    """
    __tablename__ = "workflow_definitions"

    name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)
    version: Mapped[str] = mapped_column(String(50), nullable=False)
    workflow_hash: Mapped[str] = mapped_column(String(32), nullable=False)

    yaml_content: Mapped[str] = mapped_column(Text, nullable=False)
    workflow_json: Mapped[dict] = mapped_column(JSON, nullable=False)

    status: Mapped[WorkflowStatus] = mapped_column(Enum(WorkflowStatus), default=WorkflowStatus.DRAFT)
    description: Mapped[str | None] = mapped_column(String(1000))
    owner: Mapped[str | None] = mapped_column(String(255))
    tags: Mapped[list[str]] = mapped_column(JSON, default=list)

    times_executed: Mapped[int] = mapped_column(Integer, default=0)
    last_success_rate: Mapped[float | None] = mapped_column(Float)  # % de runs com sucesso

    runs: Mapped[list["WorkflowRun"]] = relationship("WorkflowRun", back_populates="workflow", lazy="dynamic")


class WorkflowRun(UUIDMixin, TimestampMixin, Base):
    """
    Instância de execução de um workflow para um job específico.
    Equivale a uma Process Instance do Camunda.
    """
    __tablename__ = "workflow_runs"

    workflow_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workflow_definitions.id", ondelete="RESTRICT"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    dataset: Mapped[str | None] = mapped_column(String(255))

    status: Mapped[RunStatus] = mapped_column(Enum(RunStatus), default=RunStatus.PENDING, index=True)
    current_stage: Mapped[str | None] = mapped_column(String(255))  # nome do stage atual

    # Contexto de execução compartilhado entre stages
    # Contém: quality_score, block_violations, row_count, ai_suggestions_pending, etc.
    execution_context: Mapped[dict] = mapped_column(JSON, default=dict)

    # Resultado final
    total_rows_input: Mapped[int | None] = mapped_column(Integer)
    total_rows_output: Mapped[int | None] = mapped_column(Integer)
    quality_score_final: Mapped[float | None] = mapped_column(Float)
    error_message: Mapped[str | None] = mapped_column(Text)

    # Tempos
    started_at: Mapped[str | None] = mapped_column(String(50))    # ISO timestamp
    finished_at: Mapped[str | None] = mapped_column(String(50))
    duration_seconds: Mapped[float | None] = mapped_column(Float)

    workflow: Mapped["WorkflowDefinitionModel"] = relationship("WorkflowDefinitionModel", back_populates="runs")
    stage_runs: Mapped[list["WorkflowStageRun"]] = relationship(
        "WorkflowStageRun", back_populates="run", order_by="WorkflowStageRun.created_at"
    )
    human_tasks: Mapped[list["HumanTask"]] = relationship("HumanTask", back_populates="run")


class WorkflowStageRun(UUIDMixin, TimestampMixin, Base):
    """
    Execução de um estágio dentro de um WorkflowRun.
    Registra o que aconteceu em cada step.
    """
    __tablename__ = "workflow_stage_runs"

    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workflow_runs.id", ondelete="CASCADE"), nullable=False
    )
    stage_name: Mapped[str] = mapped_column(String(255), nullable=False)
    stage_type: Mapped[str] = mapped_column(String(50), nullable=False)

    status: Mapped[RunStatus] = mapped_column(Enum(RunStatus), default=RunStatus.PENDING)
    attempt: Mapped[int] = mapped_column(Integer, default=1)

    # O que o stage produziu / decidiu
    output: Mapped[dict] = mapped_column(JSON, default=dict)
    # Para gateway: {"condition": "...", "result": True, "next": "stage_name"}
    # Para human_task: {"task_id": "...", "decision": "approved"}
    # Para validate: {"violations": [...], "quality_score": 87.5}

    # Roteamento decidido
    next_stage: Mapped[str | None] = mapped_column(String(255))

    duration_ms: Mapped[float | None] = mapped_column(Float)
    error_message: Mapped[str | None] = mapped_column(Text)

    run: Mapped["WorkflowRun"] = relationship("WorkflowRun", back_populates="stage_runs")


class HumanTask(UUIDMixin, TimestampMixin, Base):
    """
    Tarefa pendente de aprovação humana dentro de um workflow.
    Aparece na fila de revisão do usuário.
    Bloqueia o WorkflowRun até decisão ou timeout.
    """
    __tablename__ = "human_tasks"

    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workflow_runs.id", ondelete="CASCADE"), nullable=False
    )
    stage_run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("workflow_stage_runs.id", ondelete="CASCADE"), nullable=False
    )
    job_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    dataset: Mapped[str | None] = mapped_column(String(255))

    title: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    assignee_role: Mapped[str | None] = mapped_column(String(100))

    status: Mapped[TaskStatus] = mapped_column(Enum(TaskStatus), default=TaskStatus.PENDING, index=True)

    # Prazo de resolução
    timeout_hours: Mapped[int] = mapped_column(Integer, default=24)
    due_at: Mapped[str | None] = mapped_column(String(50))   # ISO timestamp calculado na criação

    # Contexto para o revisor tomar decisão
    review_context: Mapped[dict] = mapped_column(JSON, default=dict)
    # Ex: {"quality_score": 72, "violations": [...], "ai_suggestions": [...], "sample_data": [...]}

    # Decisão
    decided_by: Mapped[str | None] = mapped_column(String(255))  # user/email
    decided_at: Mapped[str | None] = mapped_column(String(50))
    decision_notes: Mapped[str | None] = mapped_column(Text)

    run: Mapped["WorkflowRun"] = relationship("WorkflowRun", back_populates="human_tasks")
