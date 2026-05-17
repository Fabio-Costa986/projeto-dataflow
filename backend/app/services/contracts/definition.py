"""
Schema Pydantic para arquivos .contract.yml
Define o que o dataset DEVE ser: colunas obrigatórias, tipos, constraints,
e a política de evolução de schema entre ingestões.
"""
from __future__ import annotations
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator


class ViolationAction(str, Enum):
    BLOCK = "block"   # bloqueia a ingestão
    WARN = "warn"     # deixa passar, gera warning
    FLAG = "flag"     # marca o job como suspeito, não bloqueia


class ColumnPresence(str, Enum):
    REQUIRED = "required"   # deve existir
    EXPECTED = "expected"   # esperado, mas ausência só gera warning
    OPTIONAL = "optional"   # pode ou não existir


# ──────────────────────────────────────────────────────────────────
# Definição de coluna no contrato
# ──────────────────────────────────────────────────────────────────

class ColumnContract(BaseModel):
    type: Literal["str", "int", "float", "bool", "date", "datetime", "decimal"] | None = None
    presence: ColumnPresence = ColumnPresence.REQUIRED

    # Qualidade
    nullable: bool = True
    unique: bool = False

    # Numérico
    min: float | None = None
    max: float | None = None

    # String
    min_length: int | None = None
    max_length: int | None = None
    regex: str | None = None
    allowed_values: list[Any] | None = None

    # Thresholds de qualidade
    max_null_pct: float | None = None    # 0-100 — ex: 5.0 = máx 5% de nulos
    min_unique_count: int | None = None  # mínimo de valores distintos

    # Descrição e linhagem
    description: str | None = None
    pii: bool = False                    # marca como dado pessoal (LGPD)
    tags: list[str] = Field(default_factory=list)


# ──────────────────────────────────────────────────────────────────
# Política de evolução de schema
# ──────────────────────────────────────────────────────────────────

class EvolutionPolicy(BaseModel):
    """
    Define o que acontece quando o schema muda entre ingestões.
    """
    allow_new_columns: bool = True          # nova coluna aparece no arquivo
    allow_removed_columns: bool = False     # coluna desaparece do arquivo
    allow_type_changes: bool = False        # tipo da coluna muda (int → str)
    allow_nullable_changes: bool = True     # coluna muda de not-null para nullable
    allow_row_count_drop: bool = True       # volume cai entre ingestões
    row_count_drop_threshold_pct: float = 50.0  # % máximo de queda sem alerta

    on_new_column: ViolationAction = ViolationAction.WARN
    on_removed_column: ViolationAction = ViolationAction.BLOCK
    on_type_change: ViolationAction = ViolationAction.BLOCK
    on_nullable_change: ViolationAction = ViolationAction.WARN
    on_row_count_drop: ViolationAction = ViolationAction.WARN


# ──────────────────────────────────────────────────────────────────
# Métricas de qualidade mínimas esperadas
# ──────────────────────────────────────────────────────────────────

class QualityThresholds(BaseModel):
    """As 6 dimensões de qualidade — limites mínimos aceitos."""
    min_completeness_pct: float = 80.0    # % de células preenchidas
    min_validity_pct: float = 95.0        # % que passa as regras
    max_duplicate_pct: float = 5.0        # % máximo de linhas duplicadas
    min_row_count: int = 1                # volume mínimo absoluto
    max_null_pct: float = 20.0            # % global de nulos

    # Timeliness — só avaliado se o dataset tiver coluna de data
    timeliness_column: str | None = None  # coluna de referência de data
    max_data_age_hours: int | None = None # máx horas de atraso


# ──────────────────────────────────────────────────────────────────
# Raiz do arquivo .contract.yml
# ──────────────────────────────────────────────────────────────────

class ContractDefinition(BaseModel):
    """Estrutura completa de um arquivo .contract.yml"""

    version: str = "1.0"
    dataset: str = Field(..., description="Identificador único do dataset")
    description: str | None = None
    owner: str | None = None
    tags: list[str] = Field(default_factory=list)

    # Ação padrão para qualquer violação não especificada
    on_violation: ViolationAction = ViolationAction.WARN

    # Schema esperado
    columns: dict[str, ColumnContract] = Field(default_factory=dict)

    # Política de evolução
    evolution: EvolutionPolicy = Field(default_factory=EvolutionPolicy)

    # Thresholds de qualidade
    quality: QualityThresholds = Field(default_factory=QualityThresholds)

    # Colunas que identificam unicamente um registro (para dedup e FK)
    primary_key: list[str] = Field(default_factory=list)

    # Referências a outros datasets para validação de integridade referencial
    references: list[dict[str, str]] = Field(default_factory=list)
    # Ex: [{"column": "id_cliente", "dataset": "clientes", "ref_column": "id"}]

    @field_validator("primary_key")
    @classmethod
    def pk_must_be_in_columns(cls, v: list[str], info: Any) -> list[str]:
        columns = info.data.get("columns", {})
        if columns:
            missing = [c for c in v if c not in columns]
            if missing:
                raise ValueError(f"primary_key referencia colunas não declaradas: {missing}")
        return v
