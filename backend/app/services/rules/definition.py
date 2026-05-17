"""
Schema Pydantic para arquivos .rules.yml
Representa a estrutura completa de regras de tratamento de um dataset.
"""
from __future__ import annotations
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator, model_validator


# ──────────────────────────────────────────────────────────────────
# Enums
# ──────────────────────────────────────────────────────────────────

class OutlierAction(str, Enum):
    FLAG = "flag"       # adiciona coluna booleana *_is_outlier
    REMOVE = "remove"   # remove a linha
    CAP = "cap"         # limita ao fence (IQR) ou threshold (zscore)
    FILL_MEAN = "fill_mean"
    FILL_MEDIAN = "fill_median"
    NULL = "null"       # seta como nulo para tratamento posterior


class OutlierMethod(str, Enum):
    IQR = "iqr"
    ZSCORE = "zscore"
    ISOLATION_FOREST = "isolation_forest"


class MaskType(str, Enum):
    HASH = "hash"         # xxhash do valor original
    REDACT = "redact"     # substitui por ***
    PARTIAL = "partial"   # mostra só os 3 primeiros chars
    TOKENIZE = "tokenize" # substitui por token reversível


class AlertSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class CleanType(str, Enum):
    DIGITS_ONLY = "digits_only"       # remove tudo exceto dígitos
    ALPHANUMERIC = "alphanumeric"     # remove especiais
    STRIP = "strip"                   # strip whitespace
    LOWERCASE = "lowercase"
    UPPERCASE = "uppercase"
    TITLE_CASE = "title_case"
    REMOVE_ACCENTS = "remove_accents"


class ValidationType(str, Enum):
    CPF = "cpf"
    CNPJ = "cnpj"
    EMAIL = "email"
    PHONE = "phone"
    CEP = "cep"
    UUID = "uuid"
    URL = "url"
    DATE = "date"


# ──────────────────────────────────────────────────────────────────
# Sub-regras de coluna
# ──────────────────────────────────────────────────────────────────

class OutlierConfig(BaseModel):
    method: OutlierMethod = OutlierMethod.IQR
    action: OutlierAction = OutlierAction.FLAG
    threshold: float | None = None      # para zscore
    multiplier: float | None = None     # para IQR (padrão 1.5)
    flag_column: str | None = None      # nome da coluna flag (padrão: {col}_is_outlier)


class ClampConfig(BaseModel):
    min: float | None = None
    max: float | None = None


class NormalizeConfig(BaseModel):
    mapping: dict[str, str] = Field(default_factory=dict)   # "sim" -> "S"
    allowed_values: list[str] | None = None                  # rejeita o que não estiver aqui
    reject_action: Literal["null", "remove", "error"] = "null"


class DateConfig(BaseModel):
    format: str | None = None         # ex: "%d/%m/%Y"
    min: str | None = None            # "2020-01-01" ou "today"
    max: str | None = None
    fill_null: str | None = None      # "today", "min", ou data literal


class FillNullConfig(BaseModel):
    strategy: Literal["value", "mean", "median", "mode", "forward", "backward"] = "value"
    value: Any = None                 # usado quando strategy="value"


class ColumnRule(BaseModel):
    """Regras aplicadas a uma coluna específica."""

    # Tipo alvo — cast automático
    type: Literal["str", "int", "float", "bool", "date", "datetime", "decimal"] | None = None

    # Qualidade
    not_null: bool = False
    unique: bool = False
    fill_null: FillNullConfig | str | Any | None = None
    drop_if_null: bool = False        # remove a linha inteira se esta coluna for nula

    # String
    strip: bool = False
    max_length: int | None = None
    min_length: int | None = None
    regex: str | None = None          # validação por regex
    clean: CleanType | list[CleanType] | None = None

    # Numérico
    clamp: ClampConfig | None = None
    outlier: OutlierConfig | None = None
    round_digits: int | None = None

    # Categórico
    normalize: NormalizeConfig | None = None

    # Data
    date: DateConfig | None = None

    # Privacidade
    mask: MaskType | None = None
    validate: ValidationType | None = None

    # Renomear a coluna de saída
    rename_to: str | None = None

    @field_validator("fill_null", mode="before")
    @classmethod
    def coerce_fill_null(cls, v: Any) -> FillNullConfig | None:
        if v is None:
            return None
        if isinstance(v, dict):
            return FillNullConfig(**v)
        # valor literal: "hoje", 0, "DESCONHECIDO", etc.
        return FillNullConfig(strategy="value", value=v)


# ──────────────────────────────────────────────────────────────────
# Regras globais (dataset inteiro)
# ──────────────────────────────────────────────────────────────────

class GlobalRules(BaseModel):
    remove_duplicates: bool = False
    duplicate_subset: list[str] | None = None   # colunas para deduplic. parcial
    drop_empty_rows: bool = True
    encoding: str = "utf-8"
    strip_all_strings: bool = True
    standardize_nulls: bool = True              # "" / "NULL" / "N/A" -> null


# ──────────────────────────────────────────────────────────────────
# Regras customizadas (código Python/Polars livre)
# ──────────────────────────────────────────────────────────────────

class CustomRule(BaseModel):
    name: str
    description: str | None = None
    code: str                           # Python com `df` disponível (Polars DataFrame)
    run_after: list[str] | None = None  # nome de outras custom_rules que devem rodar antes
    enabled: bool = True


# ──────────────────────────────────────────────────────────────────
# Alertas de qualidade
# ──────────────────────────────────────────────────────────────────

class AlertRule(BaseModel):
    """
    Condição de alerta avaliada após o tratamento.
    Condições suportadas:
      - "null_pct > 10"          → % de nulos na coluna
      - "quality_score < 80"     → score geral
      - "outlier_count > 100"    → quantidade de outliers
      - "row_count < 1000"       → volume mínimo
      - "duplicate_pct > 5"      → % de duplicatas
    """
    condition: str
    column: str | None = None
    severity: AlertSeverity = AlertSeverity.WARNING
    message: str
    notify_webhook: str | None = None  # URL para POST quando disparar


# ──────────────────────────────────────────────────────────────────
# Raiz do arquivo .rules.yml
# ──────────────────────────────────────────────────────────────────

class RulesDefinition(BaseModel):
    """Estrutura completa de um arquivo .rules.yml"""

    version: str = "1.0"
    dataset: str = Field(..., description="Identificador único do dataset")
    description: str | None = None
    owner: str | None = None
    tags: list[str] = Field(default_factory=list)

    # Herança de outro rules file (aplica o pai primeiro, depois sobrescreve)
    extends: str | None = None

    global_: GlobalRules = Field(default_factory=GlobalRules, alias="global")
    columns: dict[str, ColumnRule] = Field(default_factory=dict)
    custom_rules: list[CustomRule] = Field(default_factory=list)
    alerts: list[AlertRule] = Field(default_factory=list)

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def validate_custom_rule_deps(self) -> RulesDefinition:
        names = {r.name for r in self.custom_rules}
        for rule in self.custom_rules:
            for dep in (rule.run_after or []):
                if dep not in names:
                    raise ValueError(f"custom_rule '{rule.name}' depende de '{dep}' que não existe")
        return self
