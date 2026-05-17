"""
ContractValidator — valida um DataFrame contra um DataContract.

Produz:
  - Lista de violações classificadas por severidade (block/warn/flag)
  - As 6 dimensões de qualidade mensuradas
  - Decisão final: passou, bloqueado ou flagged
"""
from __future__ import annotations
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import polars as pl

from app.core.logging import get_logger
from .definition import ContractDefinition, ColumnContract, ViolationAction, ColumnPresence

logger = get_logger("contracts.validator")


@dataclass
class Violation:
    column: str | None
    rule: str
    severity: ViolationAction
    expected: str
    actual: str
    rows_affected: int
    message: str

    def to_dict(self) -> dict:
        return {
            "column": self.column,
            "rule": self.rule,
            "severity": self.severity.value,
            "expected": self.expected,
            "actual": self.actual,
            "rows_affected": self.rows_affected,
            "message": self.message,
        }


@dataclass
class QualityDimensions:
    """As 6 dimensões de qualidade de dados mensuradas."""
    completeness_pct: float    # % de células preenchidas (não nulas)
    validity_pct: float        # % de valores que passam todas as regras
    uniqueness_pct: float      # % de linhas únicas (1 - duplicate_pct)
    consistency_score: float   # % de colunas com tipo correto
    timeliness_hours: float | None  # horas de atraso do dado mais antigo
    row_count: int
    column_count: int

    @property
    def overall_score(self) -> float:
        scores = [self.completeness_pct, self.validity_pct, self.uniqueness_pct, self.consistency_score]
        return round(sum(scores) / len(scores), 1)


@dataclass
class ValidationResult:
    dataset: str
    passed: bool
    blocked: bool
    violations: list[Violation] = field(default_factory=list)
    quality: QualityDimensions | None = None

    @property
    def block_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == ViolationAction.BLOCK)

    @property
    def warn_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == ViolationAction.WARN)

    @property
    def flag_count(self) -> int:
        return sum(1 for v in self.violations if v.severity == ViolationAction.FLAG)

    def summary(self) -> str:
        status = "BLOQUEADO" if self.blocked else ("PASSOU" if self.passed else "FLAGGED")
        return (
            f"[{status}] dataset={self.dataset} "
            f"block={self.block_count} warn={self.warn_count} flag={self.flag_count} "
            f"quality={self.quality.overall_score if self.quality else '?'}"
        )


class ContractValidator:

    def validate(self, df: pl.DataFrame, contract: ContractDefinition) -> ValidationResult:
        violations: list[Violation] = []

        # 1. Validar colunas obrigatórias
        violations.extend(self._check_required_columns(df, contract))

        # 2. Validar cada coluna contra seu contrato
        for col_name, col_contract in contract.columns.items():
            if col_name not in df.columns:
                continue  # já tratado no check_required_columns
            violations.extend(self._validate_column(df, col_name, col_contract, contract.on_violation))

        # 3. Validar thresholds globais de qualidade
        quality = self._measure_quality(df, contract)
        violations.extend(self._check_quality_thresholds(quality, contract))

        # 4. Validar primary key
        violations.extend(self._check_primary_key(df, contract))

        # Decisão final
        blocked = any(v.severity == ViolationAction.BLOCK for v in violations)
        passed = not violations

        result = ValidationResult(
            dataset=contract.dataset,
            passed=passed,
            blocked=blocked,
            violations=violations,
            quality=quality,
        )

        logger.info(
            "contract_validated",
            dataset=contract.dataset,
            passed=passed,
            blocked=blocked,
            violations=len(violations),
            quality_score=quality.overall_score,
        )
        return result

    # ──────────────────────────────────────────────────────────────
    # Validadores individuais
    # ──────────────────────────────────────────────────────────────

    def _check_required_columns(self, df: pl.DataFrame, contract: ContractDefinition) -> list[Violation]:
        violations = []
        for col_name, col_contract in contract.columns.items():
            if col_name in df.columns:
                continue
            if col_contract.presence == ColumnPresence.REQUIRED:
                violations.append(Violation(
                    column=col_name, rule="required_column",
                    severity=ViolationAction.BLOCK,
                    expected="coluna presente", actual="coluna ausente",
                    rows_affected=len(df),
                    message=f"Coluna obrigatória '{col_name}' não encontrada no dataset",
                ))
            elif col_contract.presence == ColumnPresence.EXPECTED:
                violations.append(Violation(
                    column=col_name, rule="expected_column",
                    severity=ViolationAction.WARN,
                    expected="coluna presente", actual="coluna ausente",
                    rows_affected=0,
                    message=f"Coluna esperada '{col_name}' não encontrada (pode ser opcional)",
                ))
        return violations

    def _validate_column(
        self, df: pl.DataFrame, col: str, cc: ColumnContract, default_action: ViolationAction
    ) -> list[Violation]:
        violations = []
        series = df[col]
        non_null = series.drop_nulls()

        # Tipo
        if cc.type:
            type_map = {
                "str": pl.Utf8, "int": pl.Int64, "float": pl.Float64,
                "bool": pl.Boolean, "date": pl.Date, "datetime": pl.Datetime,
            }
            expected_type = type_map.get(cc.type)
            if expected_type and series.dtype != expected_type:
                action = ViolationAction.WARN if cc.type in ("str",) else ViolationAction.BLOCK
                violations.append(Violation(
                    column=col, rule="type_check",
                    severity=action,
                    expected=cc.type, actual=str(series.dtype),
                    rows_affected=len(df),
                    message=f"'{col}' é {series.dtype}, esperado {cc.type}",
                ))

        # Nullable
        null_count = series.null_count()
        if not cc.nullable and null_count > 0:
            violations.append(Violation(
                column=col, rule="not_nullable",
                severity=ViolationAction.BLOCK,
                expected="0 nulos", actual=f"{null_count} nulos",
                rows_affected=null_count,
                message=f"'{col}' não permite nulos mas tem {null_count} ({null_count/len(df)*100:.1f}%)",
            ))

        # Max null %
        if cc.max_null_pct is not None:
            actual_null_pct = null_count / max(len(series), 1) * 100
            if actual_null_pct > cc.max_null_pct:
                violations.append(Violation(
                    column=col, rule="max_null_pct",
                    severity=default_action,
                    expected=f"<= {cc.max_null_pct}%", actual=f"{actual_null_pct:.1f}%",
                    rows_affected=null_count,
                    message=f"'{col}' tem {actual_null_pct:.1f}% de nulos (máx: {cc.max_null_pct}%)",
                ))

        # Unique
        if cc.unique:
            dupes = len(series) - series.n_unique()
            if dupes > 0:
                violations.append(Violation(
                    column=col, rule="unique",
                    severity=ViolationAction.BLOCK,
                    expected="valores únicos", actual=f"{dupes} duplicatas",
                    rows_affected=dupes,
                    message=f"'{col}' deve ser único mas tem {dupes} duplicatas",
                ))

        # Min unique count
        if cc.min_unique_count is not None and series.n_unique() < cc.min_unique_count:
            violations.append(Violation(
                column=col, rule="min_unique_count",
                severity=ViolationAction.WARN,
                expected=f">= {cc.min_unique_count} únicos", actual=str(series.n_unique()),
                rows_affected=0,
                message=f"'{col}' tem apenas {series.n_unique()} valores distintos (esperado >= {cc.min_unique_count})",
            ))

        if len(non_null) == 0:
            return violations

        # Min/Max numérico
        if cc.min is not None and series.dtype in (pl.Int64, pl.Float64, pl.Int32, pl.Float32):
            below = int((series < cc.min).sum())
            if below:
                violations.append(Violation(
                    column=col, rule="min_value",
                    severity=ViolationAction.WARN,
                    expected=f">= {cc.min}", actual=f"{below} valores abaixo",
                    rows_affected=below,
                    message=f"'{col}': {below} valores abaixo do mínimo {cc.min}",
                ))
        if cc.max is not None and series.dtype in (pl.Int64, pl.Float64, pl.Int32, pl.Float32):
            above = int((series > cc.max).sum())
            if above:
                violations.append(Violation(
                    column=col, rule="max_value",
                    severity=ViolationAction.WARN,
                    expected=f"<= {cc.max}", actual=f"{above} valores acima",
                    rows_affected=above,
                    message=f"'{col}': {above} valores acima do máximo {cc.max}",
                ))

        # Allowed values
        if cc.allowed_values and series.dtype == pl.Utf8:
            invalid = int((~series.is_in(cc.allowed_values) & series.is_not_null()).sum())
            if invalid:
                violations.append(Violation(
                    column=col, rule="allowed_values",
                    severity=ViolationAction.BLOCK,
                    expected=str(cc.allowed_values), actual=f"{invalid} valores fora",
                    rows_affected=invalid,
                    message=f"'{col}': {invalid} valores não permitidos (esperado: {cc.allowed_values})",
                ))

        # Regex
        if cc.regex and series.dtype == pl.Utf8:
            invalid = int((~series.str.contains(cc.regex) & series.is_not_null()).sum())
            if invalid:
                violations.append(Violation(
                    column=col, rule="regex",
                    severity=ViolationAction.WARN,
                    expected=f"/{cc.regex}/", actual=f"{invalid} não batem",
                    rows_affected=invalid,
                    message=f"'{col}': {invalid} valores não correspondem ao padrão /{cc.regex}/",
                ))

        # Max/Min length
        if cc.max_length and series.dtype == pl.Utf8:
            too_long = int((series.str.len_chars() > cc.max_length).sum())
            if too_long:
                violations.append(Violation(
                    column=col, rule="max_length",
                    severity=ViolationAction.WARN,
                    expected=f"<= {cc.max_length} chars", actual=f"{too_long} muito longos",
                    rows_affected=too_long,
                    message=f"'{col}': {too_long} valores excedem {cc.max_length} caracteres",
                ))

        return violations

    def _check_quality_thresholds(self, q: QualityDimensions, contract: ContractDefinition) -> list[Violation]:
        violations = []
        qt = contract.quality

        if q.completeness_pct < qt.min_completeness_pct:
            violations.append(Violation(
                column=None, rule="completeness",
                severity=contract.on_violation,
                expected=f">= {qt.min_completeness_pct}%", actual=f"{q.completeness_pct:.1f}%",
                rows_affected=0,
                message=f"Completeness {q.completeness_pct:.1f}% abaixo do mínimo {qt.min_completeness_pct}%",
            ))

        duplicate_pct = 100 - q.uniqueness_pct
        if duplicate_pct > qt.max_duplicate_pct:
            violations.append(Violation(
                column=None, rule="uniqueness",
                severity=contract.on_violation,
                expected=f"<= {qt.max_duplicate_pct}% duplicatas", actual=f"{duplicate_pct:.1f}%",
                rows_affected=0,
                message=f"Duplicatas: {duplicate_pct:.1f}% (máx: {qt.max_duplicate_pct}%)",
            ))

        if q.row_count < qt.min_row_count:
            violations.append(Violation(
                column=None, rule="min_row_count",
                severity=ViolationAction.BLOCK,
                expected=f">= {qt.min_row_count} linhas", actual=f"{q.row_count} linhas",
                rows_affected=0,
                message=f"Dataset tem apenas {q.row_count} linhas (mínimo: {qt.min_row_count})",
            ))

        return violations

    def _check_primary_key(self, df: pl.DataFrame, contract: ContractDefinition) -> list[Violation]:
        if not contract.primary_key:
            return []
        pk_cols = [c for c in contract.primary_key if c in df.columns]
        if not pk_cols:
            return []
        dupes = len(df) - df.unique(subset=pk_cols).shape[0]
        if dupes > 0:
            return [Violation(
                column=",".join(pk_cols), rule="primary_key_unique",
                severity=ViolationAction.BLOCK,
                expected="PK única", actual=f"{dupes} violações",
                rows_affected=dupes,
                message=f"Chave primária {pk_cols} tem {dupes} duplicatas",
            )]
        return []

    # ──────────────────────────────────────────────────────────────
    # 6 dimensões de qualidade
    # ──────────────────────────────────────────────────────────────

    def _measure_quality(self, df: pl.DataFrame, contract: ContractDefinition) -> QualityDimensions:
        total_cells = len(df) * max(len(df.columns), 1)
        null_cells = sum(df[c].null_count() for c in df.columns)

        completeness = round((1 - null_cells / max(total_cells, 1)) * 100, 1)

        # Uniqueness
        unique_rows = df.n_unique()
        uniqueness = round(unique_rows / max(len(df), 1) * 100, 1)

        # Validity — % de colunas com tipo correto segundo o contrato
        type_map = {"str": pl.Utf8, "int": pl.Int64, "float": pl.Float64, "bool": pl.Boolean, "date": pl.Date}
        type_checks = [(col, contract.columns[col].type) for col in contract.columns if col in df.columns and contract.columns[col].type]
        if type_checks:
            correct = sum(1 for col, t in type_checks if type_map.get(t) == df[col].dtype)
            validity = round(correct / len(type_checks) * 100, 1)
        else:
            validity = 100.0

        # Consistency — ausência de valores impossíveis (min/max violados)
        inconsistent = 0
        total_checked = 0
        for col_name, cc in contract.columns.items():
            if col_name not in df.columns:
                continue
            series = df[col_name]
            if cc.min is not None and series.dtype in (pl.Float64, pl.Int64):
                inconsistent += int((series < cc.min).sum())
                total_checked += len(series)
            if cc.max is not None and series.dtype in (pl.Float64, pl.Int64):
                inconsistent += int((series > cc.max).sum())
                total_checked += len(series)
        consistency = round((1 - inconsistent / max(total_checked, 1)) * 100, 1) if total_checked else 100.0

        # Timeliness
        timeliness_hours = None
        if contract.quality.timeliness_column and contract.quality.timeliness_column in df.columns:
            try:
                col_series = df[contract.quality.timeliness_column]
                if col_series.dtype == pl.Date:
                    max_date = col_series.max()
                    if max_date:
                        from datetime import date
                        delta = date.today() - max_date
                        timeliness_hours = delta.total_seconds() / 3600
            except Exception:
                pass

        return QualityDimensions(
            completeness_pct=completeness,
            validity_pct=validity,
            uniqueness_pct=uniqueness,
            consistency_score=consistency,
            timeliness_hours=timeliness_hours,
            row_count=len(df),
            column_count=len(df.columns),
        )
