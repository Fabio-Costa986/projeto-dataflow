"""
SchemaEvolutionDetector — compara dois snapshots de schema e detecta drift.

Detecta:
  - Colunas adicionadas
  - Colunas removidas
  - Mudança de tipo
  - Mudança de nullable
  - Queda de volume (row count)
  - Deriva estatística (mean/std shift)

Aplica a EvolutionPolicy do contrato para classificar cada mudança
como BLOCK, WARN ou FLAG.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from app.core.logging import get_logger
from .definition import ContractDefinition, EvolutionPolicy, ViolationAction

logger = get_logger("contracts.evolution")


@dataclass
class ColumnChange:
    column: str
    change_type: str    # added | removed | type_changed | nullable_changed | stats_drift
    severity: ViolationAction
    before: Any
    after: Any
    message: str


@dataclass
class EvolutionReport:
    dataset: str
    has_breaking_changes: bool
    columns_added: list[str] = field(default_factory=list)
    columns_removed: list[str] = field(default_factory=list)
    type_changes: list[ColumnChange] = field(default_factory=list)
    nullable_changes: list[ColumnChange] = field(default_factory=list)
    stats_drifts: list[ColumnChange] = field(default_factory=list)
    row_count_before: int = 0
    row_count_after: int = 0
    all_changes: list[ColumnChange] = field(default_factory=list)

    @property
    def row_count_delta_pct(self) -> float:
        if not self.row_count_before:
            return 0.0
        return round((self.row_count_after - self.row_count_before) / self.row_count_before * 100, 1)

    def to_dict(self) -> dict:
        return {
            "has_breaking_changes": self.has_breaking_changes,
            "columns_added": self.columns_added,
            "columns_removed": self.columns_removed,
            "type_changes": [{"column": c.column, "before": c.before, "after": c.after, "severity": c.severity.value} for c in self.type_changes],
            "nullable_changes": [{"column": c.column, "before": c.before, "after": c.after} for c in self.nullable_changes],
            "stats_drifts": [{"column": c.column, "message": c.message} for c in self.stats_drifts],
            "row_count_before": self.row_count_before,
            "row_count_after": self.row_count_after,
            "row_count_delta_pct": self.row_count_delta_pct,
        }


class SchemaEvolutionDetector:

    def capture_snapshot(self, df: pl.DataFrame) -> dict:
        """
        Captura o schema atual de um DataFrame como dict persistível.
        Inclui estatísticas para detecção de drift estatístico.
        """
        snapshot: dict = {
            "row_count": len(df),
            "column_count": len(df.columns),
            "columns": {},
        }
        for col in df.columns:
            series = df[col]
            col_info: dict[str, Any] = {
                "dtype": str(series.dtype),
                "nullable": series.null_count() > 0,
                "null_count": series.null_count(),
                "null_pct": round(series.null_count() / max(len(series), 1) * 100, 2),
                "unique_count": series.n_unique(),
            }
            if series.dtype in (pl.Int64, pl.Float64, pl.Int32, pl.Float32):
                col_info["mean"] = round(float(series.mean() or 0), 4)
                col_info["std"] = round(float(series.std() or 0), 4)
                col_info["min"] = series.min()
                col_info["max"] = series.max()
            if series.dtype == pl.Utf8:
                sample = series.drop_nulls().head(5).to_list()
                col_info["sample"] = sample
            snapshot["columns"][col] = col_info
        return snapshot

    def detect_evolution(
        self,
        snapshot_before: dict,
        snapshot_after: dict,
        contract: ContractDefinition | None = None,
        dataset: str = "",
    ) -> EvolutionReport:
        """
        Compara dois snapshots e retorna um relatório de evolução.
        Se um contrato for fornecido, aplica a EvolutionPolicy.
        """
        policy = contract.evolution if contract else EvolutionPolicy()
        cols_before: dict = snapshot_before.get("columns", {})
        cols_after: dict = snapshot_after.get("columns", {})

        report = EvolutionReport(
            dataset=dataset or (contract.dataset if contract else ""),
            has_breaking_changes=False,
            row_count_before=snapshot_before.get("row_count", 0),
            row_count_after=snapshot_after.get("row_count", 0),
        )

        # 1. Colunas adicionadas
        for col in cols_after:
            if col not in cols_before:
                report.columns_added.append(col)
                severity = policy.on_new_column
                change = ColumnChange(col, "added", severity, None, cols_after[col]["dtype"],
                                      f"Nova coluna '{col}' ({cols_after[col]['dtype']})")
                report.all_changes.append(change)
                if severity == ViolationAction.BLOCK:
                    report.has_breaking_changes = True

        # 2. Colunas removidas
        for col in cols_before:
            if col not in cols_after:
                report.columns_removed.append(col)
                severity = policy.on_removed_column if policy.allow_removed_columns is False else ViolationAction.WARN
                change = ColumnChange(col, "removed", severity, cols_before[col]["dtype"], None,
                                      f"Coluna '{col}' removida (era {cols_before[col]['dtype']})")
                report.all_changes.append(change)
                if severity == ViolationAction.BLOCK:
                    report.has_breaking_changes = True

        # 3. Mudanças em colunas existentes
        for col in cols_before:
            if col not in cols_after:
                continue
            b = cols_before[col]
            a = cols_after[col]

            # Tipo
            if b["dtype"] != a["dtype"]:
                severity = policy.on_type_change if not policy.allow_type_changes else ViolationAction.WARN
                change = ColumnChange(col, "type_changed", severity, b["dtype"], a["dtype"],
                                      f"'{col}': tipo {b['dtype']} → {a['dtype']}")
                report.type_changes.append(change)
                report.all_changes.append(change)
                if severity == ViolationAction.BLOCK:
                    report.has_breaking_changes = True

            # Nullable
            if b.get("nullable") != a.get("nullable"):
                severity = policy.on_nullable_change if not policy.allow_nullable_changes else ViolationAction.FLAG
                change = ColumnChange(col, "nullable_changed", severity, b.get("nullable"), a.get("nullable"),
                                      f"'{col}': nullable mudou {b.get('nullable')} → {a.get('nullable')}")
                report.nullable_changes.append(change)
                report.all_changes.append(change)

            # Drift estatístico (apenas numérico)
            if "mean" in b and "mean" in a:
                mean_drift = self._detect_mean_drift(col, b, a)
                if mean_drift:
                    report.stats_drifts.append(mean_drift)
                    report.all_changes.append(mean_drift)

        # 4. Volume
        delta_pct = report.row_count_delta_pct
        if delta_pct < -policy.row_count_drop_threshold_pct:
            severity = policy.on_row_count_drop if not policy.allow_row_count_drop else ViolationAction.WARN
            change = ColumnChange(
                None, "row_count_drop", severity,
                report.row_count_before, report.row_count_after,
                f"Volume caiu {abs(delta_pct):.1f}% ({report.row_count_before} → {report.row_count_after} linhas)",
            )
            report.all_changes.append(change)
            if severity == ViolationAction.BLOCK:
                report.has_breaking_changes = True

        logger.info(
            "schema_evolution_detected",
            dataset=report.dataset,
            breaking=report.has_breaking_changes,
            added=len(report.columns_added),
            removed=len(report.columns_removed),
            type_changes=len(report.type_changes),
            row_delta_pct=report.row_count_delta_pct,
        )
        return report

    def _detect_mean_drift(self, col: str, before: dict, after: dict) -> ColumnChange | None:
        """
        Detecta drift estatístico: se a média se afastou mais de 3 desvios padrão do histórico.
        """
        mean_b = before.get("mean", 0)
        mean_a = after.get("mean", 0)
        std_b = before.get("std", 1) or 1

        z = abs(mean_a - mean_b) / std_b
        if z > 3.0:
            return ColumnChange(
                column=col,
                change_type="stats_drift",
                severity=ViolationAction.FLAG,
                before={"mean": mean_b, "std": std_b},
                after={"mean": mean_a},
                message=f"'{col}': drift estatístico z={z:.1f} (média {mean_b:.2f} → {mean_a:.2f})",
            )
        return None
