"""
Executor do Rules Engine.
Aplica cada regra ao DataFrame Polars na ordem correta e produz um RulesReport
com o diff de cada regra aplicada — o que mudou, quantas linhas, o antes e depois.
"""
from __future__ import annotations
import re
import time
import polars as pl
import xxhash
from dataclasses import dataclass, field
from typing import Any

from app.core.logging import get_logger
from .definition import (
    RulesDefinition, ColumnRule, CustomRule, GlobalRules,
    OutlierAction, OutlierMethod, ClampConfig, CleanType,
    ValidationType, MaskType, FillNullConfig,
)

logger = get_logger("rules.executor")


# ──────────────────────────────────────────────────────────────────
# Resultado de cada regra aplicada
# ──────────────────────────────────────────────────────────────────

@dataclass
class RuleChange:
    rule_type: str
    column: str | None
    description: str
    rows_affected: int
    value_before_sample: list[Any] = field(default_factory=list)
    value_after_sample: list[Any] = field(default_factory=list)
    duration_ms: float = 0.0
    error: str | None = None


@dataclass
class RulesReport:
    dataset: str
    rules_version: str
    rules_hash: str
    rows_input: int
    rows_output: int
    cols_input: int
    cols_output: int
    quality_score_before: float
    quality_score_after: float
    changes: list[RuleChange] = field(default_factory=list)
    alerts_fired: list[dict] = field(default_factory=list)
    warnings: list[dict] = field(default_factory=list)
    total_duration_ms: float = 0.0

    @property
    def total_rows_removed(self) -> int:
        return max(0, self.rows_input - self.rows_output)

    @property
    def total_changes(self) -> int:
        return sum(c.rows_affected for c in self.changes)


# ──────────────────────────────────────────────────────────────────
# Executor principal
# ──────────────────────────────────────────────────────────────────

class RulesExecutor:

    def apply(self, df: pl.DataFrame, rules: RulesDefinition) -> tuple[pl.DataFrame, RulesReport]:
        start_total = time.perf_counter()
        report = RulesReport(
            dataset=rules.dataset,
            rules_version=rules.version,
            rules_hash=_hash_rules(rules),
            rows_input=len(df),
            cols_input=len(df.columns),
            rows_output=0,
            cols_output=0,
            quality_score_before=_quality_score(df),
            quality_score_after=0.0,
        )

        current = df.clone()

        # 1. Regras globais
        current = self._apply_global(current, rules.global_, report)

        # 2. Regras por coluna
        for col_name, col_rule in rules.columns.items():
            if col_name not in current.columns:
                report.warnings.append({"column": col_name, "msg": "Coluna não encontrada no dataset, regra ignorada"})
                continue
            current = self._apply_column_rule(current, col_name, col_rule, report)

        # 3. Custom rules (respeitando dependências)
        ordered = _topological_sort(rules.custom_rules)
        for custom in ordered:
            if not custom.enabled:
                continue
            current = self._apply_custom_rule(current, custom, report)

        # 4. Avaliar alertas
        report.alerts_fired = self._evaluate_alerts(current, rules, report)

        report.rows_output = len(current)
        report.cols_output = len(current.columns)
        report.quality_score_after = _quality_score(current)
        report.total_duration_ms = (time.perf_counter() - start_total) * 1000

        logger.info(
            "rules_applied",
            dataset=rules.dataset,
            rows_in=report.rows_input,
            rows_out=report.rows_output,
            changes=len(report.changes),
            alerts=len(report.alerts_fired),
            duration_ms=round(report.total_duration_ms, 1),
        )
        return current, report

    # ──────────────────────────────────────────────────────────────
    # 1. Regras globais
    # ──────────────────────────────────────────────────────────────

    def _apply_global(self, df: pl.DataFrame, g: GlobalRules, report: RulesReport) -> pl.DataFrame:
        t = time.perf_counter()

        if g.standardize_nulls:
            null_syns = ["NULL", "null", "None", "none", "N/A", "n/a", "NA", "na", "-", "--", ""]
            str_cols = [c for c in df.columns if df[c].dtype == pl.Utf8]
            before_nulls = sum(df[c].null_count() for c in str_cols)
            for col in str_cols:
                df = df.with_columns(
                    pl.when(pl.col(col).is_in(null_syns)).then(None).otherwise(pl.col(col)).alias(col)
                )
            after_nulls = sum(df[c].null_count() for c in str_cols)
            if after_nulls != before_nulls:
                report.changes.append(RuleChange("standardize_nulls", None, f"Padronizou {after_nulls - before_nulls} valores nulos em colunas string", after_nulls - before_nulls, duration_ms=(time.perf_counter()-t)*1000))

        if g.strip_all_strings:
            str_cols = [c for c in df.columns if df[c].dtype == pl.Utf8]
            df = df.with_columns([pl.col(c).str.strip_chars() for c in str_cols])

        if g.drop_empty_rows:
            before = len(df)
            df = df.filter(~pl.all_horizontal(pl.all().is_null()))
            removed = before - len(df)
            if removed:
                report.changes.append(RuleChange("drop_empty_rows", None, f"Removeu {removed} linhas completamente vazias", removed))

        if g.remove_duplicates:
            before = len(df)
            df = df.unique(subset=g.duplicate_subset, keep="first")
            removed = before - len(df)
            if removed:
                report.changes.append(RuleChange("remove_duplicates", None, f"Removeu {removed} linhas duplicadas", removed))

        return df

    # ──────────────────────────────────────────────────────────────
    # 2. Regras por coluna
    # ──────────────────────────────────────────────────────────────

    def _apply_column_rule(self, df: pl.DataFrame, col: str, rule: ColumnRule, report: RulesReport) -> pl.DataFrame:

        # Cast de tipo
        if rule.type:
            df, change = self._cast_type(df, col, rule.type)
            if change:
                report.changes.append(change)

        # Strip individual
        if rule.strip and df[col].dtype == pl.Utf8:
            df = df.with_columns(pl.col(col).str.strip_chars())

        # Clean
        if rule.clean:
            df, change = self._apply_clean(df, col, rule.clean)
            if change:
                report.changes.append(change)

        # Validação de formato
        if rule.validate:
            df, change = self._apply_validation(df, col, rule.validate)
            if change:
                report.changes.append(change)

        # Regex
        if rule.regex and df[col].dtype == pl.Utf8:
            before = df[col].null_count()
            df = df.with_columns(
                pl.when(pl.col(col).str.contains(rule.regex))
                .then(pl.col(col))
                .otherwise(None)
                .alias(col)
            )
            nulled = df[col].null_count() - before
            if nulled:
                report.changes.append(RuleChange("regex_validation", col, f"Invalidou {nulled} valores que não batem com /{rule.regex}/", nulled))

        # Max/Min length
        if rule.max_length and df[col].dtype == pl.Utf8:
            before = (df[col].str.len_chars() > rule.max_length).sum()
            df = df.with_columns(pl.col(col).str.slice(0, rule.max_length))
            if before:
                report.changes.append(RuleChange("max_length", col, f"Truncou {before} valores maiores que {rule.max_length} chars", int(before)))

        # Clamp numérico
        if rule.clamp and df[col].dtype in (pl.Float64, pl.Int64, pl.Float32, pl.Int32):
            df, change = self._apply_clamp(df, col, rule.clamp)
            if change:
                report.changes.append(change)

        # Outlier
        if rule.outlier:
            df, change = self._apply_outlier(df, col, rule.outlier)
            if change:
                report.changes.append(change)

        # Round
        if rule.round_digits is not None and df[col].dtype in (pl.Float64, pl.Float32):
            df = df.with_columns(pl.col(col).round(rule.round_digits))
            report.changes.append(RuleChange("round", col, f"Arredondou para {rule.round_digits} casas decimais", len(df)))

        # Normalize (mapeamento de valores)
        if rule.normalize:
            df, change = self._apply_normalize(df, col, rule.normalize)
            if change:
                report.changes.append(change)

        # Date
        if rule.date:
            df, change = self._apply_date(df, col, rule.date)
            if change:
                report.changes.append(change)

        # Fill null
        if rule.fill_null:
            df, change = self._apply_fill_null(df, col, rule.fill_null)
            if change:
                report.changes.append(change)

        # Drop se nulo
        if rule.drop_if_null:
            before = len(df)
            df = df.filter(pl.col(col).is_not_null())
            removed = before - len(df)
            if removed:
                report.changes.append(RuleChange("drop_if_null", col, f"Removeu {removed} linhas onde '{col}' é nulo", removed))

        # Mask (privacidade)
        if rule.mask:
            df, change = self._apply_mask(df, col, rule.mask)
            if change:
                report.changes.append(change)

        # Renomear
        if rule.rename_to and rule.rename_to != col:
            df = df.rename({col: rule.rename_to})
            report.changes.append(RuleChange("rename", col, f"Renomeou '{col}' para '{rule.rename_to}'", 0))

        # Unique
        if rule.unique:
            dupes = len(df) - df[col].n_unique()
            if dupes > 0:
                report.warnings.append({"column": col, "msg": f"Regra unique violada: {dupes} valores duplicados"})

        # Not null check (após fill)
        if rule.not_null:
            remaining_nulls = df[col].null_count()
            if remaining_nulls:
                report.warnings.append({"column": col, "msg": f"Regra not_null violada: ainda há {remaining_nulls} nulos após tratamento"})

        return df

    # ──────────────────────────────────────────────────────────────
    # Aplicadores individuais
    # ──────────────────────────────────────────────────────────────

    def _cast_type(self, df: pl.DataFrame, col: str, type_str: str) -> tuple[pl.DataFrame, RuleChange | None]:
        type_map = {
            "str": pl.Utf8, "int": pl.Int64, "float": pl.Float64,
            "bool": pl.Boolean, "date": pl.Date, "datetime": pl.Datetime,
        }
        target = type_map.get(type_str)
        if not target or df[col].dtype == target:
            return df, None
        original_dtype = str(df[col].dtype)
        try:
            df = df.with_columns(pl.col(col).cast(target, strict=False))
            return df, RuleChange("cast_type", col, f"Cast '{original_dtype}' → '{type_str}'", len(df))
        except Exception as e:
            return df, RuleChange("cast_type", col, f"Cast falhou: {e}", 0, error=str(e))

    def _apply_clean(self, df: pl.DataFrame, col: str, clean: CleanType | list[CleanType]) -> tuple[pl.DataFrame, RuleChange | None]:
        if isinstance(clean, CleanType):
            clean = [clean]
        if df[col].dtype != pl.Utf8:
            return df, None
        before_sample = df[col].drop_nulls().head(3).to_list()
        for ct in clean:
            match ct:
                case CleanType.DIGITS_ONLY:
                    df = df.with_columns(pl.col(col).str.replace_all(r"[^\d]", ""))
                case CleanType.ALPHANUMERIC:
                    df = df.with_columns(pl.col(col).str.replace_all(r"[^a-zA-Z0-9]", ""))
                case CleanType.STRIP:
                    df = df.with_columns(pl.col(col).str.strip_chars())
                case CleanType.LOWERCASE:
                    df = df.with_columns(pl.col(col).str.to_lowercase())
                case CleanType.UPPERCASE:
                    df = df.with_columns(pl.col(col).str.to_uppercase())
                case CleanType.TITLE_CASE:
                    df = df.with_columns(pl.col(col).str.to_titlecase())
                case CleanType.REMOVE_ACCENTS:
                    import unicodedata
                    df = df.with_columns(
                        pl.col(col).map_elements(
                            lambda v: "".join(c for c in unicodedata.normalize("NFD", str(v)) if unicodedata.category(c) != "Mn") if v else v,
                            return_dtype=pl.Utf8,
                        )
                    )
        after_sample = df[col].drop_nulls().head(3).to_list()
        return df, RuleChange("clean", col, f"Limpeza: {[c.value for c in clean]}", len(df), before_sample, after_sample)

    def _apply_validation(self, df: pl.DataFrame, col: str, val_type: ValidationType) -> tuple[pl.DataFrame, RuleChange | None]:
        validators = {
            ValidationType.CPF: r"^\d{11}$",
            ValidationType.CNPJ: r"^\d{14}$",
            ValidationType.EMAIL: r"^[^@]+@[^@]+\.[^@]+$",
            ValidationType.CEP: r"^\d{8}$",
            ValidationType.UUID: r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            ValidationType.URL: r"^https?://",
        }
        pattern = validators.get(val_type)
        if not pattern or df[col].dtype != pl.Utf8:
            return df, None
        before_nulls = df[col].null_count()
        clean_col = df[col].str.replace_all(r"[.\-/\s]", "")
        valid_mask = clean_col.str.contains(pattern)
        invalid_count = int((~valid_mask & df[col].is_not_null()).sum())
        df = df.with_columns(
            pl.when(valid_mask | pl.col(col).is_null())
            .then(pl.col(col))
            .otherwise(None)
            .alias(col)
        )
        if invalid_count:
            return df, RuleChange("validate", col, f"Invalidou {invalid_count} valores que não são {val_type.value.upper()} válido", invalid_count)
        return df, None

    def _apply_clamp(self, df: pl.DataFrame, col: str, clamp: ClampConfig) -> tuple[pl.DataFrame, RuleChange | None]:
        affected = 0
        if clamp.min is not None:
            below = int((df[col] < clamp.min).sum())
            if below:
                df = df.with_columns(pl.col(col).clip(lower_bound=clamp.min))
                affected += below
        if clamp.max is not None:
            above = int((df[col] > clamp.max).sum())
            if above:
                df = df.with_columns(pl.col(col).clip(upper_bound=clamp.max))
                affected += above
        if affected:
            return df, RuleChange("clamp", col, f"Limitou {affected} valores fora do intervalo [{clamp.min}, {clamp.max}]", affected)
        return df, None

    def _apply_outlier(self, df: pl.DataFrame, col: str, cfg) -> tuple[pl.DataFrame, RuleChange | None]:
        series = df[col].drop_nulls()
        if len(series) < 4:
            return df, None

        if cfg.method == OutlierMethod.IQR:
            mult = cfg.multiplier or 1.5
            q1, q3 = series.quantile(0.25), series.quantile(0.75)
            if q1 is None or q3 is None:
                return df, None
            iqr = q3 - q1
            lower, upper = q1 - mult * iqr, q3 + mult * iqr
        elif cfg.method == OutlierMethod.ZSCORE:
            threshold = cfg.threshold or 3.0
            mean, std = series.mean(), series.std()
            if not std or std == 0:
                return df, None
            lower = mean - threshold * std
            upper = mean + threshold * std
        else:
            return df, None

        is_outlier = (df[col] < lower) | (df[col] > upper)
        count = int(is_outlier.sum())
        if not count:
            return df, None

        flag_col = cfg.flag_column or f"{col}_is_outlier"

        match cfg.action:
            case OutlierAction.FLAG:
                df = df.with_columns(is_outlier.alias(flag_col))
            case OutlierAction.REMOVE:
                df = df.filter(~is_outlier)
            case OutlierAction.CAP:
                df = df.with_columns(pl.col(col).clip(lower_bound=lower, upper_bound=upper))
            case OutlierAction.FILL_MEAN:
                mean_val = float(series.mean())
                df = df.with_columns(pl.when(is_outlier).then(mean_val).otherwise(pl.col(col)).alias(col))
            case OutlierAction.FILL_MEDIAN:
                median_val = float(series.median())
                df = df.with_columns(pl.when(is_outlier).then(median_val).otherwise(pl.col(col)).alias(col))
            case OutlierAction.NULL:
                df = df.with_columns(pl.when(is_outlier).then(None).otherwise(pl.col(col)).alias(col))

        return df, RuleChange("outlier", col, f"{count} outliers detectados ({cfg.method.value}), ação: {cfg.action.value}", count)

    def _apply_normalize(self, df: pl.DataFrame, col: str, cfg) -> tuple[pl.DataFrame, RuleChange | None]:
        if cfg.mapping:
            mapping_expr = pl.col(col)
            for old, new in cfg.mapping.items():
                mapping_expr = pl.when(pl.col(col) == old).then(new).otherwise(mapping_expr)
            changed = int((df[col].is_in(list(cfg.mapping.keys()))).sum())
            df = df.with_columns(mapping_expr.alias(col))
            if changed:
                return df, RuleChange("normalize_mapping", col, f"Mapeou {changed} valores", changed)

        if cfg.allowed_values:
            not_allowed = df[col].is_not_null() & ~df[col].is_in(cfg.allowed_values)
            count = int(not_allowed.sum())
            if count:
                match cfg.reject_action:
                    case "null":
                        df = df.with_columns(pl.when(not_allowed).then(None).otherwise(pl.col(col)).alias(col))
                    case "remove":
                        df = df.filter(~not_allowed)
                return df, RuleChange("allowed_values", col, f"{count} valores não permitidos ({cfg.reject_action})", count)
        return df, None

    def _apply_date(self, df: pl.DataFrame, col: str, cfg) -> tuple[pl.DataFrame, RuleChange | None]:
        if cfg.format and df[col].dtype == pl.Utf8:
            try:
                df = df.with_columns(pl.col(col).str.to_date(cfg.format, strict=False))
                return df, RuleChange("date_parse", col, f"Parseou datas com formato '{cfg.format}'", len(df))
            except Exception:
                pass
        return df, None

    def _apply_fill_null(self, df: pl.DataFrame, col: str, cfg: FillNullConfig) -> tuple[pl.DataFrame, RuleChange | None]:
        null_count = df[col].null_count()
        if not null_count:
            return df, None
        match cfg.strategy:
            case "value":
                df = df.with_columns(pl.col(col).fill_null(cfg.value))
            case "mean":
                df = df.with_columns(pl.col(col).fill_null(df[col].mean()))
            case "median":
                df = df.with_columns(pl.col(col).fill_null(df[col].median()))
            case "mode":
                mode = df[col].mode()[0]
                df = df.with_columns(pl.col(col).fill_null(mode))
            case "forward":
                df = df.with_columns(pl.col(col).forward_fill())
            case "backward":
                df = df.with_columns(pl.col(col).backward_fill())
        return df, RuleChange("fill_null", col, f"Preencheu {null_count} nulos (estratégia: {cfg.strategy})", null_count)

    def _apply_mask(self, df: pl.DataFrame, col: str, mask: MaskType) -> tuple[pl.DataFrame, RuleChange | None]:
        match mask:
            case MaskType.HASH:
                df = df.with_columns(
                    pl.col(col).map_elements(
                        lambda v: xxhash.xxh32(str(v)).hexdigest() if v is not None else None,
                        return_dtype=pl.Utf8,
                    )
                )
            case MaskType.REDACT:
                df = df.with_columns(pl.when(pl.col(col).is_not_null()).then(pl.lit("***")).otherwise(None).alias(col))
            case MaskType.PARTIAL:
                df = df.with_columns(
                    pl.col(col).map_elements(
                        lambda v: str(v)[:3] + "****" if v and len(str(v)) > 3 else v,
                        return_dtype=pl.Utf8,
                    )
                )
            case MaskType.TOKENIZE:
                df = df.with_columns(
                    pl.col(col).map_elements(
                        lambda v: f"TOK_{xxhash.xxh64(str(v)).hexdigest()[:8]}" if v else None,
                        return_dtype=pl.Utf8,
                    )
                )
        return df, RuleChange("mask", col, f"Mascarou valores ({mask.value})", int(df[col].is_not_null().sum()))

    # ──────────────────────────────────────────────────────────────
    # 3. Custom rules (código Python livre)
    # ──────────────────────────────────────────────────────────────

    def _apply_custom_rule(self, df: pl.DataFrame, rule: CustomRule, report: RulesReport) -> pl.DataFrame:
        t = time.perf_counter()
        before_hash = xxhash.xxh64(df.write_csv().encode()).hexdigest()
        rows_before = len(df)
        try:
            local_ns: dict = {"df": df, "pl": pl}
            exec(rule.code, {"__builtins__": {"len": len, "range": range, "str": str, "int": int, "float": float, "list": list, "dict": dict, "print": print}}, local_ns)  # noqa: S102
            result = local_ns["df"]
            if not isinstance(result, pl.DataFrame):
                raise ValueError("Custom rule deve reatribuir `df` a um polars.DataFrame")
            df = result
            rows_after = len(df)
            duration = (time.perf_counter() - t) * 1000
            report.changes.append(RuleChange(
                "custom_rule", None,
                f"[{rule.name}] {rule.description or ''}",
                abs(rows_after - rows_before),
                duration_ms=round(duration, 2),
            ))
        except Exception as e:
            duration = (time.perf_counter() - t) * 1000
            report.changes.append(RuleChange(
                "custom_rule", None,
                f"[{rule.name}] FALHOU: {e}",
                0, error=str(e), duration_ms=round(duration, 2),
            ))
            logger.error("custom_rule_failed", name=rule.name, error=str(e))
        return df

    # ──────────────────────────────────────────────────────────────
    # 4. Alertas
    # ──────────────────────────────────────────────────────────────

    def _evaluate_alerts(self, df: pl.DataFrame, rules: RulesDefinition, report: RulesReport) -> list[dict]:
        fired = []
        for alert in rules.alerts:
            try:
                triggered = self._check_alert_condition(df, alert.condition, alert.column, report)
                if triggered:
                    fired.append({
                        "condition": alert.condition,
                        "column": alert.column,
                        "severity": alert.severity.value,
                        "message": alert.message,
                    })
                    logger.warning("alert_fired", condition=alert.condition, severity=alert.severity.value, message=alert.message)
            except Exception as e:
                report.warnings.append({"alert": alert.condition, "msg": f"Erro ao avaliar alerta: {e}"})
        return fired

    def _check_alert_condition(self, df: pl.DataFrame, condition: str, column: str | None, report: RulesReport) -> bool:
        ctx: dict[str, float] = {
            "row_count": len(df),
            "quality_score": report.quality_score_before,
            "outlier_count": sum(1 for c in report.changes if c.rule_type == "outlier"),
            "duplicate_pct": 0.0,
        }
        if column and column in df.columns:
            col_series = df[column]
            ctx["null_pct"] = col_series.null_count() / max(len(col_series), 1) * 100
            ctx["unique_count"] = col_series.n_unique()
        else:
            ctx["null_pct"] = 0.0
            ctx["unique_count"] = 0

        # Avalia a condição de forma segura
        return bool(eval(condition, {"__builtins__": {}}, ctx))  # noqa: S307


# ──────────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────────

def _quality_score(df: pl.DataFrame) -> float:
    if not len(df) or not len(df.columns):
        return 0.0
    total_cells = len(df) * len(df.columns)
    null_cells = sum(df[c].null_count() for c in df.columns)
    return round(max(0.0, 100.0 - (null_cells / total_cells * 100)), 1)


def _hash_rules(rules: RulesDefinition) -> str:
    import json, hashlib
    data = json.dumps(rules.model_dump(exclude_none=True), sort_keys=True)
    return hashlib.sha256(data.encode()).hexdigest()[:12]


def _topological_sort(rules: list[CustomRule]) -> list[CustomRule]:
    """Ordena custom_rules respeitando dependências run_after."""
    name_map = {r.name: r for r in rules}
    visited: set[str] = set()
    result: list[CustomRule] = []

    def visit(name: str) -> None:
        if name in visited:
            return
        rule = name_map.get(name)
        if rule:
            for dep in (rule.run_after or []):
                visit(dep)
            visited.add(name)
            result.append(rule)

    for r in rules:
        visit(r.name)
    return result
