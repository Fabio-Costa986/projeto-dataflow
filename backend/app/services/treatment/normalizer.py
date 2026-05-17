"""
Normalização e limpeza de dados: tipos, nulls, duplicatas, strings.
"""
import polars as pl
import re
from dataclasses import dataclass, field


@dataclass
class NormalizationResult:
    df: pl.DataFrame
    changes: list[dict] = field(default_factory=list)

    def add_change(self, col: str, change_type: str, before: str, after: str, rows_affected: int) -> None:
        self.changes.append({
            "column": col,
            "change_type": change_type,
            "before": before,
            "after": after,
            "rows_affected": rows_affected,
        })


class DataNormalizer:
    """Aplica normalizações configuráveis ao DataFrame."""

    def normalize(self, df: pl.DataFrame, config: dict | None = None) -> NormalizationResult:
        cfg = config or {}
        result = NormalizationResult(df=df.clone())

        if cfg.get("strip_strings", True):
            result = self._strip_strings(result)

        if cfg.get("standardize_nulls", True):
            result = self._standardize_nulls(result)

        if cfg.get("remove_duplicates", False):
            result = self._remove_duplicates(result, cfg.get("subset_cols"))

        if cfg.get("fix_dates", True):
            result = self._fix_dates(result, cfg.get("date_formats", []))

        if cfg.get("normalize_booleans", True):
            result = self._normalize_booleans(result)

        if cfg.get("clean_phone", False):
            result = self._clean_phone(result, cfg.get("phone_cols", []))

        if cfg.get("clean_cpf_cnpj", False):
            result = self._clean_cpf_cnpj(result, cfg.get("document_cols", []))

        return result

    def _strip_strings(self, result: NormalizationResult) -> NormalizationResult:
        str_cols = [c for c in result.df.columns if result.df[c].dtype == pl.Utf8]
        for col in str_cols:
            result.df = result.df.with_columns(pl.col(col).str.strip_chars())
        return result

    def _standardize_nulls(self, result: NormalizationResult) -> NormalizationResult:
        null_synonyms = ["NULL", "null", "None", "none", "N/A", "n/a", "NA", "-", "--", ""]
        str_cols = [c for c in result.df.columns if result.df[c].dtype == pl.Utf8]
        for col in str_cols:
            before = result.df[col].null_count()
            result.df = result.df.with_columns(
                pl.when(pl.col(col).is_in(null_synonyms))
                .then(None)
                .otherwise(pl.col(col))
                .alias(col)
            )
            after = result.df[col].null_count()
            if after != before:
                result.add_change(col, "standardize_nulls", str(before), str(after), after - before)
        return result

    def _remove_duplicates(self, result: NormalizationResult, subset: list[str] | None) -> NormalizationResult:
        before = len(result.df)
        result.df = result.df.unique(subset=subset, keep="first")
        removed = before - len(result.df)
        if removed > 0:
            result.add_change("ALL", "remove_duplicates", str(before), str(len(result.df)), removed)
        return result

    def _fix_dates(self, result: NormalizationResult, formats: list[str]) -> NormalizationResult:
        common_formats = ["%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y%m%d", "%d-%m-%Y"] + formats
        str_cols = [c for c in result.df.columns if result.df[c].dtype == pl.Utf8]
        for col in str_cols:
            # Heurística: se ≥ 50% dos valores não-nulos parece data, converte
            sample = result.df[col].drop_nulls().head(100).to_list()
            date_count = sum(1 for v in sample if _looks_like_date(str(v)))
            if len(sample) > 0 and date_count / len(sample) >= 0.5:
                for fmt in common_formats:
                    try:
                        converted = result.df.with_columns(
                            pl.col(col).str.to_date(fmt, strict=False)
                        )
                        null_before = result.df[col].null_count()
                        null_after = converted[col].null_count()
                        if null_after <= null_before:
                            result.df = converted
                            result.add_change(col, "fix_date", "Utf8", f"Date({fmt})", len(sample) - null_after)
                            break
                    except Exception:
                        continue
        return result

    def _normalize_booleans(self, result: NormalizationResult) -> NormalizationResult:
        true_vals = {"true", "yes", "sim", "1", "s", "y", "verdadeiro"}
        false_vals = {"false", "no", "nao", "não", "0", "n", "falso"}
        str_cols = [c for c in result.df.columns if result.df[c].dtype == pl.Utf8]
        for col in str_cols:
            sample = [str(v).lower() for v in result.df[col].drop_nulls().head(50).to_list()]
            all_bool = all(v in true_vals | false_vals for v in sample if v)
            if sample and all_bool:
                result.df = result.df.with_columns(
                    pl.when(pl.col(col).str.to_lowercase().is_in(list(true_vals)))
                    .then(True)
                    .when(pl.col(col).str.to_lowercase().is_in(list(false_vals)))
                    .then(False)
                    .otherwise(None)
                    .alias(col)
                )
                result.add_change(col, "normalize_boolean", "Utf8", "Boolean", len(sample))
        return result

    def _clean_phone(self, result: NormalizationResult, phone_cols: list[str]) -> NormalizationResult:
        for col in phone_cols:
            if col not in result.df.columns:
                continue
            result.df = result.df.with_columns(
                pl.col(col).str.replace_all(r"[^\d+]", "").alias(col)
            )
            result.add_change(col, "clean_phone", "raw", "digits_only", len(result.df))
        return result

    def _clean_cpf_cnpj(self, result: NormalizationResult, doc_cols: list[str]) -> NormalizationResult:
        for col in doc_cols:
            if col not in result.df.columns:
                continue
            result.df = result.df.with_columns(
                pl.col(col).str.replace_all(r"[.\-/]", "").alias(col)
            )
            result.add_change(col, "clean_document", "formatted", "digits_only", len(result.df))
        return result


def _looks_like_date(value: str) -> bool:
    patterns = [
        r"\d{4}-\d{2}-\d{2}",
        r"\d{2}/\d{2}/\d{4}",
        r"\d{2}-\d{2}-\d{4}",
        r"\d{8}",
    ]
    return any(re.fullmatch(p, value.strip()) for p in patterns)
