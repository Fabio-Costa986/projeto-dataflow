"""
Executor de pipeline com diff visual em cada estágio.
Cada estágio registra: schema antes/depois, linhas alteradas, sample de mudanças.
"""
import polars as pl
import xxhash
import uuid
from dataclasses import dataclass, field
from typing import Any

from app.core.logging import get_logger, PerformanceLogger
from app.models.pipeline import PipelineStage, StageType

logger = get_logger("pipeline.executor")


@dataclass
class StageDiff:
    """Diff de um único estágio — exibido no frontend como Git diff de dados."""
    stage_id: str
    stage_name: str
    stage_type: str
    rows_before: int
    rows_after: int
    cols_before: list[str]
    cols_after: list[str]
    columns_added: list[str]
    columns_removed: list[str]
    columns_type_changed: dict[str, tuple[str, str]]  # col -> (before, after)
    rows_removed: int
    rows_added: int
    hash_before: str
    hash_after: str
    sample_changes: list[dict]  # amostra de linhas alteradas
    error: str | None = None
    duration_ms: float = 0.0


@dataclass
class PipelineExecutionResult:
    pipeline_id: str
    run_id: str
    df_final: pl.DataFrame
    stage_diffs: list[StageDiff] = field(default_factory=list)
    schema_before: dict = field(default_factory=dict)
    schema_after: dict = field(default_factory=dict)
    total_rows_input: int = 0
    total_rows_output: int = 0
    success: bool = True
    error: str | None = None


class StageExecutor:
    """Executa um único estágio e captura o diff."""

    def execute(self, df: pl.DataFrame, stage: PipelineStage) -> tuple[pl.DataFrame, StageDiff]:
        import time
        hash_before = _hash_df(df)
        cols_before = df.columns
        schema_before = {c: str(df[c].dtype) for c in df.columns}
        rows_before = len(df)
        start = time.perf_counter()

        try:
            df_after = self._apply_stage(df, stage)
            error = None
        except Exception as e:
            logger.error("stage_failed", stage=stage.name, error=str(e))
            df_after = df  # preserva dados, marca erro
            error = str(e)

        duration_ms = (time.perf_counter() - start) * 1000
        hash_after = _hash_df(df_after)
        cols_after = df_after.columns
        schema_after = {c: str(df_after[c].dtype) for c in df_after.columns}

        cols_added = [c for c in cols_after if c not in cols_before]
        cols_removed = [c for c in cols_before if c not in cols_after]
        types_changed = {
            c: (schema_before[c], schema_after[c])
            for c in cols_before
            if c in schema_after and schema_before[c] != schema_after[c]
        }

        diff = StageDiff(
            stage_id=str(stage.id),
            stage_name=stage.name,
            stage_type=stage.stage_type.value,
            rows_before=rows_before,
            rows_after=len(df_after),
            cols_before=cols_before,
            cols_after=cols_after,
            columns_added=cols_added,
            columns_removed=cols_removed,
            columns_type_changed=types_changed,
            rows_removed=max(0, rows_before - len(df_after)),
            rows_added=max(0, len(df_after) - rows_before),
            hash_before=hash_before,
            hash_after=hash_after,
            sample_changes=_sample_changes(df, df_after),
            error=error,
            duration_ms=round(duration_ms, 2),
        )

        logger.info(
            "stage_complete",
            stage=stage.name,
            rows_before=rows_before,
            rows_after=len(df_after),
            duration_ms=diff.duration_ms,
        )
        return df_after, diff

    def _apply_stage(self, df: pl.DataFrame, stage: PipelineStage) -> pl.DataFrame:
        cfg = stage.config or {}
        match stage.stage_type:
            case StageType.FILTER:
                return self._filter(df, cfg)
            case StageType.RENAME:
                return self._rename(df, cfg)
            case StageType.CAST:
                return self._cast(df, cfg)
            case StageType.NORMALIZE:
                return self._normalize(df, cfg)
            case StageType.AGGREGATE:
                return self._aggregate(df, cfg)
            case StageType.DEDUPLICATE:
                return df.unique(subset=cfg.get("subset"), keep="first")
            case StageType.DERIVE:
                return self._derive(df, cfg)
            case StageType.MASK:
                return self._mask(df, cfg)
            case StageType.CUSTOM_SQL:
                return self._custom_sql(df, cfg)
            case _:
                logger.warning("unknown_stage_type", type=stage.stage_type)
                return df

    def _filter(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        expr_str = cfg.get("expression", "")
        if not expr_str:
            return df
        # Avalia expressão Polars segura: ex: "pl.col('age') > 18"
        local_ns: dict = {"pl": pl, "df": df}
        expr = eval(expr_str, {"__builtins__": {}}, local_ns)  # noqa: S307
        return df.filter(expr)

    def _rename(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        mapping: dict[str, str] = cfg.get("mapping", {})
        return df.rename({k: v for k, v in mapping.items() if k in df.columns})

    def _cast(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        type_map = {"int": pl.Int64, "float": pl.Float64, "str": pl.Utf8, "date": pl.Date, "bool": pl.Boolean}
        exprs = []
        for col, dtype_str in cfg.get("columns", {}).items():
            if col in df.columns and dtype_str in type_map:
                exprs.append(pl.col(col).cast(type_map[dtype_str], strict=False))
        return df.with_columns(exprs) if exprs else df

    def _normalize(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        method = cfg.get("method", "minmax")
        cols = cfg.get("columns") or [c for c in df.columns if df[c].dtype in (pl.Float64, pl.Int64)]
        exprs = []
        for col in cols:
            if col not in df.columns:
                continue
            if method == "minmax":
                min_v = df[col].min()
                max_v = df[col].max()
                if min_v is not None and max_v is not None and max_v != min_v:
                    exprs.append(((pl.col(col) - min_v) / (max_v - min_v)).alias(col))
            elif method == "zscore":
                mean = df[col].mean()
                std = df[col].std()
                if std and std > 0:
                    exprs.append(((pl.col(col) - mean) / std).alias(col))
        return df.with_columns(exprs) if exprs else df

    def _aggregate(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        group_by = cfg.get("group_by", [])
        aggs_cfg: list[dict] = cfg.get("aggregations", [])
        agg_map = {"sum": "sum", "mean": "mean", "count": "count", "min": "min", "max": "max", "std": "std"}
        exprs = []
        for agg in aggs_cfg:
            col = agg.get("column")
            fn = agg.get("function", "sum")
            alias = agg.get("alias", f"{col}_{fn}")
            if col and fn in agg_map:
                exprs.append(getattr(pl.col(col), fn)().alias(alias))
        if not group_by or not exprs:
            return df
        return df.group_by(group_by).agg(exprs)

    def _derive(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        for col_name, expr_str in cfg.get("columns", {}).items():
            local_ns: dict = {"pl": pl, "df": df}
            expr = eval(expr_str, {"__builtins__": {}}, local_ns)  # noqa: S307
            df = df.with_columns(expr.alias(col_name))
        return df

    def _mask(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        for col, mask_type in cfg.get("columns", {}).items():
            if col not in df.columns:
                continue
            if mask_type == "hash":
                df = df.with_columns(
                    pl.col(col).map_elements(
                        lambda v: xxhash.xxh32(str(v)).hexdigest() if v is not None else None,
                        return_dtype=pl.Utf8,
                    ).alias(col)
                )
            elif mask_type == "redact":
                df = df.with_columns(pl.lit("***REDACTED***").alias(col))
            elif mask_type == "partial":
                df = df.with_columns(
                    pl.col(col).str.slice(0, 3).add(pl.lit("****")).alias(col)
                )
        return df

    def _custom_sql(self, df: pl.DataFrame, cfg: dict) -> pl.DataFrame:
        import duckdb
        sql = cfg.get("sql", "SELECT * FROM df")
        con = duckdb.connect()
        con.register("df", df.to_arrow())
        result = con.execute(sql).fetchdf()
        return pl.from_pandas(result)


class PipelineExecutor:
    """Executa todos os estágios de uma pipeline sequencialmente."""

    def __init__(self):
        self.stage_executor = StageExecutor()

    def execute(
        self,
        df: pl.DataFrame,
        stages: list[PipelineStage],
        pipeline_id: str,
    ) -> PipelineExecutionResult:
        run_id = str(uuid.uuid4())
        schema_before = {c: str(df[c].dtype) for c in df.columns}
        result = PipelineExecutionResult(
            pipeline_id=pipeline_id,
            run_id=run_id,
            df_final=df,
            schema_before=schema_before,
            total_rows_input=len(df),
        )

        current_df = df
        with PerformanceLogger("pipeline_execution", {"pipeline_id": pipeline_id, "stages": len(stages)}):
            for stage in stages:
                if not stage.is_enabled:
                    logger.info("stage_skipped", stage=stage.name)
                    continue
                current_df, diff = self.stage_executor.execute(current_df, stage)
                result.stage_diffs.append(diff)
                if diff.error:
                    result.success = False
                    result.error = f"Estágio '{stage.name}' falhou: {diff.error}"
                    break

        result.df_final = current_df
        result.schema_after = {c: str(current_df[c].dtype) for c in current_df.columns}
        result.total_rows_output = len(current_df)
        return result


def _hash_df(df: pl.DataFrame) -> str:
    return xxhash.xxh64(df.write_csv().encode()).hexdigest()


def _sample_changes(df_before: pl.DataFrame, df_after: pl.DataFrame, n: int = 5) -> list[dict]:
    """Retorna amostra de linhas que mudaram entre os DataFrames."""
    common_cols = [c for c in df_before.columns if c in df_after.columns]
    if not common_cols or len(df_before) != len(df_after):
        return []
    changes = []
    for i in range(min(len(df_before), len(df_after), 100)):
        row_before = {c: df_before[c][i] for c in common_cols}
        row_after = {c: df_after[c][i] for c in common_cols}
        diffs = {c: {"before": row_before[c], "after": row_after[c]} for c in common_cols if row_before[c] != row_after[c]}
        if diffs:
            changes.append({"row": i, "changes": diffs})
        if len(changes) >= n:
            break
    return changes
