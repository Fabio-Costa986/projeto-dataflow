"""
Observabilidade: métricas de qualidade de dados gravadas no ClickHouse.
Permite dashboards e alertas de data quality ao longo do tempo.
"""
from datetime import datetime, timezone
from typing import Any
import clickhouse_connect

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger("observability.metrics")

INIT_SQL = """
CREATE TABLE IF NOT EXISTS job_metrics (
    job_id           String,
    job_type         String,
    data_source_id   String,
    pipeline_id      String,
    status           String,
    total_rows       Int64,
    error_rows       Int64,
    duration_seconds Float64,
    quality_score    Float64,
    outliers_found   Int64,
    nulls_found      Int64,
    duplicates_found Int64,
    recorded_at      DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (recorded_at, job_type);

CREATE TABLE IF NOT EXISTS column_quality (
    job_id       String,
    column_name  String,
    dtype        String,
    null_pct     Float64,
    unique_count Int64,
    min_val      String,
    max_val      String,
    mean_val     Float64,
    std_val      Float64,
    recorded_at  DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (recorded_at, column_name);

CREATE TABLE IF NOT EXISTS pipeline_stage_metrics (
    run_id       String,
    pipeline_id  String,
    stage_id     String,
    stage_name   String,
    stage_type   String,
    rows_before  Int64,
    rows_after   Int64,
    rows_removed Int64,
    duration_ms  Float64,
    has_error    UInt8,
    recorded_at  DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (recorded_at, pipeline_id);

CREATE TABLE IF NOT EXISTS api_request_logs (
    request_id   String,
    method       String,
    path         String,
    status_code  Int32,
    duration_ms  Float64,
    user_id      String,
    recorded_at  DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (recorded_at, path);
"""


class ObservabilityService:

    def __init__(self):
        self.client = clickhouse_connect.get_client(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_PORT,
            database=settings.CLICKHOUSE_DB,
            username=settings.CLICKHOUSE_USER,
            password=settings.CLICKHOUSE_PASSWORD,
        )
        self._initialized = False

    def initialize_schema(self) -> None:
        """Cria as tabelas no ClickHouse na primeira execução."""
        for statement in INIT_SQL.strip().split(";"):
            stmt = statement.strip()
            if stmt:
                self.client.command(stmt)
        self._initialized = True
        logger.info("clickhouse_schema_initialized")

    def record_job_metrics(self, metrics: dict[str, Any]) -> None:
        self.client.insert(
            "job_metrics",
            [[
                str(metrics.get("job_id", "")),
                str(metrics.get("job_type", "")),
                str(metrics.get("data_source_id", "")),
                str(metrics.get("pipeline_id", "")),
                str(metrics.get("status", "")),
                int(metrics.get("total_rows", 0)),
                int(metrics.get("error_rows", 0)),
                float(metrics.get("duration_seconds", 0.0)),
                float(metrics.get("quality_score", 0.0)),
                int(metrics.get("outliers_found", 0)),
                int(metrics.get("nulls_found", 0)),
                int(metrics.get("duplicates_found", 0)),
            ]],
            column_names=[
                "job_id", "job_type", "data_source_id", "pipeline_id", "status",
                "total_rows", "error_rows", "duration_seconds", "quality_score",
                "outliers_found", "nulls_found", "duplicates_found",
            ],
        )

    def record_column_quality(self, job_id: str, column_stats: dict[str, dict]) -> None:
        rows = []
        for col_name, stats in column_stats.items():
            rows.append([
                job_id, col_name,
                str(stats.get("dtype", "")),
                float(stats.get("null_pct", 0.0)),
                int(stats.get("unique_count", 0)),
                str(stats.get("min", "")),
                str(stats.get("max", "")),
                float(stats.get("mean", 0.0) or 0.0),
                float(stats.get("std", 0.0) or 0.0),
            ])
        if rows:
            self.client.insert(
                "column_quality",
                rows,
                column_names=["job_id", "column_name", "dtype", "null_pct", "unique_count", "min_val", "max_val", "mean_val", "std_val"],
            )

    def record_pipeline_stage_metrics(self, run_id: str, pipeline_id: str, stage_diffs: list) -> None:
        rows = []
        for diff in stage_diffs:
            rows.append([
                run_id, pipeline_id,
                diff.stage_id, diff.stage_name, diff.stage_type,
                diff.rows_before, diff.rows_after, diff.rows_removed,
                diff.duration_ms, 1 if diff.error else 0,
            ])
        if rows:
            self.client.insert(
                "pipeline_stage_metrics",
                rows,
                column_names=["run_id", "pipeline_id", "stage_id", "stage_name", "stage_type", "rows_before", "rows_after", "rows_removed", "duration_ms", "has_error"],
            )

    def get_quality_trend(self, data_source_id: str, days: int = 30) -> list[dict]:
        result = self.client.query(
            f"""
            SELECT
                toDate(recorded_at) as date,
                avg(quality_score)  as avg_quality,
                sum(total_rows)     as total_rows,
                sum(outliers_found) as total_outliers
            FROM job_metrics
            WHERE data_source_id = '{{source_id}}'
              AND recorded_at >= now() - INTERVAL {days} DAY
            GROUP BY date
            ORDER BY date
            """,
            parameters={"source_id": data_source_id},
        )
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    def get_column_drift(self, column_name: str, days: int = 30) -> list[dict]:
        result = self.client.query(
            f"""
            SELECT
                toDate(recorded_at) as date,
                avg(null_pct)       as avg_null_pct,
                avg(mean_val)       as avg_mean,
                avg(std_val)        as avg_std
            FROM column_quality
            WHERE column_name = '{{col}}'
              AND recorded_at >= now() - INTERVAL {days} DAY
            GROUP BY date
            ORDER BY date
            """,
            parameters={"col": column_name},
        )
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    def get_pipeline_performance(self, pipeline_id: str) -> list[dict]:
        result = self.client.query(
            """
            SELECT
                stage_name,
                avg(duration_ms)  as avg_duration_ms,
                avg(rows_removed) as avg_rows_removed,
                sum(has_error)    as total_errors,
                count()           as total_runs
            FROM pipeline_stage_metrics
            WHERE pipeline_id = {pipeline_id:String}
            GROUP BY stage_name
            ORDER BY avg_duration_ms DESC
            """,
            parameters={"pipeline_id": pipeline_id},
        )
        return [dict(zip(result.column_names, row)) for row in result.result_rows]
