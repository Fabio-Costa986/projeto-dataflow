"""
Exporta DataFrame processado para data warehouses.
Suporta: PostgreSQL, ClickHouse, BigQuery, Snowflake, Redshift, Parquet/S3.
"""
import polars as pl
from typing import Any

from app.core.logging import get_logger, PerformanceLogger

logger = get_logger("pipeline.warehouse")


class WarehouseExporter:

    SUPPORTED = {"postgres", "clickhouse", "bigquery", "snowflake", "redshift", "parquet", "delta"}

    def export(self, df: pl.DataFrame, config: dict[str, Any]) -> dict:
        target = config.get("target", "").lower()
        if target not in self.SUPPORTED:
            raise ValueError(f"Target não suportado: {target}. Use: {self.SUPPORTED}")

        with PerformanceLogger("warehouse_export", {"target": target, "rows": len(df)}):
            match target:
                case "postgres":
                    return self._to_postgres(df, config)
                case "clickhouse":
                    return self._to_clickhouse(df, config)
                case "bigquery":
                    return self._to_bigquery(df, config)
                case "snowflake":
                    return self._to_snowflake(df, config)
                case "parquet":
                    return self._to_parquet(df, config)
                case _:
                    raise NotImplementedError(f"Exporter {target} em desenvolvimento")

    def _to_postgres(self, df: pl.DataFrame, cfg: dict) -> dict:
        import sqlalchemy as sa
        engine = sa.create_engine(cfg["connection_string"])
        pandas_df = df.to_pandas()
        pandas_df.to_sql(
            name=cfg["table"],
            con=engine,
            schema=cfg.get("schema", "public"),
            if_exists=cfg.get("if_exists", "append"),
            index=False,
            chunksize=cfg.get("chunk_size", 5000),
            method="multi",
        )
        logger.info("exported_to_postgres", table=cfg["table"], rows=len(df))
        return {"rows_written": len(df), "table": cfg["table"]}

    def _to_clickhouse(self, df: pl.DataFrame, cfg: dict) -> dict:
        import clickhouse_connect
        client = clickhouse_connect.get_client(
            host=cfg["host"],
            port=cfg.get("port", 8123),
            username=cfg.get("username", "default"),
            password=cfg.get("password", ""),
            database=cfg.get("database", "default"),
        )
        client.insert_df(cfg["table"], df.to_pandas())
        logger.info("exported_to_clickhouse", table=cfg["table"], rows=len(df))
        return {"rows_written": len(df), "table": cfg["table"]}

    def _to_bigquery(self, df: pl.DataFrame, cfg: dict) -> dict:
        try:
            from google.cloud import bigquery
            import pandas_gbq
        except ImportError:
            raise ImportError("Instale: pip install google-cloud-bigquery pandas-gbq")
        pandas_gbq.to_gbq(
            df.to_pandas(),
            destination_table=cfg["table"],
            project_id=cfg["project_id"],
            if_exists=cfg.get("if_exists", "append"),
            credentials=cfg.get("credentials"),
        )
        logger.info("exported_to_bigquery", table=cfg["table"], rows=len(df))
        return {"rows_written": len(df), "table": cfg["table"]}

    def _to_snowflake(self, df: pl.DataFrame, cfg: dict) -> dict:
        try:
            from snowflake.connector.pandas_tools import write_pandas
            import snowflake.connector
        except ImportError:
            raise ImportError("Instale: pip install snowflake-connector-python")
        conn = snowflake.connector.connect(
            user=cfg["user"],
            password=cfg["password"],
            account=cfg["account"],
            warehouse=cfg.get("warehouse"),
            database=cfg.get("database"),
            schema=cfg.get("schema", "PUBLIC"),
        )
        success, _, nrows, _ = write_pandas(conn, df.to_pandas(), cfg["table"].upper())
        logger.info("exported_to_snowflake", table=cfg["table"], rows=nrows, success=success)
        return {"rows_written": nrows, "table": cfg["table"]}

    def _to_parquet(self, df: pl.DataFrame, cfg: dict) -> dict:
        path = cfg.get("path", f"/tmp/{cfg.get('table', 'output')}.parquet")
        df.write_parquet(path, compression="zstd")
        logger.info("exported_to_parquet", path=path, rows=len(df))
        return {"rows_written": len(df), "path": path}

    def generate_ddl(self, df: pl.DataFrame, table_name: str, target: str = "postgres") -> str:
        """Gera DDL CREATE TABLE baseado no schema do DataFrame."""
        type_map_pg = {
            "Int64": "BIGINT", "Int32": "INTEGER", "Float64": "DOUBLE PRECISION",
            "Float32": "REAL", "Utf8": "TEXT", "Boolean": "BOOLEAN",
            "Date": "DATE", "Datetime": "TIMESTAMP", "Duration": "INTERVAL",
        }
        type_map_ch = {
            "Int64": "Int64", "Int32": "Int32", "Float64": "Float64",
            "Float32": "Float32", "Utf8": "String", "Boolean": "UInt8",
            "Date": "Date", "Datetime": "DateTime",
        }
        type_map = type_map_pg if target == "postgres" else type_map_ch

        cols = []
        for col in df.columns:
            dtype_str = str(df[col].dtype).split("(")[0]
            sql_type = type_map.get(dtype_str, "TEXT")
            null = "NULL" if df[col].null_count() > 0 else "NOT NULL"
            cols.append(f"  {col} {sql_type} {null}")

        return f"CREATE TABLE IF NOT EXISTS {table_name} (\n" + ",\n".join(cols) + "\n);"
