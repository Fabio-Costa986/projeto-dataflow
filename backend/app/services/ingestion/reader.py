"""
Leitura unificada de múltiplos formatos de arquivo.
Todos os readers retornam polars.DataFrame + schema inferido.
"""
import io
import json
import xmltodict
import polars as pl
import pdfplumber
import docx
from pathlib import Path
from typing import Any

from app.core.logging import get_logger, PerformanceLogger
from app.core.config import settings

logger = get_logger("ingestion.reader")


class SchemaInferrer:
    """Infere e normaliza o schema de um DataFrame Polars."""

    @staticmethod
    def infer(df: pl.DataFrame) -> dict[str, Any]:
        schema: dict[str, Any] = {
            "columns": [],
            "total_rows": len(df),
            "total_columns": len(df.columns),
        }
        for col in df.columns:
            series = df[col]
            col_info: dict[str, Any] = {
                "name": col,
                "dtype": str(series.dtype),
                "null_count": series.null_count(),
                "null_pct": round(series.null_count() / max(len(series), 1) * 100, 2),
                "unique_count": series.n_unique(),
            }
            if series.dtype in (pl.Int64, pl.Float64, pl.Int32, pl.Float32):
                col_info.update({
                    "min": series.min(),
                    "max": series.max(),
                    "mean": round(series.mean() or 0.0, 4),
                    "std": round(series.std() or 0.0, 4),
                })
            schema["columns"].append(col_info)
        return schema


class DataReader:
    """Lê qualquer formato suportado e retorna DataFrame + schema."""

    SUPPORTED_EXTENSIONS = {
        ".csv", ".tsv",
        ".xlsx", ".xls",
        ".xml",
        ".json", ".jsonl",
        ".pdf",
        ".docx", ".doc",
        ".parquet",
    }

    def read(self, file_bytes: bytes, filename: str, options: dict | None = None) -> tuple[pl.DataFrame, dict]:
        options = options or {}
        ext = Path(filename).suffix.lower()

        with PerformanceLogger("file_read", {"filename": filename, "size_bytes": len(file_bytes)}):
            match ext:
                case ".csv":
                    df = self._read_csv(file_bytes, options)
                case ".tsv":
                    df = self._read_csv(file_bytes, {**options, "separator": "\t"})
                case ".xlsx" | ".xls":
                    df = self._read_excel(file_bytes, options)
                case ".xml":
                    df = self._read_xml(file_bytes, options)
                case ".json":
                    df = self._read_json(file_bytes, options)
                case ".jsonl":
                    df = self._read_jsonl(file_bytes, options)
                case ".pdf":
                    df = self._read_pdf(file_bytes, options)
                case ".docx" | ".doc":
                    df = self._read_word(file_bytes, options)
                case ".parquet":
                    df = pl.read_parquet(io.BytesIO(file_bytes))
                case _:
                    raise ValueError(f"Formato não suportado: {ext}")

        schema = SchemaInferrer.infer(df)
        logger.info("file_read_complete", filename=filename, rows=len(df), columns=len(df.columns))
        return df, schema

    def _read_csv(self, data: bytes, opts: dict) -> pl.DataFrame:
        return pl.read_csv(
            io.BytesIO(data),
            separator=opts.get("separator", ","),
            encoding=opts.get("encoding", "utf8-lossy"),
            infer_schema_length=10000,
            null_values=opts.get("null_values", ["", "NULL", "null", "N/A", "n/a", "NA"]),
            truncate_ragged_lines=True,
            ignore_errors=True,
        )

    def _read_excel(self, data: bytes, opts: dict) -> pl.DataFrame:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(data), data_only=True)
        sheet_name = opts.get("sheet") or wb.sheetnames[0]
        ws = wb[sheet_name]
        rows = list(ws.iter_rows(values_only=True))
        if not rows:
            return pl.DataFrame()
        headers = [str(h) if h is not None else f"col_{i}" for i, h in enumerate(rows[0])]
        data_rows = [dict(zip(headers, row)) for row in rows[1:]]
        return pl.from_dicts(data_rows)

    def _read_xml(self, data: bytes, opts: dict) -> pl.DataFrame:
        parsed = xmltodict.parse(data.decode("utf-8", errors="replace"))
        # Tenta encontrar a lista de registros automaticamente
        root_key = list(parsed.keys())[0]
        content = parsed[root_key]
        record_key = opts.get("record_key")
        if record_key and record_key in content:
            records = content[record_key]
        else:
            # Descobre a primeira lista
            records = next(
                (v for v in content.values() if isinstance(v, list)),
                [content]
            )
        if isinstance(records, dict):
            records = [records]
        return pl.from_dicts(records)

    def _read_json(self, data: bytes, opts: dict) -> pl.DataFrame:
        parsed = json.loads(data.decode("utf-8"))
        if isinstance(parsed, list):
            return pl.from_dicts(parsed)
        if isinstance(parsed, dict):
            # Tenta encontrar array aninhado
            for v in parsed.values():
                if isinstance(v, list) and v and isinstance(v[0], dict):
                    return pl.from_dicts(v)
            return pl.from_dicts([parsed])
        raise ValueError("JSON precisa ser um array de objetos ou objeto com array aninhado")

    def _read_jsonl(self, data: bytes, opts: dict) -> pl.DataFrame:
        lines = [json.loads(line) for line in data.decode("utf-8").splitlines() if line.strip()]
        return pl.from_dicts(lines)

    def _read_pdf(self, data: bytes, opts: dict) -> pl.DataFrame:
        rows: list[dict] = []
        with pdfplumber.open(io.BytesIO(data)) as pdf:
            for page_num, page in enumerate(pdf.pages, start=1):
                tables = page.extract_tables()
                for table in tables:
                    if not table:
                        continue
                    headers = [str(h or f"col_{i}") for i, h in enumerate(table[0])]
                    for row in table[1:]:
                        rows.append({**dict(zip(headers, row)), "_pdf_page": page_num})
                if not tables:
                    # Extrai texto como coluna única se não houver tabelas
                    text = page.extract_text() or ""
                    for line in text.splitlines():
                        if line.strip():
                            rows.append({"text": line.strip(), "_pdf_page": page_num})
        return pl.from_dicts(rows) if rows else pl.DataFrame({"text": [], "_pdf_page": []})

    def _read_word(self, data: bytes, opts: dict) -> pl.DataFrame:
        doc = docx.Document(io.BytesIO(data))
        rows: list[dict] = []
        # Tabelas do Word
        for table in doc.tables:
            if not table.rows:
                continue
            headers = [cell.text.strip() or f"col_{i}" for i, cell in enumerate(table.rows[0].cells)]
            for row in table.rows[1:]:
                rows.append(dict(zip(headers, [c.text.strip() for c in row.cells])))
        # Se não há tabelas, extrai parágrafos
        if not rows:
            for i, para in enumerate(doc.paragraphs):
                if para.text.strip():
                    rows.append({"paragraph_index": i, "text": para.text.strip()})
        return pl.from_dicts(rows) if rows else pl.DataFrame()
