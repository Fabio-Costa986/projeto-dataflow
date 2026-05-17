"""
Gerenciamento de arquivos brutos e processados no MinIO (S3-compatible).
"""
import io
import uuid
from minio import Minio
from minio.error import S3Error
import polars as pl

from app.core.config import settings
from app.core.logging import get_logger

logger = get_logger("ingestion.storage")


class StorageService:

    def __init__(self):
        self.client = Minio(
            settings.MINIO_ENDPOINT,
            access_key=settings.MINIO_ACCESS_KEY,
            secret_key=settings.MINIO_SECRET_KEY,
            secure=settings.MINIO_SECURE,
        )
        self._ensure_buckets()

    def _ensure_buckets(self) -> None:
        for bucket in (settings.MINIO_BUCKET_RAW, settings.MINIO_BUCKET_PROCESSED):
            if not self.client.bucket_exists(bucket):
                self.client.make_bucket(bucket)
                logger.info("bucket_created", bucket=bucket)

    def upload_raw(self, file_bytes: bytes, filename: str, job_id: uuid.UUID) -> str:
        """Faz upload do arquivo bruto e retorna o path no MinIO."""
        path = f"{job_id}/{filename}"
        self.client.put_object(
            settings.MINIO_BUCKET_RAW,
            path,
            io.BytesIO(file_bytes),
            length=len(file_bytes),
            content_type=self._guess_content_type(filename),
        )
        logger.info("raw_file_uploaded", path=path, size_bytes=len(file_bytes))
        return path

    def upload_parquet(self, df: pl.DataFrame, job_id: uuid.UUID, stage: str = "processed") -> str:
        """Serializa DataFrame como Parquet e salva no MinIO."""
        buf = io.BytesIO()
        df.write_parquet(buf)
        buf.seek(0)
        data = buf.read()
        path = f"{job_id}/{stage}.parquet"
        self.client.put_object(
            settings.MINIO_BUCKET_PROCESSED,
            path,
            io.BytesIO(data),
            length=len(data),
            content_type="application/octet-stream",
        )
        logger.info("parquet_uploaded", path=path, rows=len(df))
        return path

    def download(self, bucket: str, path: str) -> bytes:
        response = self.client.get_object(bucket, path)
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def load_parquet(self, path: str) -> pl.DataFrame:
        data = self.download(settings.MINIO_BUCKET_PROCESSED, path)
        return pl.read_parquet(io.BytesIO(data))

    def _guess_content_type(self, filename: str) -> str:
        ext = filename.rsplit(".", 1)[-1].lower()
        types = {
            "csv": "text/csv",
            "json": "application/json",
            "xml": "application/xml",
            "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            "pdf": "application/pdf",
            "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        }
        return types.get(ext, "application/octet-stream")
