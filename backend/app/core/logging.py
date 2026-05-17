import structlog
import logging
import time
from typing import Any
from .config import settings


def configure_logging() -> None:
    log_level = logging.DEBUG if settings.DEBUG else logging.INFO

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.stdlib.add_logger_name,
            structlog.processors.StackInfoRenderer(),
            structlog.dev.ConsoleRenderer() if settings.DEBUG else structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
    )


def get_logger(name: str) -> Any:
    return structlog.get_logger(name)


class PerformanceLogger:
    """Context manager para logar performance de operações críticas."""

    def __init__(self, operation: str, metadata: dict | None = None):
        self.operation = operation
        self.metadata = metadata or {}
        self.logger = get_logger("performance")
        self.start_time: float = 0.0

    def __enter__(self):
        self.start_time = time.perf_counter()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        elapsed_ms = (time.perf_counter() - self.start_time) * 1000
        self.logger.info(
            "operation_completed",
            operation=self.operation,
            elapsed_ms=round(elapsed_ms, 2),
            success=exc_type is None,
            **self.metadata,
        )
