from celery import Celery
from app.core.config import settings

celery_app = Celery(
    "dataflow",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=["app.workers.tasks"],
)

celery_app.conf.update(
    task_serializer=settings.CELERY_TASK_SERIALIZER,
    result_serializer="json",
    accept_content=["json"],
    task_track_started=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,  # fair dispatch para tasks pesadas
    task_routes={
        "app.workers.tasks.run_ingestion": {"queue": "ingestion"},
        "app.workers.tasks.run_treatment": {"queue": "treatment"},
        "app.workers.tasks.run_pipeline": {"queue": "pipeline"},
        "app.workers.tasks.run_full_job": {"queue": "full"},
    },
    beat_schedule={},
)
