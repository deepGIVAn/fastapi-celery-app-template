from celery import Celery
from kombu import Queue

from app.config import settings

celery_app = Celery(
    "popbud",
    broker=settings.broker_url,
    backend=settings.result_backend,
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    task_track_started=True,
    task_soft_time_limit=settings.task_soft_time_limit,
    task_time_limit=settings.task_time_limit,
    result_expires=settings.result_expires,
    worker_max_tasks_per_child=50,
    broker_connection_retry_on_startup=True,
    imports=("app.tasks",),
    task_default_queue="default",
    task_queues=(
        Queue("default"),
        Queue("heavy"),
        Queue("light"),
    ),
    task_routes={
        "app.tasks.heavy_job": {"queue": "heavy"},
        "app.tasks.quick_job": {"queue": "light"},
    },
)

celery_app.autodiscover_tasks(["app"])
