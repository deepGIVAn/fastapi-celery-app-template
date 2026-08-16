import time
import uuid
from datetime import datetime, timezone

from celery.exceptions import SoftTimeLimitExceeded
from celery.utils.log import get_task_logger

from app.celery_app import celery_app
from app.db import sync_session
from app.models import Job, JobStatus
from app.progress import publish_progress

logger = get_task_logger(__name__)


def _update(session, job: Job, **fields) -> None:
    for k, v in fields.items():
        setattr(job, k, v)
    session.commit()


def _run_job(self, job_id: str, stages: list[tuple[str, int]]) -> dict | None:
    with sync_session() as session:
        job = session.get(Job, uuid.UUID(job_id))
        if job is None:
            logger.error("job %s not found", job_id)
            return None

        if job.status in {JobStatus.SUCCEEDED, JobStatus.CANCELLED}:
            logger.info("job %s already terminal, skipping", job_id)
            return None

        _update(
            session,
            job,
            status=JobStatus.RUNNING,
            task_id=self.request.id,
            started_at=datetime.now(timezone.utc),
            attempts=job.attempts + 1,
        )
        publish_progress(job_id, progress=0, stage="starting", status="RUNNING")

        try:
            for stage, pct in stages:
                time.sleep(job.payload.get("seconds_per_stage", 30))
                _update(session, job, progress=pct, stage=stage)
                publish_progress(job_id, progress=pct, stage=stage, status="RUNNING")
                self.update_state(state="PROGRESS", meta={"progress": pct, "stage": stage})

            result = {
                "rows_processed": 1234,
                "output_ref": f"s3://bucket/{job_id}.parquet",
            }

            _update(
                session,
                job,
                status=JobStatus.SUCCEEDED,
                progress=100,
                stage="done",
                result=result,
                finished_at=datetime.now(timezone.utc),
            )
            publish_progress(job_id, progress=100, stage="done", status="SUCCEEDED")
            return result

        except SoftTimeLimitExceeded:
            _update(
                session,
                job,
                status=JobStatus.FAILED,
                error="Exceeded soft time limit — partial work discarded",
                finished_at=datetime.now(timezone.utc),
            )
            publish_progress(
                job_id, progress=job.progress, stage="timeout", status="FAILED"
            )
            raise

        except Exception as exc:
            logger.exception("job %s failed", job_id)
            _update(
                session,
                job,
                status=JobStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
                finished_at=datetime.now(timezone.utc),
            )
            publish_progress(
                job_id, progress=job.progress, stage="failed", status="FAILED"
            )
            raise


@celery_app.task(
    bind=True,
    name="app.tasks.heavy_job",
    autoretry_for=(ConnectionError, TimeoutError),
    retry_backoff=True,
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=3,
)
def heavy_job(self, job_id: str):
    """The 4–10 minute work. Runs in a Celery worker process, not the API."""
    return _run_job(
        self,
        job_id,
        [
            ("loading input", 15),
            ("transforming", 45),
            ("aggregating", 75),
            ("writing output", 95),
        ],
    )


@celery_app.task(
    bind=True,
    name="app.tasks.quick_job",
    autoretry_for=(ConnectionError, TimeoutError),
    retry_backoff=True,
    retry_backoff_max=60,
    retry_jitter=True,
    max_retries=3,
)
def quick_job(self, job_id: str):
    """Short work routed to the light queue."""
    return _run_job(
        self,
        job_id,
        [
            ("processing", 50),
            ("finishing", 90),
        ],
    )
