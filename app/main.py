import uuid
from contextlib import asynccontextmanager

import anyio
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery_app import celery_app
from app.db import async_engine, get_session
from app.models import Job, JobStatus
from app.progress import subscribe_progress
from app.schemas import JobAccepted, JobCreate, JobRead
from app.tasks import heavy_job, quick_job


@asynccontextmanager
async def lifespan(app: FastAPI):
    anyio.to_thread.current_default_thread_limiter().total_tokens = 100
    yield
    await async_engine.dispose()


app = FastAPI(title="Popbud Long-Running Tasks", lifespan=lifespan)


def _job_read(job: Job) -> JobRead:
    return JobRead(
        job_id=job.id,
        status=job.status.value,
        progress=job.progress,
        stage=job.stage,
        attempts=job.attempts,
        result=job.result,
        error=job.error,
        created_at=job.created_at,
        started_at=job.started_at,
        finished_at=job.finished_at,
    )


@app.get("/health")
async def health():
    """Must stay fast under full load. If this degrades, something blocks the loop."""
    return {"status": "ok"}


@app.get("/health/deep")
async def health_deep(session: AsyncSession = Depends(get_session)):
    await session.execute(select(1))
    ping = celery_app.control.ping(timeout=0.5) or []
    return {"db": "ok", "workers": len(ping)}


@app.post("/jobs", response_model=JobAccepted, status_code=202)
async def create_job(body: JobCreate, session: AsyncSession = Depends(get_session)):
    if body.idempotency_key:
        existing = await session.scalar(
            select(Job).where(Job.idempotency_key == body.idempotency_key)
        )
        if existing:
            return JobAccepted(
                job_id=existing.id,
                status=existing.status.value,
                poll_url=f"/jobs/{existing.id}",
                stream_url=f"/jobs/{existing.id}/stream",
            )

    job = Job(
        job_type=body.job_type,
        payload=body.payload,
        idempotency_key=body.idempotency_key,
        status=JobStatus.QUEUED,
    )
    session.add(job)
    await session.commit()
    await session.refresh(job)

    task = quick_job if body.job_type == "light" else heavy_job
    task.apply_async(args=[str(job.id)], task_id=str(uuid.uuid4()))

    return JobAccepted(
        job_id=job.id,
        status=job.status.value,
        poll_url=f"/jobs/{job.id}",
        stream_url=f"/jobs/{job.id}/stream",
    )


@app.get("/jobs/{job_id}", response_model=JobRead)
async def get_job(
    job_id: uuid.UUID,
    response: Response,
    session: AsyncSession = Depends(get_session),
):
    job = await session.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")

    if job.status in {JobStatus.QUEUED, JobStatus.RUNNING}:
        response.headers["Retry-After"] = "5"

    return _job_read(job)


@app.get("/jobs/{job_id}/stream")
async def stream_job(job_id: uuid.UUID, session: AsyncSession = Depends(get_session)):
    job = await session.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")

    async def event_source():
        async for payload in subscribe_progress(str(job_id)):
            yield f"data: {payload}\n\n"

    return StreamingResponse(
        event_source(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/jobs/{job_id}/cancel", status_code=202)
async def cancel_job(job_id: uuid.UUID, session: AsyncSession = Depends(get_session)):
    job = await session.get(Job, job_id)
    if job is None:
        raise HTTPException(404, "job not found")
    if job.status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.CANCELLED}:
        raise HTTPException(409, f"job already {job.status.value}")

    if job.task_id:
        celery_app.control.revoke(job.task_id, terminate=True, signal="SIGTERM")

    job.status = JobStatus.CANCELLED
    await session.commit()
    return {"job_id": str(job_id), "status": "CANCELLED"}


@app.get("/jobs", response_model=list[JobRead])
async def list_jobs(limit: int = 50, session: AsyncSession = Depends(get_session)):
    rows = await session.scalars(select(Job).order_by(Job.created_at.desc()).limit(limit))
    return [_job_read(j) for j in rows]
