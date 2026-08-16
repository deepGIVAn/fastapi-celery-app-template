# FastAPI + Celery + Redis + Postgres — Long-Running Task Architecture

A complete, runnable reference for offloading 4–10 minute jobs out of the request cycle so your API stays responsive for 100+ concurrent users.

Copy this whole structure into an empty folder, run `docker compose up --build`, and you have a working demo you can load-test before touching your real codebase.

---

## 1. The architecture

```
                    ┌──────────────────────────────────────┐
                    │  Client (browser / mobile / service) │
                    └───────────────┬──────────────────────┘
                                    │
              POST /jobs  ──────────┤ 202 Accepted + job_id   (< 50ms)
              GET  /jobs/{id} ──────┤ status + progress
              GET  /jobs/{id}/stream┤ SSE live updates
                                    │
                    ┌───────────────▼──────────────────────┐
                    │  FastAPI (Gunicorn + Uvicorn workers)│
                    │  - never blocks the event loop        │
                    │  - writes Job row, enqueues task      │
                    └───────┬──────────────────┬───────────┘
                            │                  │
                  ┌─────────▼──────┐   ┌───────▼─────────┐
                  │ Redis (broker) │   │ Postgres        │
                  │ + result backend│   │ (job records =  │
                  │ + pub/sub       │   │  source of truth)│
                  └─────────┬──────┘   └───────▲─────────┘
                            │                  │
                    ┌───────▼──────────────────┴───────────┐
                    │  Celery workers (prefork, N=cores)    │
                    │  - the 4–10 min work lives here       │
                    │  - publishes progress to Redis        │
                    └───────────────────────────────────────┘
                                    │
                    ┌───────────────▼──────────────────────┐
                    │  Flower :5555  (queue depth, timings)│
                    └──────────────────────────────────────┘
```

### Why each piece exists

| Component | Job | Why not skip it |
|---|---|---|
| **FastAPI (async)** | Accept, validate, enqueue, report | Handles thousands of open connections — *only* if nothing blocks the loop |
| **Redis** | Message broker + result backend + pub/sub for progress | Celery needs a broker; Redis doubles as your progress channel |
| **Postgres** | Durable job records | Redis results expire and can be evicted. Your job history should survive a Redis flush |
| **Celery workers** | Run the slow work in separate processes | Prefork sidesteps the GIL — real parallelism for CPU-bound work |
| **Flower** | Observability | Without queue-depth visibility you're guessing at worker counts |

### The contract

1. `POST /jobs` writes a `Job` row (`status=QUEUED`), enqueues a Celery task, returns `202` with `job_id`. **Never** waits for the work.
2. Worker picks it up, sets `RUNNING`, does the work, publishes progress, writes `SUCCEEDED`/`FAILED`.
3. Client polls `GET /jobs/{id}` every 3–5s, or subscribes to `GET /jobs/{id}/stream` for SSE.
4. Large results go to object storage / a blob column — only a **reference** goes in Redis.

---

## 2. Project structure

```
fastapi-celery-demo/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env
├── alembic.ini                 # optional, see §9
├── app/
│   ├── __init__.py
│   ├── main.py                 # FastAPI app + routes
│   ├── config.py               # pydantic-settings
│   ├── db.py                   # async engine (API) + sync engine (worker)
│   ├── models.py               # Job table
│   ├── schemas.py              # request/response models
│   ├── celery_app.py           # Celery instance + config
│   ├── tasks.py                # the slow work
│   └── progress.py             # Redis pub/sub helpers
└── loadtest/
    ├── submit.js               # k6: burst of submissions
    └── mixed.js                # k6: submissions + health under load
```

---

## 3. Dependencies

**`requirements.txt`**

```txt
fastapi==0.115.6
uvicorn[standard]==0.34.0
gunicorn==23.0.0
celery[redis]==5.4.0
redis==5.2.1
sqlalchemy[asyncio]==2.0.36
asyncpg==0.30.0
psycopg2-binary==2.9.10
alembic==1.14.0
pydantic==2.10.4
pydantic-settings==2.7.0
flower==2.0.1
python-json-logger==3.2.1
tenacity==9.0.0
```

> Two Postgres drivers on purpose: `asyncpg` for the async API, `psycopg2` for the sync Celery workers. Don't try to run async SQLAlchemy inside prefork Celery — it's a known source of "event loop is closed" pain.

---

## 4. Configuration

**`.env`**

```env
# --- API ---
API_WORKERS=4
LOG_LEVEL=INFO

# --- Postgres ---
POSTGRES_USER=demo
POSTGRES_PASSWORD=demo
POSTGRES_DB=demo
POSTGRES_HOST=postgres
POSTGRES_PORT=5432

# --- Redis ---
REDIS_HOST=redis
REDIS_PORT=6379
CELERY_BROKER_DB=0
CELERY_RESULT_DB=1
PROGRESS_DB=2

# --- Celery tuning ---
CELERY_CONCURRENCY=4
TASK_SOFT_TIME_LIMIT=840     # 14 min — raises SoftTimeLimitExceeded
TASK_TIME_LIMIT=900          # 15 min — SIGKILL
RESULT_EXPIRES=86400         # 24h
```

**`app/config.py`**

```python
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    log_level: str = "INFO"

    postgres_user: str = "demo"
    postgres_password: str = "demo"
    postgres_db: str = "demo"
    postgres_host: str = "postgres"
    postgres_port: int = 5432

    redis_host: str = "redis"
    redis_port: int = 6379
    celery_broker_db: int = 0
    celery_result_db: int = 1
    progress_db: int = 2

    celery_concurrency: int = 4
    task_soft_time_limit: int = 840
    task_time_limit: int = 900
    result_expires: int = 86400

    @property
    def async_db_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def sync_db_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def redis_url(self, db: int) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{db}"

    @property
    def broker_url(self) -> str:
        return self.redis_url(self.celery_broker_db)

    @property
    def result_backend(self) -> str:
        return self.redis_url(self.celery_result_db)

    @property
    def progress_url(self) -> str:
        return self.redis_url(self.progress_db)


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
```

---

## 5. Database layer

**`app/models.py`**

```python
import enum
import uuid
from datetime import datetime

from sqlalchemy import String, Text, DateTime, Integer, Enum as SAEnum, func
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class JobStatus(str, enum.Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    task_id: Mapped[str | None] = mapped_column(String(64), index=True)

    # Idempotency: same key = same job, no duplicate work.
    idempotency_key: Mapped[str | None] = mapped_column(
        String(128), unique=True, index=True
    )

    job_type: Mapped[str] = mapped_column(String(64), index=True)
    status: Mapped[JobStatus] = mapped_column(
        SAEnum(JobStatus, name="job_status"),
        default=JobStatus.QUEUED,
        index=True,
    )

    payload: Mapped[dict] = mapped_column(JSONB, default=dict)
    result: Mapped[dict | None] = mapped_column(JSONB)
    error: Mapped[str | None] = mapped_column(Text)

    progress: Mapped[int] = mapped_column(Integer, default=0)   # 0–100
    stage: Mapped[str | None] = mapped_column(String(128))
    attempts: Mapped[int] = mapped_column(Integer, default=0)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
```

**`app/db.py`**

```python
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.config import settings

# ---------- async: used by FastAPI ----------
async_engine = create_async_engine(
    settings.async_db_url,
    pool_size=10,
    max_overflow=5,
    pool_pre_ping=True,
    pool_recycle=1800,
    echo=False,
)
AsyncSessionLocal = async_sessionmaker(async_engine, expire_on_commit=False)


async def get_session():
    async with AsyncSessionLocal() as session:
        yield session


# ---------- sync: used by Celery workers ----------
sync_engine = create_engine(
    settings.sync_db_url,
    pool_size=5,
    max_overflow=2,
    pool_pre_ping=True,
    pool_recycle=1800,
)
SyncSessionLocal = sessionmaker(sync_engine, expire_on_commit=False)


@contextmanager
def sync_session():
    session = SyncSessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
```

### Connection math — do this before you deploy

```
API pool     = api_workers × (pool_size + max_overflow)
             = 4 × (10 + 5) = 60

Worker pool  = worker_processes × concurrency × (pool_size + max_overflow)
             = 2 × 4 × (5 + 2) = 56

Total        = 116   ← exceeds Postgres default max_connections (100)
```

Fix one of three ways: lower the pools, raise `max_connections`, or (best for production) put **PgBouncer** in transaction mode in front of Postgres. For the demo, the numbers above are already tuned down to fit.

---

## 6. Celery setup

**`app/celery_app.py`**

```python
from celery import Celery
from kombu import Queue

from app.config import settings

celery_app = Celery("demo", broker=settings.broker_url, backend=settings.result_backend)

celery_app.conf.update(
    # ---- serialization ----
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,

    # ---- reliability ----
    task_acks_late=True,               # ack AFTER completion; requeue on worker crash
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,      # CRITICAL for long tasks — see note below
    task_track_started=True,

    # ---- limits ----
    task_soft_time_limit=settings.task_soft_time_limit,
    task_time_limit=settings.task_time_limit,
    result_expires=settings.result_expires,

    # ---- hygiene ----
    worker_max_tasks_per_child=50,     # recycle to contain memory leaks
    broker_connection_retry_on_startup=True,

    # ---- routing: never let a 10-min job starve a 2-sec job ----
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
```

> **`worker_prefetch_multiplier=1` is the single most important line here.** Default is 4, meaning each worker slot grabs 4 tasks up front. With 10-minute jobs, a worker sits on 3 untouched tasks for 30 minutes while other workers idle. Set it to 1 and tasks are pulled one at a time.

> **Separate queues matter too.** If a fast task lands behind twenty 10-minute jobs in the same queue, it waits hours. Route by duration and give each queue its own worker pool.

**`app/progress.py`**

```python
import json

import redis
import redis.asyncio as aioredis

from app.config import settings

# sync client — workers publish
_sync_redis = redis.from_url(settings.progress_url, decode_responses=True)


def channel(job_id: str) -> str:
    return f"job:progress:{job_id}"


def publish_progress(job_id: str, *, progress: int, stage: str, status: str) -> None:
    payload = json.dumps(
        {"job_id": job_id, "progress": progress, "stage": stage, "status": status}
    )
    _sync_redis.publish(channel(job_id), payload)
    # Snapshot with TTL so a late subscriber sees current state immediately.
    _sync_redis.setex(f"job:snapshot:{job_id}", 3600, payload)


async def subscribe_progress(job_id: str):
    """Async generator yielding progress events for SSE."""
    client = aioredis.from_url(settings.progress_url, decode_responses=True)
    pubsub = client.pubsub()
    await pubsub.subscribe(channel(job_id))

    snapshot = await client.get(f"job:snapshot:{job_id}")
    if snapshot:
        yield snapshot

    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                yield message["data"]
                data = json.loads(message["data"])
                if data["status"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                    break
    finally:
        await pubsub.unsubscribe(channel(job_id))
        await pubsub.aclose()
        await client.aclose()
```

**`app/tasks.py`**

```python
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


@celery_app.task(
    bind=True,
    name="app.tasks.heavy_job",
    autoretry_for=(ConnectionError, TimeoutError),
    retry_backoff=True,          # 1s, 2s, 4s, 8s …
    retry_backoff_max=300,
    retry_jitter=True,
    max_retries=3,
)
def heavy_job(self, job_id: str):
    """The 4–10 minute work. Runs in a Celery worker process, not the API."""
    with sync_session() as session:
        job = session.get(Job, uuid.UUID(job_id))
        if job is None:
            logger.error("job %s not found", job_id)
            return

        if job.status in {JobStatus.SUCCEEDED, JobStatus.CANCELLED}:
            logger.info("job %s already terminal, skipping", job_id)   # idempotency
            return

        _update(
            session, job,
            status=JobStatus.RUNNING,
            task_id=self.request.id,
            started_at=datetime.now(timezone.utc),
            attempts=job.attempts + 1,
        )
        publish_progress(job_id, progress=0, stage="starting", status="RUNNING")

        try:
            stages = [
                ("loading input", 15),
                ("transforming", 45),
                ("aggregating", 75),
                ("writing output", 95),
            ]
            for stage, pct in stages:
                # ---- replace this block with your real work ----
                time.sleep(job.payload.get("seconds_per_stage", 30))
                # ------------------------------------------------
                _update(session, job, progress=pct, stage=stage)
                publish_progress(job_id, progress=pct, stage=stage, status="RUNNING")
                self.update_state(state="PROGRESS", meta={"progress": pct, "stage": stage})

            result = {"rows_processed": 1234, "output_ref": f"s3://bucket/{job_id}.parquet"}

            _update(
                session, job,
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
                session, job,
                status=JobStatus.FAILED,
                error="Exceeded soft time limit — partial work discarded",
                finished_at=datetime.now(timezone.utc),
            )
            publish_progress(job_id, progress=job.progress, stage="timeout", status="FAILED")
            raise

        except Exception as exc:
            logger.exception("job %s failed", job_id)
            _update(
                session, job,
                status=JobStatus.FAILED,
                error=f"{type(exc).__name__}: {exc}",
                finished_at=datetime.now(timezone.utc),
            )
            publish_progress(job_id, progress=job.progress, stage="failed", status="FAILED")
            raise
```

Three things worth copying into your real code:

- **Store only a reference to big results.** `output_ref` points at S3; don't stuff a 50MB dataframe into Redis.
- **Catch `SoftTimeLimitExceeded` separately** so you can mark the job failed cleanly before the hard `SIGKILL` lands 60s later.
- **The terminal-status check at the top** makes retries safe. With `task_acks_late=True` a task can be redelivered after a crash, so tasks must tolerate running twice.

---

## 7. FastAPI application

**`app/schemas.py`**

```python
import uuid
from datetime import datetime

from pydantic import BaseModel, Field


class JobCreate(BaseModel):
    job_type: str = Field(default="heavy", examples=["heavy"])
    payload: dict = Field(default_factory=dict)
    idempotency_key: str | None = None


class JobAccepted(BaseModel):
    job_id: uuid.UUID
    status: str
    poll_url: str
    stream_url: str


class JobRead(BaseModel):
    job_id: uuid.UUID
    status: str
    progress: int
    stage: str | None
    attempts: int
    result: dict | None
    error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
```

**`app/main.py`**

```python
import uuid
from contextlib import asynccontextmanager

import anyio
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery_app import celery_app
from app.db import async_engine, get_session
from app.models import Base, Job, JobStatus
from app.progress import subscribe_progress
from app.schemas import JobAccepted, JobCreate, JobRead
from app.tasks import heavy_job


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Demo convenience — use Alembic migrations in production (§9).
    async with async_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    # Raise the threadpool ceiling for any remaining `def` endpoints (default 40).
    anyio.to_thread.current_default_thread_limiter().total_tokens = 100

    yield
    await async_engine.dispose()


app = FastAPI(title="Long-Running Task Demo", lifespan=lifespan)


@app.get("/health")
async def health():
    """Must stay fast under full load. If this degrades, something blocks the loop."""
    return {"status": "ok"}


@app.get("/health/deep")
async def health_deep(session: AsyncSession = Depends(get_session)):
    await session.execute(select(1))
    ping = celery_app.control.ping(timeout=0.5)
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

    # Enqueue AFTER commit, so the worker can never read a row that doesn't exist yet.
    heavy_job.apply_async(args=[str(job.id)], task_id=str(uuid.uuid4()))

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

    # Tell polling clients how long to wait — stops clients hammering you at 100ms.
    if job.status in {JobStatus.QUEUED, JobStatus.RUNNING}:
        response.headers["Retry-After"] = "5"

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
    return [
        JobRead(
            job_id=j.id, status=j.status.value, progress=j.progress, stage=j.stage,
            attempts=j.attempts, result=j.result, error=j.error,
            created_at=j.created_at, started_at=j.started_at, finished_at=j.finished_at,
        )
        for j in rows
    ]
```

---

## 8. Docker

**`Dockerfile`**

```dockerfile
FROM python:3.12-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /code

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Celery refuses to run as root by default; also good hygiene.
RUN useradd -m appuser && chown -R appuser:appuser /code
USER appuser
```

**`docker-compose.yml`**

```yaml
name: fastapi-celery-demo

x-app: &app
  build: .
  env_file: .env
  depends_on:
    redis:
      condition: service_healthy
    postgres:
      condition: service_healthy
  volumes:
    - ./app:/code/app          # hot-reload during development

services:
  redis:
    image: redis:7-alpine
    command: redis-server --appendonly yes --maxmemory 512mb --maxmemory-policy noeviction
    ports: ["6379:6379"]
    volumes: [redis_data:/data]
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5

  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    command: postgres -c max_connections=200
    ports: ["5432:5432"]
    volumes: [pg_data:/var/lib/postgresql/data]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER} -d ${POSTGRES_DB}"]
      interval: 5s
      timeout: 3s
      retries: 5

  api:
    <<: *app
    command: >
      gunicorn app.main:app
      -k uvicorn.workers.UvicornWorker
      -w ${API_WORKERS}
      -b 0.0.0.0:8000
      --timeout 120
      --graceful-timeout 30
      --keep-alive 65
      --max-requests 2000
      --max-requests-jitter 200
      --access-logfile -
    ports: ["8000:8000"]
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8000/health"]
      interval: 10s
      timeout: 3s
      retries: 3

  worker-heavy:
    <<: *app
    command: >
      celery -A app.celery_app worker
      --queues=heavy,default
      --concurrency=${CELERY_CONCURRENCY}
      --prefetch-multiplier=1
      --max-tasks-per-child=50
      --loglevel=INFO
      -n heavy@%h
    deploy:
      replicas: 2
    stop_grace_period: 16m         # MUST exceed your longest task
    healthcheck:
      test: ["CMD-SHELL", "celery -A app.celery_app inspect ping -d heavy@$$HOSTNAME || exit 1"]
      interval: 30s
      timeout: 10s
      retries: 3

  worker-light:
    <<: *app
    command: >
      celery -A app.celery_app worker
      --queues=light
      --concurrency=8
      --prefetch-multiplier=4
      --loglevel=INFO
      -n light@%h

  beat:
    <<: *app
    command: celery -A app.celery_app beat --loglevel=INFO
    profiles: ["scheduled"]        # only starts with --profile scheduled

  flower:
    <<: *app
    command: celery -A app.celery_app flower --port=5555 --persistent=True
    ports: ["5555:5555"]

volumes:
  redis_data:
  pg_data:
```

### Details that matter here

- **`stop_grace_period: 16m`** — Docker's default is 10 *seconds*. Ship without this and every deploy kills in-flight 10-minute jobs. It must exceed `task_time_limit`.
- **`maxmemory-policy noeviction`** — if Redis is allowed to evict keys, it will silently drop queued tasks under memory pressure. Never use `allkeys-lru` on a broker.
- **`--max-requests` on Gunicorn** recycles API workers periodically to contain slow leaks; the jitter avoids all workers restarting simultaneously.
- **Separate `worker-heavy` and `worker-light`** — this is what stops a quick task queuing behind ten long ones.

### Run it

```bash
docker compose up --build

# Submit a job (5 stages × 6s = ~30s, quick enough to iterate on)
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"job_type":"heavy","payload":{"seconds_per_stage":6}}'

# Poll
curl http://localhost:8000/jobs/<job_id>

# Live stream
curl -N http://localhost:8000/jobs/<job_id>/stream

# Prove the API is still responsive while workers grind
curl -w "\n%{time_total}s\n" http://localhost:8000/health
```

Flower: <http://localhost:5555> · Swagger: <http://localhost:8000/docs>

---

## 9. Migrations (before you go to production)

`Base.metadata.create_all` in `lifespan` is fine for a demo but races when multiple API workers boot at once. Switch to Alembic:

```bash
alembic init -t async alembic
# set sqlalchemy.url from app.config in alembic/env.py, target_metadata = Base.metadata
alembic revision --autogenerate -m "jobs table"
alembic upgrade head
```

Then run migrations as a one-shot init container, not from the app:

```yaml
  migrate:
    <<: *app
    command: alembic upgrade head
    restart: "no"
```

…and delete the `create_all` block from `lifespan`.

---

## 10. Load testing

**`loadtest/submit.js`** — can the API absorb a burst?

```javascript
import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const submitLatency = new Trend('submit_latency');

export const options = {
  stages: [
    { duration: '30s', target: 100 },
    { duration: '2m',  target: 100 },
    { duration: '30s', target: 0 },
  ],
  thresholds: {
    'submit_latency': ['p(95)<300', 'p(99)<800'],
    'http_req_failed': ['rate<0.01'],
  },
};

export default function () {
  const res = http.post('http://localhost:8000/jobs',
    JSON.stringify({ job_type: 'heavy', payload: { seconds_per_stage: 60 } }),
    { headers: { 'Content-Type': 'application/json' } });

  submitLatency.add(res.timings.duration);
  check(res, { 'accepted 202': (r) => r.status === 202 });
}
```

**`loadtest/mixed.js`** — the test that actually proves the architecture:

```javascript
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const healthLatency = new Trend('health_latency');

export const options = {
  scenarios: {
    submitters: {
      executor: 'constant-arrival-rate',
      rate: 20, timeUnit: '1s', duration: '3m',
      preAllocatedVUs: 50, maxVUs: 200,
      exec: 'submit',
    },
    readers: {                       // must stay fast the whole time
      executor: 'constant-vus',
      vus: 20, duration: '3m',
      exec: 'readHealth',
    },
  },
  thresholds: {
    'health_latency': ['p(99)<100'],   // ← the real assertion
  },
};

export function submit() {
  http.post('http://localhost:8000/jobs',
    JSON.stringify({ job_type: 'heavy', payload: { seconds_per_stage: 90 } }),
    { headers: { 'Content-Type': 'application/json' } });
}

export function readHealth() {
  const res = http.get('http://localhost:8000/health');
  healthLatency.add(res.timings.duration);
  check(res, { 'health ok': (r) => r.status === 200 });
  sleep(0.5);
}
```

```bash
k6 run loadtest/mixed.js
```

**How to read the result:** `health_latency p(99)` staying under 100ms *while hundreds of 90-second jobs churn* is the proof that your API is decoupled from your workload. If it climbs, something is still blocking the event loop — go find it (§12).

The submission rate deliberately outpaces worker capacity. That's intentional: you want to watch the queue back up in Flower and confirm the API stays healthy anyway. A growing backlog is a *capacity* problem you solve by adding workers; a slow API is an *architecture* problem.

---

## 11. Capacity planning

Work out the arithmetic rather than guessing at worker counts:

```
throughput (jobs/hour) = (worker_replicas × concurrency × 60) / avg_task_minutes
```

At 2 replicas × 4 concurrency, with 7-minute average tasks:

```
(2 × 4 × 60) / 7 ≈ 68 jobs/hour
```

If your 100 users each submit one job per hour, you need roughly **1.5× that capacity** for acceptable queue wait — so 3 replicas, or concurrency 6.

### Tuning reference

| Setting | Start with | Notes |
|---|---|---|
| Gunicorn `-w` (API) | `= CPU cores` | Async workers; the `2×cores+1` rule is for sync WSGI |
| Celery `--concurrency` (CPU-bound) | `= cores per container` | Oversubscribing thrashes; scale replicas instead |
| Celery `--concurrency` (I/O-bound) | `50–200` with `--pool=gevent` | Only if the task never holds the GIL long |
| `--prefetch-multiplier` | `1` for long, `4` for short | The most common misconfiguration |
| `task_soft_time_limit` | `1.5 × p99 duration` | Gives you a catchable exception |
| `task_time_limit` | `soft + 60s` | The `SIGKILL` backstop |
| `max_tasks_per_child` | `50–100` | Contains memory leaks in long-lived workers |
| DB `pool_size` | `5–10` per process | Multiply by process count and compare to `max_connections` |

### Scaling order when you hit limits

1. **Queue backing up, API fine** → add `worker-heavy` replicas. This is the easy case.
2. **Workers CPU-pinned** → the task itself needs optimizing, or move to bigger machines.
3. **API latency rising** → find the blocking call. More API workers is treating a symptom.
4. **Redis memory growing** → results are too big. Move payloads to S3, keep references only.
5. **Postgres connections exhausted** → add PgBouncer in transaction mode.

---

## 12. Common failure modes

**Blocking the event loop.** The number one cause of "my whole API freezes." Detect it:

```python
# add to lifespan for local development
import asyncio
asyncio.get_running_loop().slow_callback_duration = 0.2
```

Run with `PYTHONASYNCIODEBUG=1` and watch for `Executing <Handle...> took 4.231 seconds`. Anything that logs is a bug. Fix by moving it to Celery, or wrapping:

```python
from anyio import to_thread
result = await to_thread.run_sync(blocking_function, arg)
```

**Deploys killing in-flight jobs.** Symptom: jobs vanish mid-run on every release. Cause: `stop_grace_period` shorter than the task. With `task_acks_late=True` they'll be redelivered — which is why your tasks must be idempotent.

**Tasks running twice.** Expected behaviour with late acks, not a bug. Guard with the terminal-status check at the top of the task, plus `idempotency_key` on submission.

**Redis silently dropping tasks.** Caused by an eviction policy on the broker DB. Use `noeviction` and alert on memory.

**Results ballooning Redis.** `result_expires` is 24h by default. Set it lower, and never return large objects from tasks — return a pointer.

**`MaxRetriesExceededError` masking the real error.** Only auto-retry on genuinely transient exception types (as configured in §6). Auto-retrying a `ValueError` from bad input just burns worker time four times over.

**Workers idle while the queue is deep.** Almost always prefetch. Confirm in Flower — if reserved task counts are lopsided across workers, that's it.

---

## 13. Production checklist

- [ ] Alembic migrations run as an init container, `create_all` removed
- [ ] `stop_grace_period` > `task_time_limit` on every worker service
- [ ] Redis `maxmemory-policy noeviction`, memory alerting in place
- [ ] Redis persistence (AOF) enabled, or accept losing queued jobs on restart
- [ ] Connection math done; PgBouncer if the total exceeds `max_connections`
- [ ] Structured JSON logging with `job_id` on every line
- [ ] Flower behind auth (`--basic-auth=user:pass`) — it exposes task payloads
- [ ] Dead-letter handling: alert on `JobStatus.FAILED` rate
- [ ] Metrics: queue depth, task duration p50/p95/p99, worker saturation
- [ ] Sentry or equivalent wired into `task_failure` signal
- [ ] Rate limiting on `POST /jobs` so one client can't flood the queue
- [ ] A cleanup task removing `Job` rows older than N days
- [ ] Auth on the job endpoints; a `user_id` column so users only see their own jobs

---

## 14. Migrating your existing code

1. **Find the slow endpoints.** Anything over ~2s belongs in Celery.
2. **Extract the work into a plain function** that takes primitives (not FastAPI objects, not DB sessions) and returns JSON-serializable output. If it can't be described by JSON in and JSON out, refactor until it can.
3. **Wrap it in a Celery task** following the `heavy_job` pattern.
4. **Change the endpoint** to create a `Job` row, enqueue, return `202`.
5. **Update clients** to poll or subscribe. This is the only breaking change, so version the endpoint if you have external consumers.
6. **Audit remaining `async def` endpoints** for blocking calls with the loop-debug trick in §12. Convert `requests` → `httpx.AsyncClient`, `time.sleep` → `asyncio.sleep`, sync DB drivers → async, and anything genuinely CPU-bound → `to_thread.run_sync` or a task.

Run the mixed load test before and after. The before-and-after on `health_latency p(99)` is the number to show people.
