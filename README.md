# Popbud Server

FastAPI API that accepts long-running jobs and returns immediately. Celery workers do the slow work. MariaDB stores job records. Redis is the queue, result backend, and live progress channel.

The API never waits for a 4–10 minute job. `POST /jobs` writes a row, enqueues a task, and returns **202** with a `job_id`. Clients poll or subscribe over SSE while workers update status and progress.

## How it works

```mermaid
flowchart LR
  Client -->|POST_GET_jobs| API[FastAPI_Gunicorn]
  API -->|enqueue| Redis[Redis_broker_pubsub]
  API -->|Job_row| MariaDB[(MariaDB)]
  Redis --> Heavy[worker_heavy]
  Redis --> Light[worker_light]
  Heavy --> MariaDB
  Light --> MariaDB
  Heavy -->|progress| Redis
  Flower[Flower] --> Redis
  PhpMyAdmin[phpMyAdmin] --> MariaDB
```

1. Client calls `POST /jobs` with `job_type` (`heavy` or `light`) and a JSON `payload`.
2. API inserts a `jobs` row (`status=QUEUED`) in MariaDB, then enqueues a Celery task on Redis. Response is `202` plus poll and stream URLs.
3. `heavy` jobs go to the `heavy` queue (`worker-heavy`). `light` jobs go to the `light` queue (`worker-light`) so a short task is not stuck behind a long one.
4. The worker sets `RUNNING`, does the work in stages, writes progress to MariaDB, and publishes the same progress on Redis pub/sub.
5. Client polls `GET /jobs/{id}` every few seconds, or opens `GET /jobs/{id}/stream` for live SSE updates.
6. Worker finishes with `SUCCEEDED` or `FAILED`. Large outputs should be a reference (for example an object-storage path), not a blob in Redis.

Job statuses: `QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED`.

Optional `idempotency_key` on create returns the existing job instead of starting a duplicate.

## Docker services

`docker compose up --build` starts everything below except **beat** (that one is opt-in).

| Service | Image / process | Port | Role |
|---|---|---|---|
| `mariadb` | `mariadb:11` | 3306 | Source of truth for job rows (`demo` database, `jobs` table). `utf8mb4`, `max_connections=200`. Data in volume `mariadb_data`. |
| `redis` | `redis:7-alpine` | 6379 | Celery broker (DB 0), result backend (DB 1), progress pub/sub (DB 2). AOF on, `maxmemory-policy noeviction` so queued tasks are not evicted. Data in volume `redis_data`. |
| `migrate` | app image, `alembic upgrade head` | — | One-shot. Applies schema, then exits. API and workers wait until this succeeds. |
| `api` | Gunicorn + Uvicorn workers (`app.main:app`) | 8000 | HTTP API. Accept, enqueue, poll, SSE, cancel. Does not run the slow work. |
| `worker-heavy` | Celery worker, queues `heavy` + `default` | — | Long jobs. Prefetch 1 so a worker does not hoard tasks. `stop_grace_period` is 16 minutes so deploys do not kill in-flight work. Scale with `--scale worker-heavy=2`. |
| `worker-light` | Celery worker, queue `light` | — | Short jobs. Higher concurrency and prefetch. |
| `flower` | Celery Flower | 5555 | Queue depth, worker status, task timings. |
| `phpmyadmin` | `phpmyadmin:5` | 8080 | Browse and edit MariaDB in the browser. |
| `beat` | Celery Beat | — | Periodic tasks. **Not started by default.** Use `--profile scheduled`. |

App containers (`migrate`, `api`, workers, `flower`, `beat`) share one Dockerfile: Python 3.13, uv install, non-root user. `./app` is bind-mounted for local code edits (restart the process to pick up changes; Gunicorn does not auto-reload).

## URLs

| What | URL |
|---|---|
| API | http://localhost:8000 |
| OpenAPI docs | http://localhost:8000/docs |
| Flower | http://localhost:5555 |
| phpMyAdmin | http://localhost:8080 |

MariaDB login in phpMyAdmin: user `demo` or `root`, password `demo`. After migrate has run you should see database `demo` and table `jobs`.

## API

| Method | Path | What it does |
|---|---|---|
| `GET` | `/health` | Liveness. Must stay fast under load. |
| `GET` | `/health/deep` | MariaDB ping + Celery worker ping. |
| `POST` | `/jobs` | Create job, enqueue, return **202**. |
| `GET` | `/jobs` | List recent jobs (`limit`, default 50). |
| `GET` | `/jobs/{id}` | Status, progress, result, error. `Retry-After: 5` while queued or running. |
| `GET` | `/jobs/{id}/stream` | SSE progress events. |
| `POST` | `/jobs/{id}/cancel` | Revoke the Celery task and mark `CANCELLED`. |

Create body:

```json
{
  "job_type": "heavy",
  "payload": { "seconds_per_stage": 6 },
  "idempotency_key": null
}
```

`job_type`: `heavy` (default, four demo stages) or `light` (two short stages). Demo tasks sleep `seconds_per_stage` per stage (default 30).

## Run it

Docker Desktop must be running (Linux containers). From this repo:

```powershell
copy .env.example .env
docker compose up --build
```

Two heavy workers:

```powershell
docker compose up --build --scale worker-heavy=2
```

Celery Beat (only if you add scheduled tasks later):

```powershell
docker compose --profile scheduled up --build
```

phpMyAdmin only (stack already up):

```powershell
docker compose up -d phpmyadmin
```

Smoke test (PowerShell: use `curl.exe`, not `curl`):

```powershell
curl.exe http://localhost:8000/health
curl.exe http://localhost:8000/health/deep

curl.exe -X POST http://localhost:8000/jobs `
  -H "Content-Type: application/json" `
  -d "{\"job_type\":\"heavy\",\"payload\":{\"seconds_per_stage\":6}}"

curl.exe http://localhost:8000/jobs/<job_id>
curl.exe -N http://localhost:8000/jobs/<job_id>/stream
```

Stop:

```powershell
docker compose down
```

Wipe MariaDB and Redis data:

```powershell
docker compose down -v
```

Optional local Python env (Compose does not need this):

```powershell
uv lock
uv sync
```

## Layout

```
app/
  main.py          FastAPI routes
  config.py        env settings
  db.py            async engine (API) + sync engine (workers)
  models.py        Job table
  schemas.py       request/response models
  celery_app.py    Celery app, queues, routing
  tasks.py         heavy_job / quick_job
  progress.py      Redis pub/sub for SSE
alembic/           migrations (jobs table)
docker-compose.yml all services
Dockerfile         shared app image
.env.example       copy to .env
loadtest/          optional k6 scripts
```

## Config

Copy `.env.example` to `.env`. Compose interpolates that file for ports, worker counts, and MariaDB credentials.

| Variable | Default | Used by |
|---|---|---|
| `API_WORKERS` | 4 | Gunicorn `-w` |
| `CELERY_CONCURRENCY` | 4 | heavy worker processes |
| `TASK_SOFT_TIME_LIMIT` | 840 | catchable timeout (14 min) |
| `TASK_TIME_LIMIT` | 900 | hard kill (15 min) |
| `MARIADB_*` | `demo` / host `mariadb` | DB and phpMyAdmin login |
| `REDIS_HOST` | `redis` | broker, results, progress |

Drivers: `mariadb+aiomysql` in the API, `mariadb+pymysql` in Celery workers. Do not run async SQLAlchemy inside prefork workers.

## Load test

With [k6](https://k6.io/) installed and the API up:

```powershell
k6 run loadtest/mixed.js
```

That script submits jobs while hitting `/health`. The check that matters is `health_latency` p99 staying low while the queue is busy — that is the proof the API is decoupled from the workers.
