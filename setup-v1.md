# FastAPI + Celery + Redis + MariaDB setup

The repo is a uv project with a stub [`main.py`](main.py) and no `app/` package yet. [`pyproject.toml`](pyproject.toml) already has FastAPI, SQLAlchemy, Alembic, Gunicorn, `aiomysql`, and `pymysql`. The work is to add the job architecture from [`fastapi-celery-architecture-guide.md`](fastapi-celery-architecture-guide.md), swapping Postgres for **MariaDB**, and wiring Docker Compose for API, workers, Redis, MariaDB, Flower, and migrations.

You run install/lock/compose/curl yourself. Implementation will add the files and `pyproject.toml` dependencies only.

```mermaid
flowchart LR
  Client -->|POST_GET_jobs| API[FastAPI_Gunicorn]
  API -->|enqueue| Redis[Redis_broker_pubsub]
  API -->|Job_row| MariaDB[(MariaDB)]
  Redis --> Heavy[Celery_worker_heavy]
  Redis --> Light[Celery_worker_light]
  Heavy --> MariaDB
  Light --> MariaDB
  Heavy -->|progress| Redis
  Flower[Flower] --> Redis
```

## MariaDB adaptations (vs the guide)

- Database image: `mariadb:11` (not `mysql:8.4` or Postgres).
- Drivers stay `aiomysql` (async API) and `pymysql` (sync Celery workers). No `asyncpg` / `psycopg2`.
- SQLAlchemy URLs use the MariaDB dialect so JSON/UUID behavior is correct: `mariadb+aiomysql://...` and `mariadb+pymysql://...`.
- Types: `JSON` instead of `JSONB`; portable `Uuid(as_uuid=True)` instead of Postgres `UUID`; `Enum(..., native_enum=False)` so status is a `VARCHAR` (easier Alembic changes on MariaDB).
- Compose env: `MARIADB_ROOT_PASSWORD`, `MARIADB_DATABASE`, `MARIADB_USER`, `MARIADB_PASSWORD` (official image vars). App settings: `MARIADB_HOST`, `MARIADB_PORT` (3306).
- MariaDB command flags: `utf8mb4` + `--max-connections=200`. Healthcheck: `healthcheck.sh --connect --innodb_initialized`.
- Keep Redis, Celery queues (`heavy` / `light` / `default`), SSE progress, Flower, and the job API contract unchanged.

Existing extra deps (boto3, Document AI, PyMuPDF, JWT, etc.) stay in [`pyproject.toml`](pyproject.toml). They are unused by this scaffolding but look like intended product deps.

## Files to add

**App package** (guide modules, MariaDB-flavored):

- [`app/__init__.py`](app/__init__.py)
- [`app/config.py`](app/config.py) — pydantic-settings; `MARIADB_*` + Redis + Celery limits
- [`app/db.py`](app/db.py) — async engine for FastAPI, sync engine for workers
- [`app/models.py`](app/models.py) — `Job` / `JobStatus`
- [`app/schemas.py`](app/schemas.py) — `JobCreate`, `JobAccepted`, `JobRead`
- [`app/celery_app.py`](app/celery_app.py) — JSON serializer, `acks_late`, `prefetch=1`, queue routing
- [`app/progress.py`](app/progress.py) — Redis pub/sub + snapshot for SSE
- [`app/tasks.py`](app/tasks.py) — `heavy_job` (demo staged work) + a small `quick_job` so the light worker is real
- [`app/main.py`](app/main.py) — `/health`, `/health/deep`, `POST/GET /jobs`, SSE stream, cancel, list

**Ops**

- [`Dockerfile`](Dockerfile) — Python 3.13 + uv install from lockfile, non-root user
- [`docker-compose.yml`](docker-compose.yml) — `mariadb`, `redis`, `migrate`, `api`, `worker-heavy`, `worker-light`, `flower` (`beat` behind profile `scheduled`)
- [`.env.example`](.env.example) — copy to `.env` locally (`.env` stays gitignored)
- [`alembic.ini`](alembic.ini) + [`alembic/env.py`](alembic/env.py) + initial `jobs` revision (no `create_all` in lifespan)
- [`loadtest/submit.js`](loadtest/submit.js) and [`loadtest/mixed.js`](loadtest/mixed.js) — optional k6, unchanged except they still hit `:8000`

**Cleanup**

- Remove the uv hello-world [`main.py`](main.py) (app entry becomes `app.main:app`).
- Update [`.gitignore`](.gitignore) for `.env`.
- Add to [`pyproject.toml`](pyproject.toml): `celery[redis]`, `redis`, `pydantic-settings`, `flower`, `python-json-logger`, `tenacity`, `uvicorn[standard]`.

`POST /jobs` still returns **202** after commit, then enqueues. `job_type=light` routes to `quick_job`; anything else uses `heavy_job`.

Compose notes that differ from the guide:

- `deploy.replicas` is ignored by plain `docker compose up` (not Swarm). Scale with `--scale worker-heavy=2` if you want two heavy workers.
- `stop_grace_period: 16m` on heavy workers so deploys do not SIGKILL 10-minute tasks.
- Redis: AOF + `maxmemory-policy noeviction`.
- `migrate` runs `alembic upgrade head` once, then API/workers start.

## Commands you will run

From `C:\Workspace\popbud\popbud-server`. Docker Desktop must be running (Linux containers).

**1. After the files exist, lock and (optionally) sync locally:**

```powershell
uv lock
uv sync
```

If you prefer adding packages yourself instead of relying on the edited `pyproject.toml`:

```powershell
uv add "celery[redis]" redis pydantic-settings flower python-json-logger tenacity "uvicorn[standard]"
```

**2. Env file:**

```powershell
copy .env.example .env
```

**3. Start the stack:**

```powershell
docker compose up --build
```

Optional two heavy workers:

```powershell
docker compose up --build --scale worker-heavy=2
```

**4. Smoke test** (PowerShell’s `curl` is `Invoke-WebRequest` — use `curl.exe`):

```powershell
curl.exe http://localhost:8000/health
curl.exe http://localhost:8000/health/deep

curl.exe -X POST http://localhost:8000/jobs `
  -H "Content-Type: application/json" `
  -d "{\"job_type\":\"heavy\",\"payload\":{\"seconds_per_stage\":6}}"

curl.exe http://localhost:8000/jobs/<job_id>
curl.exe -N http://localhost:8000/jobs/<job_id>/stream
```

- API docs: http://localhost:8000/docs
- Flower: http://localhost:5555

**5. Optional load test** (if k6 is installed):

```powershell
k6 run loadtest/mixed.js
```

**6. Stop:**

```powershell
docker compose down
```

Data is kept in `mariadb_data` / `redis_data` volumes. Wipe with `docker compose down -v`.

Alembic is applied by the `migrate` service. You should not need `alembic upgrade head` on the host unless you are iterating on migrations outside Docker.
