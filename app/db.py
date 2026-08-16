from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.config import settings

# Connection math before you deploy:
#   API pool    = api_workers × (pool_size + max_overflow) = 4 × (10 + 5) = 60
#   Worker pool = worker_processes × concurrency × (pool_size + max_overflow)
#               = 2 × 4 × (5 + 2) = 56
#   Total       = 116  ← keep this under MariaDB max_connections (compose sets 200)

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
