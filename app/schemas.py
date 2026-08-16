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
