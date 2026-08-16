import json

import redis
import redis.asyncio as aioredis

from app.config import settings

_sync_redis = redis.from_url(settings.progress_url, decode_responses=True)


def channel(job_id: str) -> str:
    return f"job:progress:{job_id}"


def publish_progress(job_id: str, *, progress: int, stage: str, status: str) -> None:
    payload = json.dumps(
        {"job_id": job_id, "progress": progress, "stage": stage, "status": status}
    )
    _sync_redis.publish(channel(job_id), payload)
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
