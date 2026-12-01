"""Notification service.

- Listens to `inventory.events` (its own consumer group, so it gets every event
  independently of the order service).
- "Sends" an email to the customer (logged here; swap in SMTP/SendGrid in real life).
- Keeps the last 100 notifications so you can inspect them over HTTP.
"""
import asyncio
import json
import logging
import os
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
INVENTORY_STREAM = "inventory.events"
GROUP = "notification-service"
CONSUMER = socket.gethostname()
LOG_KEY = "notifications:sent"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [notification] %(message)s")
log = logging.getLogger(__name__)


def build_email(event: dict) -> tuple[str, str]:
    short_id = event["order_id"][:8]
    if event["status"] == "reserved":
        return (f"Order {short_id} confirmed", "Good news! Your items are reserved and will ship soon.")
    return (f"Order {short_id} could not be completed", f"Sorry, we couldn't fulfil your order: {event['reason']}.")


async def handle_inventory_event(r: redis.Redis, event: dict) -> None:
    subject, body = build_email(event)
    # Real world: await send_email(event["customer_email"], subject, body)
    log.info("EMAIL to=%s subject=%r", event["customer_email"], subject)

    record = {
        "to": event["customer_email"],
        "order_id": event["order_id"],
        "subject": subject,
        "body": body,
        "sent_at": datetime.now(timezone.utc).isoformat(),
    }
    async with r.pipeline(transaction=True) as pipe:
        pipe.lpush(LOG_KEY, json.dumps(record))
        pipe.ltrim(LOG_KEY, 0, 99)
        await pipe.execute()


async def consume(r: redis.Redis, stream: str, group: str, handler) -> None:
    """Read a stream through a consumer group; ack on success, dead-letter on failure."""
    group_ready = False
    last_id = "0"
    while True:
        try:
            if not group_ready:  # retried until Redis is reachable (no depends_on in k8s)
                try:
                    await r.xgroup_create(stream, group, id="0", mkstream=True)
                except redis.ResponseError as e:
                    if "BUSYGROUP" not in str(e):
                        raise
                group_ready = True
                log.info("consuming %s as %s/%s", stream, group, CONSUMER)
            resp = await r.xreadgroup(group, CONSUMER, {stream: last_id}, count=10, block=5000)
            messages = resp[0][1] if resp else []
            if last_id == "0" and not messages:
                last_id = ">"
                continue
            for msg_id, fields in messages:
                try:
                    await handler(r, json.loads(fields["data"]))
                except Exception:
                    log.exception("failed to handle %s, moving to DLQ", msg_id)
                    await r.xadd(f"{stream}.dlq", fields)
                await r.xack(stream, group, msg_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("consumer loop error, retrying")
            await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = redis.from_url(REDIS_URL, decode_responses=True)
    app.state.consumer = asyncio.create_task(consume(app.state.redis, INVENTORY_STREAM, GROUP, handle_inventory_event))
    yield
    app.state.consumer.cancel()
    await app.state.redis.aclose()


app = FastAPI(title="Notification Service", lifespan=lifespan)


@app.get("/notifications")
async def list_notifications(email: str | None = None):
    raw = await app.state.redis.lrange(LOG_KEY, 0, -1)
    items = [json.loads(x) for x in raw]
    if email:
        items = [n for n in items if n["to"] == email]
    return items


@app.get("/healthz")
async def healthz():
    # Liveness: if the background consumer died, report unhealthy so Kubernetes restarts the pod.
    if app.state.consumer.done():
        raise HTTPException(503, "consumer stopped")
    await app.state.redis.ping()
    return {"status": "ok"}
