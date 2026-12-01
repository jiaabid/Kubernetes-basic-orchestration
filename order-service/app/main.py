"""Order service.

- Accepts orders over HTTP and stores them in Redis with status PENDING.
- Publishes an `order.created` event to the `orders.created` stream.
- Listens to `inventory.events` and moves the order to CONFIRMED or REJECTED.
"""
import asyncio
import json
import logging
import os
import socket
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, EmailStr, Field

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
ORDERS_STREAM = "orders.created"
INVENTORY_STREAM = "inventory.events"
GROUP = "order-service"
CONSUMER = socket.gethostname()  # pod name in Kubernetes -> unique per replica

logging.basicConfig(level=logging.INFO, format="%(asctime)s [order] %(message)s")
log = logging.getLogger(__name__)


class OrderItem(BaseModel):
    sku: str = Field(min_length=1)
    quantity: int = Field(gt=0)


class CreateOrder(BaseModel):
    customer_email: EmailStr
    items: list[OrderItem] = Field(min_length=1)


def order_key(order_id: str) -> str:
    return f"order:{order_id}"


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def handle_inventory_event(r: redis.Redis, event: dict) -> None:
    key = order_key(event["order_id"])
    if not await r.exists(key):
        log.warning("event for unknown order %s", event["order_id"])
        return
    status = "CONFIRMED" if event["status"] == "reserved" else "REJECTED"
    await r.hset(key, mapping={"status": status, "reason": event.get("reason", ""), "updated_at": now()})
    log.info("order %s -> %s", event["order_id"], status)


async def consume(r: redis.Redis, stream: str, group: str, handler) -> None:
    """Read a stream through a consumer group; ack on success, dead-letter on failure."""
    group_ready = False
    last_id = "0"  # first drain messages we read before a crash but never acked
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
                last_id = ">"  # pending list is empty, switch to new messages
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


app = FastAPI(title="Order Service", lifespan=lifespan)


@app.post("/orders", status_code=202)
async def create_order(body: CreateOrder):
    r: redis.Redis = app.state.redis
    order_id = str(uuid.uuid4())
    items = [i.model_dump() for i in body.items]
    order = {
        "id": order_id,
        "customer_email": body.customer_email,
        "items": json.dumps(items),
        "status": "PENDING",
        "reason": "",
        "created_at": now(),
        "updated_at": now(),
    }
    event = {"order_id": order_id, "customer_email": body.customer_email, "items": items}

    # Save the order and publish the event atomically.
    async with r.pipeline(transaction=True) as pipe:
        pipe.hset(order_key(order_id), mapping=order)
        pipe.xadd(ORDERS_STREAM, {"data": json.dumps(event)}, maxlen=10_000, approximate=True)
        await pipe.execute()

    log.info("order %s created for %s", order_id, body.customer_email)
    return {**order, "items": items}


@app.get("/orders/{order_id}")
async def get_order(order_id: str):
    order = await app.state.redis.hgetall(order_key(order_id))
    if not order:
        raise HTTPException(404, "order not found")
    order["items"] = json.loads(order["items"])
    return order


@app.get("/healthz")
async def healthz():
    # Liveness: if the background consumer died, report unhealthy so Kubernetes restarts the pod.
    if app.state.consumer.done():
        raise HTTPException(503, "consumer stopped")
    await app.state.redis.ping()
    return {"status": "ok"}
