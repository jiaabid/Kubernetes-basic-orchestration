"""Inventory service.

- Owns product stock (Redis hash `inventory:stock`, sku -> quantity).
- Listens to `orders.created` and reserves stock for the whole order (all or nothing).
- Publishes `reserved` / `rejected` to the `inventory.events` stream.
"""
import asyncio
import json
import logging
import os
import socket
from contextlib import asynccontextmanager

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
ORDERS_STREAM = "orders.created"
INVENTORY_STREAM = "inventory.events"
GROUP = "inventory-service"
CONSUMER = socket.gethostname()
STOCK_KEY = "inventory:stock"

SEED_STOCK = {"KEYBOARD-01": 10, "MOUSE-01": 25, "MONITOR-27": 3}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [inventory] %(message)s")
log = logging.getLogger(__name__)

# Runs atomically inside Redis, so two orders can never oversell the same item.
# KEYS[1] = stock hash, KEYS[2] = "already processed" marker for this order
# ARGV    = sku1, qty1, sku2, qty2, ...
RESERVE_LUA = """
if redis.call('EXISTS', KEYS[2]) == 1 then return 'DUPLICATE' end
for i = 1, #ARGV, 2 do
  local have = tonumber(redis.call('HGET', KEYS[1], ARGV[i]))
  if have == nil then return 'unknown product ' .. ARGV[i] end
  if have < tonumber(ARGV[i + 1]) then return 'insufficient stock for ' .. ARGV[i] end
end
for i = 1, #ARGV, 2 do
  redis.call('HINCRBY', KEYS[1], ARGV[i], -tonumber(ARGV[i + 1]))
end
redis.call('SET', KEYS[2], 1, 'EX', 86400)
return 'OK'
"""


class StockUpdate(BaseModel):
    quantity: int = Field(ge=0)


async def handle_order_created(r: redis.Redis, event: dict) -> None:
    args = []
    for item in event["items"]:
        args += [item["sku"], item["quantity"]]

    result = await app.state.reserve(keys=[STOCK_KEY, f"inventory:processed:{event['order_id']}"], args=args)
    if result == "DUPLICATE":
        log.info("order %s already processed, skipping", event["order_id"])
        return

    reserved = result == "OK"
    out = {
        "order_id": event["order_id"],
        "customer_email": event["customer_email"],
        "status": "reserved" if reserved else "rejected",
        "reason": "" if reserved else result,
    }
    await r.xadd(INVENTORY_STREAM, {"data": json.dumps(out)}, maxlen=10_000, approximate=True)
    log.info("order %s %s %s", event["order_id"], out["status"], out["reason"])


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
    r = redis.from_url(REDIS_URL, decode_responses=True)
    app.state.redis = r
    app.state.reserve = r.register_script(RESERVE_LUA)
    for sku, qty in SEED_STOCK.items():
        await r.hsetnx(STOCK_KEY, sku, qty)  # only seeds if missing
    app.state.consumer = asyncio.create_task(consume(r, ORDERS_STREAM, GROUP, handle_order_created))
    yield
    app.state.consumer.cancel()
    await r.aclose()


app = FastAPI(title="Inventory Service", lifespan=lifespan)


@app.get("/stock")
async def list_stock():
    stock = await app.state.redis.hgetall(STOCK_KEY)
    return {sku: int(qty) for sku, qty in stock.items()}


@app.get("/stock/{sku}")
async def get_stock(sku: str):
    qty = await app.state.redis.hget(STOCK_KEY, sku)
    if qty is None:
        raise HTTPException(404, "product not found")
    return {"sku": sku, "quantity": int(qty)}


@app.put("/stock/{sku}")
async def set_stock(sku: str, body: StockUpdate):
    await app.state.redis.hset(STOCK_KEY, sku, body.quantity)
    return {"sku": sku, "quantity": body.quantity}


@app.get("/healthz")
async def healthz():
    # Liveness: if the background consumer died, report unhealthy so Kubernetes restarts the pod.
    if app.state.consumer.done():
        raise HTTPException(503, "consumer stopped")
    await app.state.redis.ping()
    return {"status": "ok"}
