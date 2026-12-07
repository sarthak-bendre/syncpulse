import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, StringConstraints, ValidationError
from pymysql.err import MySQLError

from .cdc import CDC
from .store import MAX_CATCHUP, connect, event_history, overview, utc_string, watermark

Operation = Literal["INSERT", "UPDATE", "DELETE"]
Status = Literal["pending", "shipped", "delivered"]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Product = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)]

class OrderCreate(BaseModel):
    customer_name: Name
    product_name: Product
    status: Status = "pending"


class OrderPatch(BaseModel):
    customer_name: Name | None = None
    product_name: Product | None = None
    status: Status | None = None


class Subscription(BaseModel):
    type: Literal["subscribe"]
    workspace: Literal["demo"] = "demo"
    tables: Annotated[list[Literal["orders"]], Field(min_length=1, max_length=1)]
    operations: Annotated[list[Operation], Field(min_length=1, max_length=3)] = ["INSERT", "UPDATE", "DELETE"]
    after_seq: Annotated[int, Field(ge=0, le=2**64 - 1)] | None = None


class Subscriber:
    def __init__(self, subscription):
        self.operations = set(subscription.operations)
        self.queue = asyncio.Queue(maxsize=256)
        self.overflow = asyncio.Event()


class Hub:
    def __init__(self):
        self.clients = set()

    def publish(self, events):
        for client in self.clients:
            for event in events:
                if client.overflow.is_set():
                    break
                if event["operation"] in client.operations:
                    try:
                        client.queue.put_nowait(event)
                    except asyncio.QueueFull:
                        client.overflow.set()


@asynccontextmanager
async def lifespan(app):
    app.state.hub = Hub()
    cdc = app.state.cdc = CDC(asyncio.get_running_loop(), app.state.hub)
    cdc.thread.start()
    yield
    cdc.stop.set()
    await asyncio.to_thread(cdc.thread.join, 4)


app = FastAPI(title="SyncPulse", version="0.1.0", lifespan=lifespan)
PUBLIC_DEMO = os.getenv("SYNCPULSE_PUBLIC_DEMO", "0") == "1"


def allowed_origin(headers):
    origin = headers.get("origin")
    if origin is None:
        return True
    if origin in os.getenv("ALLOWED_ORIGINS", "").split(","):
        return True
    try:
        url = urlsplit(origin)
        return url.scheme in ("http", "https") and url.netloc == headers.get("host") and not url.path
    except ValueError:
        return False


@app.middleware("http")
async def check_writes(request: Request, call_next):
    if request.method in {"POST", "PATCH", "DELETE"}:
        if PUBLIC_DEMO:
            return JSONResponse({"detail": "The public demo is read-only"}, status_code=403)
        if not allowed_origin(request.headers):
            return JSONResponse({"detail": "Origin is not allowed"}, status_code=403)
    return await call_next(request)


@app.exception_handler(MySQLError)
async def database_unavailable(_request, _exc):
    return JSONResponse({"detail": "MySQL is temporarily unavailable"}, status_code=503)


def stream_status():
    return {**app.state.cdc.status, "clients": len(app.state.hub.clients)}


@app.get("/api/v1/health")
def health():
    return {"status": "running"}


@app.get("/api/v1/cdc/status")
def cdc_status():
    return stream_status()


@app.get("/api/v1/overview")
def dashboard(hours: int = Query(24)):
    if hours not in (1, 24, 168):
        raise HTTPException(422, "Choose a 1, 24, or 168 hour range")
    return {**overview(hours), "cdc": stream_status(), "public_demo": PUBLIC_DEMO}


@app.get("/api/v1/orders")
def orders():
    with connect() as db, db.cursor() as cur:
        seq = watermark(cur)
        cur.execute("SELECT row_data FROM order_snapshot ORDER BY id DESC")
        return {"seq": seq, "orders": [json.loads(row["row_data"]) for row in cur.fetchall()]}


def read_order(cur, order_id):
    cur.execute("SELECT * FROM demo_source.orders WHERE id=%s", (order_id,))
    order = cur.fetchone()
    if order is None:
        raise HTTPException(404, "Order not found")
    order["updated_at"] = utc_string(order["updated_at"])
    return order


@app.post("/api/v1/orders", status_code=201)
def create_order(payload: OrderCreate):
    with connect() as db, db.cursor() as cur:
        cur.execute(
            "INSERT INTO demo_source.orders (customer_name,product_name,status) VALUES (%s,%s,%s)",
            (payload.customer_name, payload.product_name, payload.status),
        )
        row = read_order(cur, cur.lastrowid)
        db.commit()
        return row


@app.patch("/api/v1/orders/{order_id}")
def update_order(order_id: int, payload: OrderPatch):
    updates = payload.model_dump(exclude_unset=True)
    if not updates or any(value is None for value in updates.values()):
        raise HTTPException(422, "Provide at least one order field with a value")
    with connect() as db, db.cursor() as cur:
        assignments = ", ".join(f"{field}=%s" for field in updates)
        cur.execute(f"UPDATE demo_source.orders SET {assignments} WHERE id=%s", (*updates.values(), order_id))
        row = read_order(cur, order_id)
        db.commit()
        return row


@app.delete("/api/v1/orders/{order_id}", status_code=204)
def delete_order(order_id: int):
    with connect() as db, db.cursor() as cur:
        if not cur.execute("DELETE FROM demo_source.orders WHERE id=%s", (order_id,)):
            raise HTTPException(404, "Order not found")
        db.commit()


@app.get("/api/v1/events")
def events(
    limit: int = Query(50, ge=1, le=100), before: int | None = Query(None, ge=1),
    after: int | None = Query(None, ge=0), operation: Operation | None = None, q: str | None = Query(None, max_length=100),
):
    if after is not None and before is not None:
        raise HTTPException(400, "Use one cursor per request")
    seq, rows = event_history(limit + 1, before, after, operation, query=q)
    return {"seq": seq, "events": rows[:limit], "has_more": len(rows) > limit}


@app.get("/api/v1/events/{seq}")
def event(seq: int):
    _, rows = event_history(1, after=max(seq - 1, 0))
    if not rows or rows[0]["seq"] != seq:
        raise HTTPException(404, "Event not found")
    return rows[0]


@app.get("/api/v1/records/orders/{order_id}/history")
def record_history(order_id: int, before: int | None = Query(None, ge=1), limit: int = Query(50, ge=1, le=100)):
    seq, rows = event_history(limit + 1, before=before, record_id=order_id)
    return {"seq": seq, "events": rows[:limit], "has_more": len(rows) > limit}


@app.websocket("/ws/events")
async def websocket(socket: WebSocket):
    if not allowed_origin(socket.headers) or len(app.state.hub.clients) >= 100:
        await socket.close(code=1008)
        return
    await socket.accept()
    client = None
    tasks = []
    try:
        try:
            raw = await asyncio.wait_for(socket.receive_text(), timeout=8)
            sub = Subscription.model_validate_json(raw)
        except (ValidationError, TimeoutError):
            await socket.send_json({"type": "error", "code": "invalid_subscription"})
            await socket.close(code=1008)
            return
        client = Subscriber(sub)
        app.state.hub.clients.add(client)
        seq, backlog = await asyncio.to_thread(event_history, MAX_CATCHUP + 1 if sub.after_seq is not None else 0,
                                               after=sub.after_seq)
        if len(backlog) > MAX_CATCHUP or (sub.after_seq is not None and sub.after_seq > seq):
            await socket.send_json({"type": "resync_required", "seq": seq})
            await socket.close(code=1012)
            return
        await socket.send_json({"type": "subscribed", "seq": seq, "cdc": stream_status()})
        for item in backlog:
            if item["operation"] in client.operations:
                await socket.send_json(item)
        reader = asyncio.create_task(socket.receive_text())
        next_event = asyncio.create_task(client.queue.get())
        overflow = asyncio.create_task(client.overflow.wait())
        tasks = [reader, next_event, overflow]
        while True:
            done, _ = await asyncio.wait(tasks, timeout=10, return_when=asyncio.FIRST_COMPLETED)
            if not done:
                await asyncio.wait_for(socket.send_json({"type": "stream_status", "cdc": stream_status()}), timeout=10)
            if overflow in done:
                await socket.close(code=1013)
                return
            if reader in done:
                if reader.result() != "ping":
                    await socket.close(code=1008)
                    return
                await socket.send_json({"type": "pong", "cdc": stream_status()})
                tasks[0] = reader = asyncio.create_task(socket.receive_text())
            if next_event in done:
                item = next_event.result()
                if item["seq"] > seq:
                    await asyncio.wait_for(socket.send_json({**item, "cdc": stream_status()}), timeout=10)
                    seq = item["seq"]
                tasks[1] = next_event = asyncio.create_task(client.queue.get())
    except (WebSocketDisconnect, TimeoutError, RuntimeError, MySQLError):
        try:
            await socket.close(code=1011)
        except RuntimeError:
            pass
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if client is not None:
            app.state.hub.clients.discard(client)


static = Path(os.getenv("STATIC_DIR", Path(__file__).resolve().parents[2] / "frontend" / "dist"))
if (static / "assets").is_dir():
    app.mount("/assets", StaticFiles(directory=static / "assets"), name="assets")
    @app.get("/", include_in_schema=False)
    def frontend():
        return FileResponse(static / "index.html")
