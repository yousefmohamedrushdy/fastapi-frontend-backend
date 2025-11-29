import json
import sqlite3
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field


DB_PATH = "../data.db"


def get_conn():
    return sqlite3.connect(DB_PATH, check_same_thread=False)


conn = get_conn()
conn.execute(
    "CREATE TABLE IF NOT EXISTS readings (id INTEGER PRIMARY KEY AUTOINCREMENT, device_id TEXT, ts TEXT, data TEXT)"
)
conn.execute(
    "CREATE TABLE IF NOT EXISTS device_states (device_id TEXT PRIMARY KEY, desired INTEGER, actual INTEGER, updated_ts TEXT)"
)
conn.commit()


class Reading(BaseModel):
    device_id: str = Field(..., min_length=1)
    temperature: float
    timestamp: Optional[datetime] = None


class LedSet(BaseModel):
    device_id: str = Field(..., min_length=1)
    on: bool


class LedReport(BaseModel):
    device_id: str = Field(..., min_length=1)
    on: bool


def store_reading(r: Reading) -> (int, str):
    ts = r.timestamp.isoformat() if r.timestamp else datetime.now(timezone.utc).isoformat()
    payload = {
        "temperature": r.temperature,
    }
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO readings (device_id, ts, data) VALUES (?, ?, ?)",
        (r.device_id, ts, json.dumps(payload)),
    )
    conn.commit()
    return cur.lastrowid, ts


def fetch_recent(limit: int = 50, device_id: Optional[str] = None) -> List[Dict[str, Any]]:
    cur = conn.cursor()
    if device_id:
        cur.execute(
            "SELECT id, device_id, ts, data FROM readings WHERE device_id=? ORDER BY id DESC LIMIT ?",
            (device_id, limit),
        )
    else:
        cur.execute(
            "SELECT id, device_id, ts, data FROM readings ORDER BY id DESC LIMIT ?",
            (limit,),
        )
    rows = cur.fetchall()
    result: List[Dict[str, Any]] = []
    for rid, did, ts, data_txt in rows:
        data = json.loads(data_txt) if data_txt else {}
        result.append({"id": rid, "device_id": did, "timestamp": ts, **data})
    return result


def fetch_devices() -> List[str]:
    cur = conn.cursor()
    cur.execute("SELECT DISTINCT device_id FROM readings ORDER BY device_id")
    return [row[0] for row in cur.fetchall()]


app = FastAPI(title="ESP Data Server")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")


class ConnectionManager:
    def __init__(self):
        self.active: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active:
            self.active.remove(websocket)

    async def broadcast(self, message: str):
        for ws in list(self.active):
            try:
                await ws.send_text(message)
            except Exception:
                self.disconnect(ws)


manager = ConnectionManager()


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/api/data")
async def ingest(reading: Reading):
    try:
        rid, ts = store_reading(reading)
        payload = {"id": rid, "device_id": reading.device_id, "temperature": reading.temperature, "timestamp": ts}
        await manager.broadcast(json.dumps(payload))
        return {"status": "ok", "id": rid}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/data")
async def get_data(limit: int = 50, device_id: Optional[str] = None):
    return fetch_recent(limit=limit, device_id=device_id)


@app.get("/api/devices")
async def devices():
    return fetch_devices()


@app.get("/")
async def index(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)


def set_desired_led(device_id: str, on: bool) -> None:
    ts = datetime.now(timezone.utc).isoformat()
    cur = conn.cursor()
    cur.execute("UPDATE device_states SET desired=?, updated_ts=? WHERE device_id=?", (1 if on else 0, ts, device_id))
    if cur.rowcount == 0:
        cur.execute(
            "INSERT INTO device_states (device_id, desired, actual, updated_ts) VALUES (?, ?, 0, ?)",
            (device_id, 1 if on else 0, ts),
        )
    conn.commit()


def set_actual_led(device_id: str, on: bool) -> None:
    ts = datetime.now(timezone.utc).isoformat()
    cur = conn.cursor()
    cur.execute("UPDATE device_states SET actual=?, updated_ts=? WHERE device_id=?", (1 if on else 0, ts, device_id))
    if cur.rowcount == 0:
        cur.execute(
            "INSERT INTO device_states (device_id, desired, actual, updated_ts) VALUES (?, 0, ?, ?)",
            (device_id, 1 if on else 0, ts),
        )
    conn.commit()


def get_led_state(device_id: str) -> Dict[str, Any]:
    cur = conn.cursor()
    cur.execute("SELECT desired, actual, updated_ts FROM device_states WHERE device_id=?", (device_id,))
    row = cur.fetchone()
    if not row:
        return {"desired_on": False, "actual_on": False, "updated_ts": None}
    desired, actual, updated_ts = row
    return {"desired_on": bool(desired), "actual_on": bool(actual), "updated_ts": updated_ts}


@app.post("/api/led/set")
async def led_set(payload: LedSet):
    set_desired_led(payload.device_id, payload.on)
    return {"status": "ok"}


@app.get("/api/led/desired")
async def led_desired(device_id: str):
    state = get_led_state(device_id)
    return {"on": state["desired_on"]}


@app.post("/api/led/report")
async def led_report(payload: LedReport):
    set_actual_led(payload.device_id, payload.on)
    return {"status": "ok"}


@app.get("/api/led/status")
async def led_status(device_id: str):
    return get_led_state(device_id)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)