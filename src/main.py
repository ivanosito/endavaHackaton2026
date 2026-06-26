"""FastAPI app exposing the replay service over HTTP + WebSockets."""
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import pytz
from dateutil import parser as dateparser
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from .loader import load_feed
from .manifest import Manifest
from .replay import ReplayEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("nyc-pulse")

FEEDS_DIR = Path(os.getenv("FEEDS_DIR", "./feeds"))
SPEED = float(os.getenv("SPEED", "60"))
START_TIME_ENV = os.getenv("START_TIME", "").strip()
AUTOSTART = os.getenv("AUTOSTART", "true").lower() == "true"
CONTROL_API = os.getenv("CONTROL_API", "enabled").lower() == "enabled"

engine = ReplayEngine()


def _parse_dt(s: str):
    dt = dateparser.parse(s)
    if dt.tzinfo is None:
        dt = pytz.UTC.localize(dt)
    return dt


def load_all_feeds() -> None:
    if not FEEDS_DIR.exists():
        log.warning("Feeds dir does not exist: %s", FEEDS_DIR)
        return
    for feed_dir in sorted(FEEDS_DIR.iterdir()):
        if not feed_dir.is_dir():
            continue
        manifest_path = feed_dir / "manifest.yaml"
        if not manifest_path.exists():
            log.info("Skipping %s: no manifest.yaml", feed_dir.name)
            continue
        try:
            manifest = Manifest.from_dir(feed_dir)
            feed = load_feed(feed_dir, manifest)
            engine.add_feed(feed)
        except Exception as e:
            log.error("Failed to load feed %s: %s", feed_dir.name, e)


@asynccontextmanager
async def lifespan(app: FastAPI):
    load_all_feeds()
    engine.set_speed(SPEED)
    if AUTOSTART:
        start_dt = _parse_dt(START_TIME_ENV) if START_TIME_ENV else None
        engine.start(start_time=start_dt)
    yield


app = FastAPI(title="NYC Pulse Replay Service", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
def root():
    return {
        "service": "nyc-pulse-replay",
        "endpoints": {
            "status":               "GET  /status",
            "list_feeds":           "GET  /feeds",
            "ws_one_feed":          "WS   /feed/{name}",
            "ws_all_feeds":         "WS   /feed/all",
            "control_speed":        "POST /control/speed  {speed: float}",
            "control_pause":        "POST /control/pause",
            "control_resume":       "POST /control/resume",
            "control_restart":      "POST /control/restart {start_time?: iso8601}",
            "feeds_reload":         "POST /feeds/reload",
        },
        "status": engine.status(),
    }


@app.get("/status")
def get_status():
    return engine.status()


@app.get("/feeds")
def list_feeds():
    return [f.metadata for f in engine.feeds.values()]


# --- control API ------------------------------------------------------------

class SpeedPayload(BaseModel):
    speed: float


class RestartPayload(BaseModel):
    start_time: Optional[str] = None


if CONTROL_API:
    @app.post("/control/speed")
    def set_speed(payload: SpeedPayload):
        try:
            engine.set_speed(payload.speed)
        except ValueError as e:
            raise HTTPException(400, str(e))
        return {"speed": engine.speed}

    @app.post("/control/pause")
    def pause():
        engine.pause()
        return {"paused": True}

    @app.post("/control/resume")
    def resume():
        engine.resume()
        return {"paused": False}

    @app.post("/control/restart")
    async def restart(payload: RestartPayload = RestartPayload()):
        start_dt = _parse_dt(payload.start_time) if payload.start_time else None
        engine.start(start_time=start_dt)
        return {
            "restarted": True,
            "start_time": start_dt.isoformat() if start_dt else None,
        }

    @app.post("/feeds/reload")
    async def reload_feeds():
        engine.clear_feeds()
        load_all_feeds()
        engine.start()
        return {"feeds": list(engine.feeds.keys())}


# --- websockets -------------------------------------------------------------

@app.websocket("/feed/{name}")
async def feed_ws(websocket: WebSocket, name: str):
    if name != "all" and name not in engine.feeds:
        await websocket.accept()
        await websocket.send_json({
            "error": f"Unknown feed: {name}",
            "available": list(engine.feeds.keys()),
        })
        await websocket.close()
        return
    await websocket.accept()
    q = engine.subscribe(name)
    try:
        while True:
            event = await q.get()
            await websocket.send_json(event)
    except WebSocketDisconnect:
        pass
    except Exception as e:
        log.error("WS error on /feed/%s: %s", name, e)
    finally:
        engine.unsubscribe(name, q)
