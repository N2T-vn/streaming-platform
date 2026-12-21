"""AgriStream web backend: live readings from Kafka (SSE) + analytics from the lakehouse (REST).

    uvicorn app.main:app --host 0.0.0.0 --port 8000      (from services/web-api)

Routes
    GET /api/health                      backend, lakehouse and Kafka consumer status
    GET /api/farms                       farms and blocks from data/reference
    GET /api/farms/{farm_id}/live        current readings (live stream, Silver as fallback)
    GET /api/farms/{farm_id}/analytics   Gold hourly metrics, alerts, activities
    GET /api/farms/{farm_id}/pipeline    arrivals, per-hop latency, Delta versions, data quality
    GET /api/stream?farm_id=…            Server-Sent Events: every new reading as it arrives
    GET /api/region?day=                 "Thông tin chung": one day of gold/region_daily (Spark job B2)
    /                                    the web page (services/dashboard/public)
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from . import lakehouse as lh
from . import region as rg
from .config import Settings, load_settings
from .live import KafkaFeed, LiveHub, Registry
from .reference import Reference, load_reference

log = logging.getLogger("agristream.web")
HEARTBEAT_SECONDS = 15
VN_TZ = timezone(timedelta(hours=7))  # crop stage is counted in local (Vietnam) days
REFRESH_MIN_SECONDS = 3.0


class State:
    """Process-wide objects, created once at startup."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self.reference: Reference = load_reference(settings.reference_dir)
        self.hub = LiveHub(settings.live_window_seconds, settings.idle_seconds,
                           registry=Registry.from_reference(self.reference))
        self.lake: lh.Lakehouse | None = None
        self.lake_error: str | None = None
        try:
            self.lake = lh.Lakehouse(lh.resolve_root(settings.storage_root))
        except ValueError as error:
            self.lake_error = str(error)
        self.feed: KafkaFeed | None = None
        self._refresh_lock = threading.Lock()
        self._refreshed_at = 0.0

    def lakehouse(self) -> lh.Lakehouse:
        """The lakehouse, refreshed at most every few seconds whatever the number of clients."""
        if self.lake is None:
            raise HTTPException(503, detail=f"Không đọc được lakehouse: {self.lake_error}")
        with self._refresh_lock:
            if time.monotonic() - self._refreshed_at >= REFRESH_MIN_SECONDS:
                try:
                    self.lake.refresh()
                except Exception as error:  # credentials, network
                    raise HTTPException(503, detail=f"Không đọc được lakehouse: {type(error).__name__}: {error}") from error
                self._refreshed_at = time.monotonic()
        return self.lake

    def farm(self, farm_id: str):
        if farm_id not in self.settings.farms or farm_id not in self.reference.farms:
            raise HTTPException(404, detail=f"Không có trang trại {farm_id}")
        return self.reference.farms[farm_id]

    def enrich(self, event: dict | None) -> dict | None:
        """Add the block status (against its thresholds) and crop stage to a soil reading."""
        if not event or event.get("topic") != "soil-readings":
            return event
        block = self.reference.block(event.get("block_id"))
        if block is None:
            return {**event, "state": "nodata", "state_label": "Không có trong dữ liệu tham chiếu"}
        state, label = block.moisture_state(event.get("values", {}).get("soil_moisture_pct"))
        extra: dict[str, Any] = {"state": state, "state_label": label}
        if event.get("event_time"):
            day = datetime.fromtimestamp(event["event_time"], VN_TZ).date()
            extra["days_after_sowing"], extra["crop_stage"] = self.reference.crop_stage(block, day)
        return {**event, **extra}


@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    state = State(load_settings())
    app.state.agri = state
    settings = state.settings
    if settings.kafka_enabled:
        state.feed = KafkaFeed(state.hub, settings.kafka_bootstrap, settings.kafka_topics, settings.kafka_auth, settings.region)
        state.feed.start()
    else:
        state.hub.set_state("disabled", "WEB_KAFKA_ENABLED=false")
    log.info("storage=%s kafka=%s auth=%s farms=%s", state.lake.root if state.lake else state.lake_error,
             settings.kafka_bootstrap if settings.kafka_enabled else "disabled", settings.kafka_auth, settings.farms)
    yield
    if state.feed is not None:
        state.feed.stop()


app = FastAPI(title="AgriStream web", lifespan=lifespan)


def agri(request: Request) -> State:
    return request.app.state.agri


@app.exception_handler(HTTPException)
async def http_error(_request: Request, error: HTTPException):
    return JSONResponse({"error": error.detail}, status_code=error.status_code)


@app.get("/api/health")
def health(request: Request) -> dict:
    state = agri(request)
    return {
        "storage_root": state.lake.root if state.lake else None,
        "storage_error": state.lake_error,
        "kafka": {"bootstrap": state.settings.kafka_bootstrap if state.settings.kafka_enabled else None,
                  "auth": state.settings.kafka_auth, **state.hub.status()},
    }


@app.get("/api/farms")
def farms(request: Request) -> dict:
    state = agri(request)
    result = []
    for farm_id in state.settings.farms:
        farm = state.reference.farms.get(farm_id)
        if farm is None:
            continue
        result.append({
            "farm_id": farm.farm_id, "name": farm.name, "owner": farm.owner, "district": farm.district,
            "province": farm.province, "station_id": farm.station_id,
            "area_ha": round(sum(block.area_ha for block in farm.blocks.values()), 2),
            "blocks": [state.reference.block_payload(block) for block in farm.blocks.values()],
        })
    return {
        "farms": result,
        "season": state.reference.season,
        "settings": {"live_window_seconds": state.settings.live_window_seconds,
                     "idle_seconds": state.settings.idle_seconds,
                     "event_hours": state.settings.event_hours,
                     "arrival_minutes": state.settings.arrival_minutes},
    }


@app.get("/api/farms/{farm_id}/live")
def live(farm_id: str, request: Request) -> dict:
    """Live readings; for a block or station the stream has not delivered yet since the
    backend started, the newest Silver row ingested within the live window is used."""
    state = agri(request)
    farm = state.farm(farm_id)
    snapshot = state.hub.farm_snapshot(farm_id)
    fallback: dict[str, Any] = {"soil": {}, "weather": None}
    storage_error = None
    if state.lake is not None:
        try:
            fallback = lh.recent_silver(state.lakehouse(), farm_id, state.settings.live_window_seconds)
        except HTTPException as error:
            storage_error = error.detail
    soil = dict(fallback["soil"])
    soil.update(snapshot["soil"])  # the live stream wins over Silver
    blocks = []
    for block_id, block in farm.blocks.items():
        pair = soil.get(block_id)
        blocks.append({
            **state.reference.block_payload(block),
            "latest": state.enrich(pair["latest"]) if pair else None,
            "previous": state.enrich(pair["previous"]) if pair and pair.get("previous") else None,
        })
    return {
        **{key: snapshot[key] for key in ("recent", "events_last_60s", "per_topic_last_60s", "last_message_at", "latency_s", "status")},
        "farm_id": farm_id,
        "blocks": blocks,
        "weather": snapshot["weather"] or fallback["weather"],
        "recent": [state.enrich(event) for event in snapshot["recent"]],
        "storage_error": storage_error,
    }


@app.get("/api/farms/{farm_id}/analytics")
def analytics(farm_id: str, request: Request) -> dict:
    state = agri(request)
    return lh.analytics(state.lakehouse(), state.reference, state.farm(farm_id), state.settings.event_hours)


@app.get("/api/farms/{farm_id}/pipeline")
def pipeline(farm_id: str, request: Request) -> dict:
    state = agri(request)
    return {**lh.pipeline(state.lakehouse(), state.farm(farm_id), state.settings.arrival_minutes),
            "live": state.hub.status()}


@app.get("/api/region")
def region(request: Request, day: str | None = Query(default=None)) -> dict:
    """One day of gold/region_daily (written by Spark job B2, rules already applied); newest by default."""
    state = agri(request)
    lake, error = None, state.lake_error
    if state.lake is not None:
        try:
            lake = state.lakehouse()
        except HTTPException as failure:
            error = failure.detail
    return rg.overview(lake, rg.parse_day(day), storage_error=error)


def _sse(kind: str, data: dict) -> str:
    return f"event: {kind}\ndata: {json.dumps(data, ensure_ascii=False, separators=(',', ':'))}\n\n"


@app.get("/api/stream")
async def stream(request: Request, farm_id: str | None = Query(default=None)):
    """Server-Sent Events: `reading` for each new event of the farm, `status` every 15 s."""
    state = agri(request)
    if farm_id is not None:
        state.farm(farm_id)
    queue = state.hub.subscribe(asyncio.get_running_loop(), farm_id)

    async def events():
        try:
            yield "retry: 3000\n\n"
            yield _sse("status", state.hub.status())
            while True:
                if await request.is_disconnected():
                    break
                try:
                    message = await asyncio.wait_for(queue.get(), timeout=HEARTBEAT_SECONDS)
                except asyncio.TimeoutError:
                    yield _sse("status", state.hub.status())
                    continue
                if message.get("kind") == "event":
                    yield _sse("reading", state.enrich(message["event"]))
                else:
                    yield _sse("status", {key: value for key, value in message.items() if key != "kind"})
        finally:
            state.hub.unsubscribe(queue)

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return StreamingResponse(events(), media_type="text/event-stream", headers=headers)


def mount_static(application: FastAPI) -> None:
    settings = load_settings()
    if settings.static_dir.is_dir():
        application.mount("/", StaticFiles(directory=settings.static_dir, html=True), name="web")


mount_static(app)
