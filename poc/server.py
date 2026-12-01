"""FastAPI + WebSocket Cloud Backend & Dashboard for the OLIMEC Farid T1 PLUS POC.

Supports two operating modes:
- ``virtual`` / ``slcan`` / ``socketcan``: All-in-one local demo (in-process gateway + UI).
- ``mqtt``: Pure decoupled Cloud Backend + built-in MQTT 3.1.1 broker that ingests
  telemetry from one or more remote Edge Gateways (``python -m poc.gateway`` or ESP32)
  keyed by ``equipment_serial``, persists events to SQLite, and correlates ``0x7A``
  commands by ``cmd_id``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from .can_hal import create_can_bus
from .gateway import EdgeGateway, TelemetryQueue
from .mqtt_broker import SimpleMqttBroker
from .protocol import FaridTruckState, WasteType
from .simulator import FaridSimulator

STATIC_DIR = Path(__file__).resolve().parent / "static"


class WasteCommandReq(BaseModel):
    waste_type: WasteType
    serial: str | None = None


class FaultReq(BaseModel):
    flag: str
    active: bool


class CycleReq(BaseModel):
    kind: Literal["compaction", "lifter", "discharge"]


class CloudStateReq(BaseModel):
    online: bool


class DrivingReq(BaseModel):
    active: bool


class CloudTelemetryStore:
    """Lightweight SQLite persistence for received cloud telemetry & command audit logs."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        if self.db_path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS telemetry_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                received_at REAL NOT NULL,
                serial TEXT NOT NULL,
                tier TEXT NOT NULL,
                payload TEXT NOT NULL
            )
            """
        )
        self.conn.commit()

    def record(self, serial: str, tier: str, payload: dict) -> None:
        self.conn.execute(
            "INSERT INTO telemetry_events (received_at, serial, tier, payload) VALUES (?, ?, ?, ?)",
            (time.time(), serial, tier, json.dumps(payload)),
        )
        self.conn.commit()

    def count(self, serial: str | None = None) -> int:
        if serial:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM telemetry_events WHERE serial = ?", (serial,)
            ).fetchone()
        else:
            row = self.conn.execute("SELECT COUNT(*) FROM telemetry_events").fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        self.conn.close()


@dataclass
class TruckRecord:
    serial: str
    state: FaridTruckState = field(default_factory=FaridTruckState)
    alarms: list[str] = field(default_factory=list)
    can_link_ok: bool = True
    events_received: int = 0
    last_seen: float = field(default_factory=time.time)
    cloud_log: list[dict] = field(default_factory=list)


class PocRuntime:
    def __init__(
        self,
        interface: str = "virtual",
        channel: str = "farid-can1",
        mqtt_port: int = 1883,
        listen_only: bool = False,
        cloud_db: str | Path | None = None,
    ) -> None:
        self.interface = interface
        self.channel = channel
        self.mqtt_port = mqtt_port
        self.is_mqtt = interface == "mqtt"

        self.sim_bus = create_can_bus(interface=interface, channel=channel) if interface == "virtual" else None
        self.gw_bus = None if self.is_mqtt else create_can_bus(interface=interface, channel=channel)
        self.sim = FaridSimulator(bus=self.sim_bus) if self.sim_bus is not None else None
        self.queue = TelemetryQueue(Path(__file__).resolve().parent / "store_and_forward.db")
        self.cloud_store = CloudTelemetryStore(
            cloud_db if cloud_db is not None else Path(__file__).resolve().parent / "cloud_telemetry.db"
        )
        self.gw = (
            EdgeGateway(
                bus=self.gw_bus,
                queue=self.queue,
                periodic_interval_s=5.0,
                listen_only=listen_only,
            )
            if self.gw_bus is not None
            else None
        )
        self.mqtt_broker = SimpleMqttBroker(on_publish=self._on_mqtt_publish) if self.is_mqtt else None
        self._mqtt_ack_futures: dict[str, asyncio.Future[dict]] = {}
        self.trucks: dict[str, TruckRecord] = {}
        self.clients: set[WebSocket] = set()
        self.cloud_log: list[dict] = []
        self._tasks: list[asyncio.Task] = []

    def _get_or_create_truck(self, serial: str) -> TruckRecord:
        if serial not in self.trucks:
            rec = TruckRecord(serial=serial)
            rec.state.equipment_serial = serial
            self.trucks[serial] = rec
        return self.trucks[serial]

    async def _on_mqtt_publish(self, topic: str, raw: bytes) -> None:
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return
        parts = topic.split("/")
        if len(parts) >= 4 and parts[2] == "telemetry":
            serial = str(data.get("equipment_serial") or parts[1])
            tier = parts[3]
            rec = self._get_or_create_truck(serial)
            rec.events_received += 1
            rec.last_seen = time.time()
            rec.can_link_ok = bool(data.get("can_link_ok", True))

            st = rec.state
            st.equipment_serial = serial
            st.sw_release = str(data.get("sw_release", st.sw_release))
            st.pto_work_hours = int(data.get("pto_work_hours", st.pto_work_hours))
            st.bin_lifter_cycles = int(data.get("bin_lifter_cycles", st.bin_lifter_cycles))
            st.compaction_cycles = int(data.get("compaction_cycles", st.compaction_cycles))
            st.discharge_cycles = int(data.get("discharge_cycles", st.discharge_cycles))
            st.hydraulic_oil_temp_c = int(data.get("hydraulic_oil_temp_c", st.hydraulic_oil_temp_c))
            st.compactor_pressure_bar = int(data.get("compactor_pressure_bar", st.compactor_pressure_bar))
            st.vehicle_speed_kmh = int(data.get("vehicle_speed_kmh", st.vehicle_speed_kmh))
            st.engine_rpm = int(data.get("engine_rpm", st.engine_rpm))
            if "waste_type" in data:
                try:
                    st.waste_type = WasteType(data["waste_type"])
                except ValueError:
                    pass
            if isinstance(data.get("flags"), dict):
                for k, v in data["flags"].items():
                    if k in st.flags:
                        st.flags[k] = bool(v)
            else:
                st.flags["pto_active"] = bool(data.get("pto_active", st.flags["pto_active"]))
                st.flags["compaction_idle"] = bool(data.get("compaction_idle", st.flags["compaction_idle"]))
                st.flags["emergency_line_pressed"] = bool(
                    data.get("emergency_line_pressed", st.flags["emergency_line_pressed"])
                )
            if isinstance(data.get("alarms"), list):
                rec.alarms = [str(a) for a in data["alarms"]]
                for a in rec.alarms:
                    if a in st.flags:
                        st.flags[a] = True
            else:
                rec.alarms = st.active_alarms()

            entry = {"serial": serial, "tier": tier, "payload": data}
            rec.cloud_log.append(entry)
            rec.cloud_log = rec.cloud_log[-40:]
            self.cloud_store.record(serial, tier, data)
            await self._on_cloud_publish(tier, data, serial=serial)
        elif len(parts) >= 4 and parts[2] == "cmd" and parts[3] == "ack":
            cmd_id = str(data.get("cmd_id") or "")
            fut = self._mqtt_ack_futures.get(cmd_id)
            if fut is None and not cmd_id and len(self._mqtt_ack_futures) == 1:
                fut = next(iter(self._mqtt_ack_futures.values()))
            if fut is not None and not fut.done():
                fut.set_result(data)

    async def _on_cloud_publish(
        self, tier: str, payload: dict, serial: str | None = None
    ) -> None:
        ser = serial or str(payload.get("equipment_serial") or "LOCAL")
        entry = {"serial": ser, "tier": tier, "payload": payload}
        self.cloud_log.append(entry)
        self.cloud_log = self.cloud_log[-40:]
        if not self.is_mqtt:
            self.cloud_store.record(ser, tier, payload)
        await self.broadcast({"type": "cloud_event", "data": entry})

    async def broadcast(self, message: dict) -> None:
        dead: list[WebSocket] = []
        for ws in list(self.clients):
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.discard(ws)

    def build_status_payload(self, serial: str | None = None) -> dict:
        if self.gw is not None:
            st = self.gw.state
            return {
                "type": "state",
                "data": {
                    "interface": self.interface,
                    "channel": self.channel,
                    "listen_only": self.gw.listen_only,
                    "can_link_ok": self.gw.can_link_ok,
                    "cloud_online": self.gw.cloud_online,
                    "queue_pending": self.queue.pending_count(),
                    "frames_rx": self.gw.frames_rx,
                    "events_emitted": self.gw.events_emitted,
                    "events_delivered": self.gw.events_delivered,
                    "watchdog_healthy": self.sim.watchdog_healthy if self.sim else True,
                    "trucks": [st.equipment_serial] if st.equipment_serial else [],
                    "selected_serial": st.equipment_serial,
                    "sw_release": st.sw_release,
                    "equipment_serial": st.equipment_serial,
                    "pto_work_hours": st.pto_work_hours,
                    "bin_lifter_cycles": st.bin_lifter_cycles,
                    "compaction_cycles": st.compaction_cycles,
                    "discharge_cycles": st.discharge_cycles,
                    "hydraulic_oil_temp_c": st.hydraulic_oil_temp_c,
                    "compactor_pressure_bar": st.compactor_pressure_bar,
                    "vehicle_speed_kmh": st.vehicle_speed_kmh,
                    "engine_rpm": st.engine_rpm,
                    "waste_type": st.waste_type.value,
                    "alarms": st.active_alarms(),
                    "flags": st.flags,
                    "cloud_log": self.cloud_log[-15:],
                },
            }

        # Pure Cloud / MQTT mode (multi-truck)
        truck_list = sorted(self.trucks.keys())
        chosen = serial if serial in self.trucks else (truck_list[0] if truck_list else "")
        rec = self.trucks.get(chosen)
        st = rec.state if rec else FaridTruckState()
        return {
            "type": "state",
            "data": {
                "interface": self.interface,
                "channel": f"mqtt:{self.mqtt_port}",
                "listen_only": False,
                "can_link_ok": rec.can_link_ok if rec else False,
                "cloud_online": True,
                "queue_pending": 0,
                "frames_rx": rec.events_received if rec else 0,
                "events_emitted": rec.events_received if rec else 0,
                "events_delivered": self.cloud_store.count(),
                "watchdog_healthy": rec.can_link_ok if rec else False,
                "trucks": truck_list,
                "selected_serial": chosen,
                "sw_release": st.sw_release,
                "equipment_serial": st.equipment_serial,
                "pto_work_hours": st.pto_work_hours,
                "bin_lifter_cycles": st.bin_lifter_cycles,
                "compaction_cycles": st.compaction_cycles,
                "discharge_cycles": st.discharge_cycles,
                "hydraulic_oil_temp_c": st.hydraulic_oil_temp_c,
                "compactor_pressure_bar": st.compactor_pressure_bar,
                "vehicle_speed_kmh": st.vehicle_speed_kmh,
                "engine_rpm": st.engine_rpm,
                "waste_type": st.waste_type.value,
                "alarms": rec.alarms if rec else [],
                "flags": st.flags,
                "cloud_log": (rec.cloud_log[-15:] if rec else self.cloud_log[-15:]),
            },
        }

    async def send_mqtt_waste_command(
        self, waste_type: WasteType, serial: str | None = None, timeout_s: float = 3.5
    ) -> dict:
        assert self.mqtt_broker is not None
        target_serial = serial or (sorted(self.trucks.keys())[0] if self.trucks else "")
        if not target_serial:
            return {
                "status": "REJECTED",
                "requested_waste": waste_type.value,
                "reason": "No trucks connected over MQTT",
                "latency_ms": 0,
                "cmd_id": "",
            }
        cmd_id = uuid.uuid4().hex[:12]
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict] = loop.create_future()
        self._mqtt_ack_futures[cmd_id] = fut
        t0 = time.monotonic()
        topic = f"farid/{target_serial}/cmd/waste"
        payload = json.dumps({"cmd_id": cmd_id, "waste_type": waste_type.value}).encode("utf-8")
        try:
            await self.mqtt_broker.publish(topic, payload)
            ack = await asyncio.wait_for(fut, timeout=timeout_s)
            return {
                "status": ack.get("status", "CONFIRMED"),
                "requested_waste": waste_type.value,
                "reason": ack.get("reason", "MQTT ACK"),
                "latency_ms": int(ack.get("latency_ms", (time.monotonic() - t0) * 1000)),
                "cmd_id": cmd_id,
            }
        except asyncio.TimeoutError:
            return {
                "status": "TIMEOUT",
                "requested_waste": waste_type.value,
                "reason": f"No MQTT cmd/ack from {target_serial} within {timeout_s:.1f} s",
                "latency_ms": int((time.monotonic() - t0) * 1000),
                "cmd_id": cmd_id,
            }
        finally:
            self._mqtt_ack_futures.pop(cmd_id, None)

    async def _ws_pump(self) -> None:
        while True:
            if self.clients:
                await self.broadcast(self.build_status_payload())
            await asyncio.sleep(0.25)

    async def start(self) -> None:
        if self.gw is not None:
            self.gw.on_cloud_publish = self._on_cloud_publish
        if self.mqtt_broker is not None:
            await self.mqtt_broker.start("0.0.0.0", self.mqtt_port)
        else:
            if self.sim is not None:
                self._tasks.append(asyncio.create_task(self.sim.run()))
            if self.gw is not None:
                self._tasks.append(asyncio.create_task(self.gw.run()))
        self._tasks.append(asyncio.create_task(self._ws_pump()))

    async def stop(self) -> None:
        if self.sim is not None:
            self.sim.stop()
        if self.gw is not None:
            self.gw.stop()
        for t in self._tasks:
            t.cancel()
        if self.mqtt_broker is not None:
            await self.mqtt_broker.stop()
        if self.sim_bus is not None:
            self.sim_bus.shutdown()
        if self.gw_bus is not None:
            self.gw_bus.shutdown()
        self.queue.close()
        self.cloud_store.close()


def create_app(
    interface: str = "virtual",
    channel: str = "farid-can1",
    mqtt_port: int = 1883,
    listen_only: bool = False,
) -> FastAPI:
    runtime = PocRuntime(
        interface=interface,
        channel=channel,
        mqtt_port=mqtt_port,
        listen_only=listen_only,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await runtime.start()
        try:
            yield
        finally:
            await runtime.stop()

    app = FastAPI(title="OLIMEC Farid T1 PLUS Telematics POC", lifespan=lifespan)
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/status")
    async def get_status(serial: str | None = Query(default=None)) -> dict:
        return runtime.build_status_payload(serial=serial)["data"]

    @app.get("/api/trucks")
    async def list_trucks() -> dict:
        return {"trucks": sorted(runtime.trucks.keys())}

    @app.post("/api/command/waste")
    async def cmd_waste(req: WasteCommandReq) -> dict:
        if runtime.mqtt_broker is not None:
            return await runtime.send_mqtt_waste_command(req.waste_type, serial=req.serial)
        assert runtime.gw is not None
        if not runtime.gw.cloud_online:
            return {
                "status": "REJECTED",
                "requested_waste": req.waste_type,
                "reason": "Cloud link offline — command cannot reach truck",
                "latency_ms": 0,
                "cmd_id": None,
            }
        res = await runtime.gw.set_waste_type_closed_loop(req.waste_type)
        return {
            "status": res.status,
            "requested_waste": res.requested_waste.value,
            "reason": res.reason,
            "latency_ms": res.latency_ms,
            "cmd_id": res.cmd_id,
        }

    @app.post("/api/sim/fault")
    async def sim_fault(req: FaultReq) -> dict:
        if runtime.sim is None:
            return {"ok": False, "reason": "External hardware/MQTT mode active"}
        runtime.sim.set_fault(req.flag, req.active)
        return {"ok": True, "flag": req.flag, "active": req.active}

    @app.post("/api/sim/driving")
    async def sim_driving(req: DrivingReq) -> dict:
        if runtime.sim is None:
            return {"ok": False, "reason": "External hardware/MQTT mode active"}
        runtime.sim.driving = req.active
        return {"ok": True, "driving": runtime.sim.driving}

    @app.post("/api/sim/cycle")
    async def sim_cycle(req: CycleReq) -> dict:
        if runtime.sim is None:
            return {"ok": False, "reason": "External hardware/MQTT mode active"}
        if req.kind == "compaction":
            runtime.sim.trigger_compaction_cycle()
        elif req.kind == "lifter":
            runtime.sim.trigger_lifter_cycle()
        elif req.kind == "discharge":
            runtime.sim.trigger_discharge_cycle()
        return {"ok": True, "kind": req.kind}

    @app.post("/api/gateway/cloud")
    async def set_cloud(req: CloudStateReq) -> dict:
        if runtime.gw is None:
            return {"cloud_online": True, "queue_pending": 0}
        runtime.gw.cloud_online = req.online
        return {"cloud_online": runtime.gw.cloud_online, "queue_pending": runtime.queue.pending_count()}

    @app.websocket("/ws")
    async def ws_endpoint(ws: WebSocket) -> None:
        await ws.accept()
        runtime.clients.add(ws)
        try:
            await ws.send_json(runtime.build_status_payload())
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            runtime.clients.discard(ws)

    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    parser = argparse.ArgumentParser(description="OLIMEC Farid T1 PLUS Telematics POC")
    parser.add_argument("--interface", default="virtual", choices=["virtual", "slcan", "socketcan", "mqtt"])
    parser.add_argument("--channel", default="farid-can1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--listen-only", action="store_true")
    args = parser.parse_args()

    uvicorn.run(
        create_app(
            interface=args.interface,
            channel=args.channel,
            mqtt_port=args.mqtt_port,
            listen_only=args.listen_only,
        ),
        host="0.0.0.0" if args.interface == "mqtt" else "127.0.0.1",
        port=args.port,
        log_level="info",
    )
