"""Edge Telematics Gateway for Farid T1 PLUS.

Implements:
- 3-tier edge data filtering (static, periodic, event-driven)
- Local SQLite WAL-mode ring-buffer store-and-forward offline queue
- CAN link/staleness detection & safe ``listen_only`` field-validation mode
- 1 s 0x7A CAN watchdog clock transmission (every 200 ms)
- Safety-gated, serialized, closed-loop 0x7A waste-type remote control
- Standalone CLI (``python -m poc.gateway``) publishing over MQTT 3.1.1
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Awaitable, Callable

import can

from .can_hal import create_can_bus
from .mqtt_client import AsyncMqttClient
from .protocol import (
    CAN_ID_CMD_INPUT,
    Endianness,
    FaridTruckState,
    WasteType,
    decode_frame_into_state,
    encode_cmd_0x7a,
)


@dataclass
class CommandResult:
    status: str  # "CONFIRMED" | "REJECTED" | "TIMEOUT"
    requested_waste: WasteType
    reason: str = ""
    latency_ms: int = 0
    cmd_id: str = ""


class TelemetryQueue:
    """SQLite WAL-mode bounded ring buffer for cellular dead-zone resilience."""

    def __init__(self, db_path: str | Path = ":memory:", max_rows: int = 10_000) -> None:
        self.db_path = str(db_path)
        self.max_rows = max(1, int(max_rows))
        self.dropped_count = 0
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        if self.db_path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at REAL NOT NULL,
                tier TEXT NOT NULL,
                payload TEXT NOT NULL
            )
            """
        )
        self.conn.commit()

    def enqueue(self, tier: str, payload: dict) -> None:
        self.conn.execute(
            "INSERT INTO outbox (created_at, tier, payload) VALUES (?, ?, ?)",
            (time.time(), tier, json.dumps(payload)),
        )
        # Enforce bounded ring buffer by evicting oldest rows beyond max_rows
        cur = self.conn.execute("SELECT COUNT(*) FROM outbox").fetchone()
        count = int(cur[0]) if cur else 0
        if count > self.max_rows:
            excess = count - self.max_rows
            self.conn.execute(
                "DELETE FROM outbox WHERE id IN (SELECT id FROM outbox ORDER BY id ASC LIMIT ?)",
                (excess,),
            )
            self.dropped_count += excess
        self.conn.commit()

    def pending_count(self) -> int:
        row = self.conn.execute("SELECT COUNT(*) FROM outbox").fetchone()
        return int(row[0]) if row else 0

    def pop_batch(self, limit: int = 50) -> list[tuple[int, str, dict]]:
        rows = self.conn.execute(
            "SELECT id, tier, payload FROM outbox ORDER BY id ASC LIMIT ?", (limit,)
        ).fetchall()
        return [(int(r[0]), str(r[1]), json.loads(r[2])) for r in rows]

    def delete_ids(self, ids: list[int]) -> None:
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        self.conn.execute(f"DELETE FROM outbox WHERE id IN ({placeholders})", ids)
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


@dataclass
class EdgeGateway:
    bus: can.BusABC
    queue: TelemetryQueue = field(default_factory=TelemetryQueue)
    dword_endian: Endianness = "little"
    periodic_interval_s: float = 5.0
    cloud_online: bool = True
    listen_only: bool = False
    can_timeout_s: float = 2.0

    state: FaridTruckState = field(default_factory=FaridTruckState)
    _string_buf: dict[int, bytes] = field(default_factory=dict)

    # 0x7A TX state
    target_waste: WasteType = WasteType.NONE
    max_load_reached: bool = False
    _watchdog_bit: bool = False
    _last_watchdog_toggle: float = field(default_factory=time.monotonic)
    _cmd_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    # Edge change detection & link health
    _last_static: tuple[str, str] | None = None
    _last_alarms: list[str] = field(default_factory=list)
    _last_waste: WasteType | None = None
    _last_periodic_ts: float = 0.0
    _last_rx_ts: float | None = None
    _running: bool = False

    # Stats & cloud sink callback
    frames_rx: int = 0
    events_emitted: int = 0
    events_delivered: int = 0
    on_cloud_publish: Callable[[str, dict], Awaitable[None]] | None = None

    @property
    def can_link_ok(self) -> bool:
        if self._last_rx_ts is None:
            return False
        return (time.monotonic() - self._last_rx_ts) <= self.can_timeout_s

    def check_safety_preconditions(self) -> tuple[bool, str]:
        if self.listen_only:
            return False, "Gateway is in listen-only mode (0x7A TX disabled)"
        if not self.can_link_ok:
            return False, "CAN1 link is silent/stale (no recent Farid frames)"
        if self.state.flags.get("emergency_line_pressed", False):
            return False, "E-stop / emergency line is active"
        if not self.state.flags.get("compaction_idle", True):
            return False, "Compaction cycle is currently active"
        if self.state.lifter_moving_up or self.state.lifter_moving_down:
            return False, "Bin lifter is currently moving"
        if self.state.vehicle_speed_kmh > 0:
            return False, f"Vehicle is moving ({self.state.vehicle_speed_kmh} km/h)"
        return True, "OK"

    async def set_waste_type_closed_loop(
        self,
        waste_type: WasteType,
        timeout_s: float = 3.0,
        cmd_id: str | None = None,
    ) -> CommandResult:
        cid = cmd_id or uuid.uuid4().hex[:12]
        async with self._cmd_lock:
            ok, reason = self.check_safety_preconditions()
            if not ok:
                return CommandResult(
                    status="REJECTED",
                    requested_waste=waste_type,
                    reason=reason,
                    cmd_id=cid,
                )

            t0 = time.monotonic()
            self.target_waste = waste_type
            while (time.monotonic() - t0) < timeout_s:
                if self.state.waste_type == waste_type:
                    latency = int((time.monotonic() - t0) * 1000)
                    return CommandResult(
                        status="CONFIRMED",
                        requested_waste=waste_type,
                        reason="Echoed in 0x67 Byte 2",
                        latency_ms=latency,
                        cmd_id=cid,
                    )
                await asyncio.sleep(0.05)

            return CommandResult(
                status="TIMEOUT",
                requested_waste=waste_type,
                reason=f"No 0x67 Byte 2 confirmation within {timeout_s:.1f} s",
                latency_ms=int((time.monotonic() - t0) * 1000),
                cmd_id=cid,
            )

    def _snapshot_telemetry(self) -> dict:
        return {
            "ts": round(time.time(), 3),
            "sw_release": self.state.sw_release,
            "equipment_serial": self.state.equipment_serial,
            "can_link_ok": self.can_link_ok,
            "pto_work_hours": self.state.pto_work_hours,
            "bin_lifter_cycles": self.state.bin_lifter_cycles,
            "compaction_cycles": self.state.compaction_cycles,
            "discharge_cycles": self.state.discharge_cycles,
            "hydraulic_oil_temp_c": self.state.hydraulic_oil_temp_c,
            "compactor_pressure_bar": self.state.compactor_pressure_bar,
            "vehicle_speed_kmh": self.state.vehicle_speed_kmh,
            "engine_rpm": self.state.engine_rpm,
            "waste_type": self.state.waste_type.value,
            "alarms": self.state.active_alarms(),
            "flags": dict(self.state.flags),
            "pto_active": self.state.flags.get("pto_active", False),
            "compaction_idle": self.state.flags.get("compaction_idle", True),
            "emergency_line_pressed": self.state.flags.get("emergency_line_pressed", False),
        }

    def _emit_tier(self, tier: str, payload: dict) -> None:
        self.events_emitted += 1
        self.queue.enqueue(tier, payload)

    async def flush_outbox(self) -> int:
        if not self.cloud_online:
            return 0
        batch = self.queue.pop_batch(50)
        if not batch:
            return 0
        delivered_ids: list[int] = []
        try:
            for row_id, tier, payload in batch:
                if self.on_cloud_publish is not None:
                    await self.on_cloud_publish(tier, payload)
                delivered_ids.append(row_id)
                self.events_delivered += 1
        finally:
            if delivered_ids:
                self.queue.delete_ids(delivered_ids)
        return len(delivered_ids)

    def process_can_rx_once(self) -> int:
        count = 0
        now = time.monotonic()
        while True:
            msg = self.bus.recv(timeout=0.0)
            if msg is None:
                break
            if decode_frame_into_state(
                msg.arbitration_id,
                bytes(msg.data),
                self.state,
                string_buf=self._string_buf,
                dword_endian=self.dword_endian,
            ):
                self.frames_rx += 1
                self._last_rx_ts = now
                count += 1
        return count

    def evaluate_3tier_telemetry(self) -> None:
        # Never fabricate telemetry before receiving real CAN frames from the truck
        if self.frames_rx == 0:
            return

        now = time.monotonic()

        # Tier 1: Static (boot or change once serial is decoded)
        static_key = (self.state.sw_release, self.state.equipment_serial)
        if static_key != self._last_static and self.state.equipment_serial:
            self._last_static = static_key
            self._emit_tier(
                "static",
                {
                    "ts": round(time.time(), 3),
                    "sw_release": self.state.sw_release,
                    "equipment_serial": self.state.equipment_serial,
                },
            )

        # Tier 3: Event-driven (alarms or waste-type change)
        alarms = self.state.active_alarms()
        if alarms != self._last_alarms or (
            self._last_waste is not None and self.state.waste_type != self._last_waste
        ):
            self._last_alarms = list(alarms)
            self._last_waste = self.state.waste_type
            self._emit_tier("event", self._snapshot_telemetry())
        elif self._last_waste is None:
            self._last_waste = self.state.waste_type

        # Tier 2: Periodic summary
        if (now - self._last_periodic_ts) >= self.periodic_interval_s:
            self._last_periodic_ts = now
            self._emit_tier("periodic", self._snapshot_telemetry())

    def send_0x7a_if_due(self) -> None:
        if self.listen_only:
            return
        now = time.monotonic()
        if (now - self._last_watchdog_toggle) >= 1.0:
            self._watchdog_bit = not self._watchdog_bit
            self._last_watchdog_toggle = now
        payload = encode_cmd_0x7a(
            waste_type=self.target_waste,
            max_load_reached=self.max_load_reached,
            watchdog_clock=self._watchdog_bit,
        )
        self.bus.send(
            can.Message(arbitration_id=CAN_ID_CMD_INPUT, data=payload, is_extended_id=False)
        )

    async def run(self) -> None:
        self._running = True
        self._last_periodic_ts = time.monotonic()
        while self._running:
            self.process_can_rx_once()
            self.evaluate_3tier_telemetry()
            self.send_0x7a_if_due()
            try:
                await self.flush_outbox()
            except Exception:
                # Transport failure keeps remaining items safely in SQLite outbox
                pass
            await asyncio.sleep(0.2)

    def stop(self) -> None:
        self._running = False


class MqttGatewayAgent:
    """Decoupled Edge Gateway daemon: bridges ``EdgeGateway`` to any MQTT 3.1.1 broker."""

    def __init__(
        self,
        gateway: EdgeGateway,
        mqtt_host: str = "127.0.0.1",
        mqtt_port: int = 1883,
        client_id: str | None = None,
        qos: int = 1,
    ) -> None:
        self.gw = gateway
        self.qos = qos
        self.client = AsyncMqttClient(
            host=mqtt_host,
            port=mqtt_port,
            client_id=client_id or f"farid-gw-{uuid.uuid4().hex[:6]}",
            on_message=self._on_mqtt_command,
        )
        self.gw.on_cloud_publish = self._publish_telemetry
        self._running = False
        self._subscribed_serial: str | None = None

    async def _publish_telemetry(self, tier: str, payload: dict) -> None:
        if not self.client.connected:
            raise ConnectionError("MQTT broker disconnected")
        serial = payload.get("equipment_serial") or self.gw.state.equipment_serial or "UNKNOWN"
        topic = f"farid/{serial}/telemetry/{tier}"
        await self.client.publish(topic, json.dumps(payload).encode("utf-8"), qos=self.qos)

    async def _on_mqtt_command(self, topic: str, raw: bytes) -> None:
        parts = topic.split("/")
        if len(parts) < 4 or parts[2] != "cmd" or parts[3] != "waste":
            return
        serial = parts[1]
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception:
            return
        cmd_id = str(body.get("cmd_id") or "")
        waste_raw = str(body.get("waste_type") or "")
        try:
            target = WasteType(waste_raw)
        except ValueError:
            res = CommandResult(
                status="REJECTED",
                requested_waste=WasteType.NONE,
                reason=f"Unknown waste_type: {waste_raw}",
                cmd_id=cmd_id,
            )
        else:
            res = await self.gw.set_waste_type_closed_loop(target, cmd_id=cmd_id)

        ack_topic = f"farid/{serial}/cmd/ack"
        ack_payload = {
            "cmd_id": res.cmd_id,
            "status": res.status,
            "requested_waste": res.requested_waste.value,
            "reason": res.reason,
            "latency_ms": res.latency_ms,
        }
        if self.client.connected:
            try:
                await self.client.publish(
                    ack_topic, json.dumps(ack_payload).encode("utf-8"), qos=self.qos
                )
            except Exception:
                pass

    async def _mqtt_supervisor(self) -> None:
        backoff = 1.0
        while self._running:
            if not self.client.connected:
                self.gw.cloud_online = False
                try:
                    await self.client.connect()
                    self.gw.cloud_online = True
                    backoff = 1.0
                    self._subscribed_serial = None
                except Exception:
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2.0, 15.0)
                    continue

            serial = self.gw.state.equipment_serial
            if serial and serial != self._subscribed_serial and self.client.connected:
                try:
                    await self.client.subscribe(f"farid/{serial}/cmd/waste", qos=self.qos)
                    self._subscribed_serial = serial
                except Exception:
                    pass
            await asyncio.sleep(0.5)

    async def run(self) -> None:
        self._running = True
        sup = asyncio.create_task(self._mqtt_supervisor())
        gw_task = asyncio.create_task(self.gw.run())
        try:
            await asyncio.gather(sup, gw_task)
        finally:
            self._running = False
            self.gw.stop()
            sup.cancel()
            gw_task.cancel()
            await self.client.close()

    def stop(self) -> None:
        self._running = False
        self.gw.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Standalone Farid T1 PLUS Edge Telematics Gateway (CAN1 -> MQTT)"
    )
    parser.add_argument("--interface", default="socketcan", choices=["virtual", "slcan", "socketcan"])
    parser.add_argument("--channel", default="can0")
    parser.add_argument("--bitrate", type=int, default=250_000)
    parser.add_argument("--mqtt-host", default="127.0.0.1")
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--endian", default="little", choices=["little", "big"])
    parser.add_argument("--periodic-s", type=float, default=30.0)
    parser.add_argument("--db", default="store_and_forward.db")
    parser.add_argument("--max-queue-rows", type=int, default=10_000)
    parser.add_argument(
        "--listen-only",
        action="store_true",
        help="Passive CAN1 logging mode: never transmits 0x7A and rejects remote commands",
    )
    args = parser.parse_args()

    bus = create_can_bus(interface=args.interface, channel=args.channel, bitrate=args.bitrate)
    queue = TelemetryQueue(args.db, max_rows=args.max_queue_rows)
    gw = EdgeGateway(
        bus=bus,
        queue=queue,
        dword_endian=args.endian,
        periodic_interval_s=args.periodic_s,
        listen_only=args.listen_only,
    )
    agent = MqttGatewayAgent(gw, mqtt_host=args.mqtt_host, mqtt_port=args.mqtt_port)
    try:
        asyncio.run(agent.run())
    except KeyboardInterrupt:
        pass
    finally:
        agent.stop()
        bus.shutdown()
        queue.close()


if __name__ == "__main__":
    main()
