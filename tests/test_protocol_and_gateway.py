"""Tests for Farid T1 PLUS protocol codec, DBC, hardened gateway, MQTT client/broker, and cloud runtime."""

from __future__ import annotations

import asyncio
from pathlib import Path

import cantools
import pytest

from poc.can_hal import create_can_bus
from poc.gateway import EdgeGateway, MqttGatewayAgent, TelemetryQueue
from poc.protocol import (
    CAN_ID_CMD_INPUT,
    FaridTruckState,
    WasteType,
    decode_cmd_0x7a,
    decode_frame_into_state,
    encode_cmd_0x7a,
    encode_tx_frames,
)
from poc.server import PocRuntime
from poc.simulator import FaridSimulator


def test_dbc_loads_all_nine_messages() -> None:
    dbc_path = Path(__file__).resolve().parent.parent / "dbc" / "farid_ind40.dbc"
    db = cantools.database.load_file(str(dbc_path))
    ids = {msg.frame_id for msg in db.messages}
    assert ids == {0x64, 0x65, 0x66, 0x67, 0x7A, 0x80, 0x81, 0x82, 0x83}


@pytest.mark.parametrize("endian", ["little", "big"])
def test_protocol_round_trip(endian: str) -> None:
    src = FaridTruckState(
        pto_work_hours=1234,
        bin_lifter_cycles=56789,
        compaction_cycles=43210,
        discharge_cycles=987,
        hydraulic_oil_temp_c=58,
        compactor_pressure_bar=165,
        vehicle_speed_kmh=24,
        engine_rpm=1400,
        waste_type=WasteType.PLASTIC,
        rpm_increase_requested=True,
        ejection_plate_fully_retracted=True,
        lifter_moving_up=True,
        can_heartbeat_pulse=True,
        sw_release="T1PLUS_IND40_v01.04",
        equipment_serial="OLIMEC0042",
    )
    src.flags["emergency_line_pressed"] = True
    src.flags["filters_clogged_alarm"] = True

    frames = encode_tx_frames(src, dword_endian=endian)  # type: ignore[arg-type]
    dst = FaridTruckState()
    sbuf: dict[int, bytes] = {}
    for arb_id, data in frames.items():
        assert decode_frame_into_state(arb_id, data, dst, string_buf=sbuf, dword_endian=endian)  # type: ignore[arg-type]

    assert dst.pto_work_hours == 1234
    assert dst.bin_lifter_cycles == 56789
    assert dst.compaction_cycles == 43210
    assert dst.discharge_cycles == 987
    assert dst.hydraulic_oil_temp_c == 58
    assert dst.compactor_pressure_bar == 165
    assert dst.vehicle_speed_kmh == 24
    assert dst.engine_rpm == 1400
    assert dst.waste_type == WasteType.PLASTIC
    assert dst.sw_release == "T1PLUS_IND40_v01.04"
    assert dst.equipment_serial == "OLIMEC0042"
    assert dst.flags["emergency_line_pressed"] is True
    assert dst.flags["filters_clogged_alarm"] is True


def test_0x7a_command_encode_decode() -> None:
    raw = encode_cmd_0x7a(waste_type=WasteType.ORGANIC, max_load_reached=True, watchdog_clock=True)
    wtype, max_load, wd = decode_cmd_0x7a(raw)
    assert wtype == WasteType.ORGANIC
    assert max_load is True
    assert wd is True
    assert len(raw) == 8
    assert CAN_ID_CMD_INPUT == 0x7A


def test_silent_bus_never_fabricates_telemetry() -> None:
    bus = create_can_bus("virtual", "test-silent")
    queue = TelemetryQueue(":memory:")
    gw = EdgeGateway(bus=bus, queue=queue, periodic_interval_s=0.01)
    try:
        assert gw.can_link_ok is False
        assert gw.state.equipment_serial == ""
        gw.evaluate_3tier_telemetry()
        assert queue.pending_count() == 0
        ok, reason = gw.check_safety_preconditions()
        assert ok is False
        assert "silent" in reason.lower()
    finally:
        bus.shutdown()
        queue.close()


def test_listen_only_mode_suppresses_0x7a_and_rejects_commands() -> None:
    async def _run() -> None:
        sim_bus = create_can_bus("virtual", "test-listen")
        gw_bus = create_can_bus("virtual", "test-listen")
        sim = FaridSimulator(bus=sim_bus)
        sim._auto_cycle = False
        gw = EdgeGateway(bus=gw_bus, queue=TelemetryQueue(":memory:"), listen_only=True)

        # Feed one batch of real CAN frames so can_link_ok becomes True
        for arb_id, data in encode_tx_frames(sim.state).items():
            sim_bus.send(
                __import__("can").Message(arbitration_id=arb_id, data=data, is_extended_id=False)
            )
        assert gw.process_can_rx_once() == 8
        assert gw.can_link_ok is True

        # send_0x7a_if_due must transmit nothing in listen_only mode
        gw.send_0x7a_if_due()
        assert sim_bus.recv(timeout=0.05) is None

        # Remote waste command must be rejected
        res = await gw.set_waste_type_closed_loop(WasteType.PAPER, timeout_s=0.5)
        assert res.status == "REJECTED"
        assert "listen-only" in res.reason.lower()

        sim_bus.shutdown()
        gw_bus.shutdown()
        gw.queue.close()

    asyncio.run(_run())


def test_closed_loop_waste_command_and_safety_interlock() -> None:
    async def _run() -> None:
        sim_bus = create_can_bus("virtual", "test-loop")
        gw_bus = create_can_bus("virtual", "test-loop")
        sim = FaridSimulator(bus=sim_bus)
        sim._auto_cycle = False
        gw = EdgeGateway(bus=gw_bus, queue=TelemetryQueue(":memory:"), periodic_interval_s=60.0)

        t_sim = asyncio.create_task(sim.run())
        t_gw = asyncio.create_task(gw.run())
        try:
            await asyncio.sleep(0.35)
            res = await gw.set_waste_type_closed_loop(WasteType.GLASS, timeout_s=2.0)
            assert res.status == "CONFIRMED"
            assert res.cmd_id != ""
            assert gw.state.waste_type == WasteType.GLASS

            # Inject E-stop and verify safety interlock rejects command
            sim.set_fault("emergency_line_pressed", True)
            await asyncio.sleep(0.35)
            rejected = await gw.set_waste_type_closed_loop(WasteType.PAPER, timeout_s=1.0)
            assert rejected.status == "REJECTED"
            assert "E-stop" in rejected.reason
        finally:
            sim.stop()
            gw.stop()
            t_sim.cancel()
            t_gw.cancel()
            sim_bus.shutdown()
            gw_bus.shutdown()
            gw.queue.close()

    asyncio.run(_run())


def test_sqlite_ring_buffer_wal_and_partial_flush_recovery(tmp_path: Path) -> None:
    async def _run() -> None:
        db_file = tmp_path / "ring.db"
        queue = TelemetryQueue(db_file, max_rows=3)
        mode = queue.conn.execute("PRAGMA journal_mode").fetchone()[0]
        assert str(mode).lower() == "wal"

        for i in range(5):
            queue.enqueue("periodic", {"seq": i})
        assert queue.pending_count() == 3
        assert queue.dropped_count == 2
        batch = queue.pop_batch(10)
        assert [p["seq"] for _, _, p in batch] == [2, 3, 4]

        # Simulate mid-batch transport failure after 1 item delivered
        bus = create_can_bus("virtual", "test-partial")
        delivered: list[int] = []

        async def _flaky_sink(tier: str, payload: dict) -> None:
            if payload["seq"] == 3:
                raise ConnectionError("cellular drop")
            delivered.append(payload["seq"])

        gw = EdgeGateway(bus=bus, queue=queue, on_cloud_publish=_flaky_sink)
        with pytest.raises(ConnectionError):
            await gw.flush_outbox()

        # Item 2 was delivered and deleted; items 3 and 4 remain queued
        assert delivered == [2]
        assert queue.pending_count() == 2

        bus.shutdown()
        queue.close()

    asyncio.run(_run())


def test_decoupled_mqtt_gateway_to_multitruck_cloud_closed_loop() -> None:
    async def _run() -> None:
        cloud = PocRuntime(interface="mqtt", mqtt_port=0, cloud_db=":memory:")
        await cloud.start()
        assert cloud.mqtt_broker is not None
        assert cloud.mqtt_broker._server is not None
        port = cloud.mqtt_broker._server.sockets[0].getsockname()[1]

        # Truck 1: decoupled simulator + standalone MqttGatewayAgent
        sim_bus = create_can_bus("virtual", "test-decoupled-1")
        gw_bus = create_can_bus("virtual", "test-decoupled-1")
        sim = FaridSimulator(
            bus=sim_bus,
            state=FaridTruckState.demo_defaults(equipment_serial="OLIMEC0001"),
        )
        sim._auto_cycle = False
        gw = EdgeGateway(bus=gw_bus, queue=TelemetryQueue(":memory:"), periodic_interval_s=0.5)
        agent = MqttGatewayAgent(gw, mqtt_host="127.0.0.1", mqtt_port=port, qos=1)

        t_sim = asyncio.create_task(sim.run())
        t_agent = asyncio.create_task(agent.run())
        try:
            # Wait for MQTT telemetry to register OLIMEC0001 in cloud
            for _ in range(30):
                if "OLIMEC0001" in cloud.trucks and cloud.trucks["OLIMEC0001"].events_received >= 1:
                    break
                await asyncio.sleep(0.1)

            assert "OLIMEC0001" in cloud.trucks
            assert cloud.cloud_store.count("OLIMEC0001") >= 1

            # Send correlated closed-loop waste command over MQTT -> EdgeGateway -> 0x7A -> 0x67 -> ACK
            ack = await cloud.send_mqtt_waste_command(WasteType.ORGANIC, serial="OLIMEC0001", timeout_s=3.0)
            assert ack["status"] == "CONFIRMED"
            assert ack["cmd_id"] != ""
            assert gw.state.waste_type == WasteType.ORGANIC
        finally:
            sim.stop()
            agent.stop()
            t_sim.cancel()
            t_agent.cancel()
            await asyncio.sleep(0.05)
            await cloud.stop()
            sim_bus.shutdown()
            gw_bus.shutdown()
            gw.queue.close()

    asyncio.run(_run())
