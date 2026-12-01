"""Farid T1 PLUS CAN1 Simulator.

Emits 0x64-0x67 and 0x80-0x83 every 200 ms (5 Hz), simulates realistic refuse
collection cycles, monitors the 0x7A 1 s CAN watchdog, and echoes valid 0x7A
waste-type commands into 0x67 Byte 2.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

import can

from .protocol import (
    CAN_ID_CMD_INPUT,
    Endianness,
    FaridTruckState,
    WasteType,
    decode_cmd_0x7a,
    encode_tx_frames,
)


@dataclass
class FaridSimulator:
    bus: can.BusABC
    dword_endian: Endianness = "little"
    state: FaridTruckState = field(default_factory=FaridTruckState.demo_defaults)

    # Watchdog tracking for 0x7A Bit 7
    last_watchdog_bit: bool | None = None
    last_watchdog_change_ts: float = field(default_factory=time.monotonic)
    watchdog_timeout_s: float = 2.5
    watchdog_healthy: bool = True
    max_load_reached: bool = False

    # Simulation internals
    _running: bool = False
    _tick: int = 0
    _auto_cycle: bool = True
    _compaction_phase: int = 0  # 0=idle, 1..10=compacting
    driving: bool = False

    def trigger_compaction_cycle(self) -> None:
        if self._compaction_phase == 0 and not self.state.flags["emergency_line_pressed"]:
            self._compaction_phase = 1

    def trigger_lifter_cycle(self) -> None:
        if not self.state.flags["emergency_line_pressed"]:
            self.state.bin_lifter_cycles += 1
            self.state.lifter_moving_up = True

    def trigger_discharge_cycle(self) -> None:
        if not self.state.flags["emergency_line_pressed"]:
            self.state.discharge_cycles += 1

    def set_fault(self, flag_name: str, active: bool) -> None:
        if flag_name in self.state.flags:
            self.state.flags[flag_name] = active
            if flag_name == "hydraulic_oil_temp_high" and active:
                self.state.hydraulic_oil_temp_c = 88
            elif flag_name == "hydraulic_oil_temp_high" and not active:
                self.state.hydraulic_oil_temp_c = 44

    def _step_physics(self) -> None:
        self._tick += 1
        self.state.can_heartbeat_pulse = bool((self._tick // 5) % 2)

        if self.state.flags["emergency_line_pressed"]:
            self.state.flags["pto_active"] = False
            self.state.flags["compaction_idle"] = True
            self.state.compactor_pressure_bar = 0
            self.state.lifter_moving_up = False
            self.state.lifter_moving_down = False
            self.state.vehicle_speed_kmh = 0
            self.state.engine_rpm = 650
            self._compaction_phase = 0
            return

        # Normal operating baseline
        self.state.flags["pto_active"] = True
        self.state.engine_rpm = 1200 if self._compaction_phase > 0 else (1400 if self.driving else 750)
        self.state.rpm_increase_requested = self._compaction_phase > 0
        self.state.vehicle_speed_kmh = 25 if self.driving else 0

        # Clear lifter motion after 1 tick
        if self.state.lifter_moving_up:
            self.state.lifter_moving_up = False
            self.state.lifter_moving_down = True
        elif self.state.lifter_moving_down:
            self.state.lifter_moving_down = False

        # Auto-cycle every ~10 s (50 ticks) so dashboard feels alive
        if self._auto_cycle and not self.driving and self._tick % 50 == 0 and self._compaction_phase == 0:
            self.state.bin_lifter_cycles += 1
            self.state.lifter_moving_up = True
            self._compaction_phase = 1

        if self._compaction_phase > 0:
            self.state.flags["compaction_idle"] = False
            self.state.compactor_pressure_bar = min(185, 60 + self._compaction_phase * 15)
            self._compaction_phase += 1
            if self._compaction_phase > 8:
                self._compaction_phase = 0
                self.state.compaction_cycles += 1
                self.state.flags["compaction_idle"] = True
                self.state.compactor_pressure_bar = 18
        else:
            self.state.flags["compaction_idle"] = True
            self.state.compactor_pressure_bar = 15

        if self._tick % 100 == 0:
            self.state.pto_work_hours += 1

        if not self.state.flags["hydraulic_oil_temp_high"]:
            self.state.hydraulic_oil_temp_c = 42 + (self._tick // 25) % 6

    def _process_rx(self) -> None:
        now = time.monotonic()
        while True:
            msg = self.bus.recv(timeout=0.0)
            if msg is None:
                break
            if msg.arbitration_id == CAN_ID_CMD_INPUT:
                wtype, max_load, wd = decode_cmd_0x7a(bytes(msg.data))
                self.max_load_reached = max_load
                if self.last_watchdog_bit is None or wd != self.last_watchdog_bit:
                    self.last_watchdog_bit = wd
                    self.last_watchdog_change_ts = now
                if wtype != WasteType.NONE and not self.state.flags["emergency_line_pressed"]:
                    self.state.waste_type = wtype

        self.watchdog_healthy = (now - self.last_watchdog_change_ts) <= self.watchdog_timeout_s

    async def run(self) -> None:
        self._running = True
        self.last_watchdog_change_ts = time.monotonic()
        while self._running:
            self._process_rx()
            self._step_physics()
            frames = encode_tx_frames(self.state, dword_endian=self.dword_endian)
            for arb_id, payload in frames.items():
                self.bus.send(
                    can.Message(arbitration_id=arb_id, data=payload, is_extended_id=False)
                )
            await asyncio.sleep(0.2)

    def stop(self) -> None:
        self._running = False
