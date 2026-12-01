"""Farid T1 PLUS Industria 4.0 CAN1 protocol codec.

Implements all 9 standard 11-bit CAN frames defined in PN_Trasmissione_Industria4.0_01.xlsx:
- TX from Farid C2 (200 ms): 0x64, 0x65, 0x66, 0x67, 0x80, 0x81, 0x82, 0x83
- RX by Farid C2 (200 ms): 0x7A (max load, waste type selection, 1 s watchdog clock)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Literal

Endianness = Literal["little", "big"]

CAN_ID_COUNTERS_1 = 0x064
CAN_ID_COUNTERS_2 = 0x065
CAN_ID_COUNTERS_ALARMS_1 = 0x066
CAN_ID_STATUS_ALARMS_2 = 0x067
CAN_ID_CMD_INPUT = 0x07A
CAN_ID_SW_REL_1 = 0x080
CAN_ID_SW_REL_2 = 0x081
CAN_ID_SW_REL_3_VEHICLE = 0x082
CAN_ID_EQUIPMENT_SERIAL = 0x083

TX_CAN_IDS = (
    CAN_ID_COUNTERS_1,
    CAN_ID_COUNTERS_2,
    CAN_ID_COUNTERS_ALARMS_1,
    CAN_ID_STATUS_ALARMS_2,
    CAN_ID_SW_REL_1,
    CAN_ID_SW_REL_2,
    CAN_ID_SW_REL_3_VEHICLE,
    CAN_ID_EQUIPMENT_SERIAL,
)


class WasteType(str, Enum):
    NONE = "NONE"
    MIXED_WASTE = "MIXED_WASTE"
    GLASS = "GLASS"
    ORGANIC = "ORGANIC"
    PLASTIC = "PLASTIC"
    PAPER = "PAPER"


# Bit positions in 0x67 Byte 2 (feedback) and 0x7A Byte 0 (command)
_WASTE_0X67_BIT: dict[WasteType, int] = {
    WasteType.MIXED_WASTE: 1,
    WasteType.GLASS: 2,
    WasteType.ORGANIC: 3,
    WasteType.PLASTIC: 4,
    WasteType.PAPER: 5,
}

_WASTE_0X7A_BIT: dict[WasteType, int] = {
    WasteType.MIXED_WASTE: 2,
    WasteType.GLASS: 3,
    WasteType.ORGANIC: 4,
    WasteType.PLASTIC: 5,
    WasteType.PAPER: 6,
}

# Alarm/status bit definitions for 0x66 Byte 6 & Byte 7 and 0x67 Byte 0 & Byte 1
_0X66_B6_FLAGS = (
    (0, "body_out_of_profile"),
    (1, "right_footboard_usable"),
    (2, "left_footboard_usable"),
    (3, "right_stabilizer_not_rest"),
    (4, "left_stabilizer_not_rest"),
    (5, "engine_off"),
    (6, "ejection_plate_not_retracted"),
    (7, "rear_tailgate_open"),
)

_0X66_B7_FLAGS = (
    (0, "roof_not_closed"),
    (1, "hydraulic_oil_low"),
    (2, "dust_suppression_water_low"),
    (3, "disinfectant_tank_low"),
    (4, "arms_1100_open"),
    (5, "arms_1700_ochner_open"),
    (6, "hydraulic_oil_temp_high"),
    (7, "filters_clogged_alarm"),
)

_0X67_B0_FLAGS = (
    (2, "operator_on_right_footboard"),
    (3, "operator_on_left_footboard"),
    (4, "ultrasonic_fault"),
    (5, "maintenance_overdue"),
    (6, "inspection_door_open"),
    (7, "emergency_line_pressed"),
)

_0X67_B1_FLAGS = (
    (0, "vehicle_brake_lock_active"),
    (1, "speed_limiter_30km_active"),
    (2, "speed_limiter_6km_active"),
    (3, "lifter_encoder_fault"),
    (4, "pto_active"),
    (5, "compaction_bypass_fault"),
    (6, "compaction_idle"),
)

CRITICAL_ALARM_KEYS = frozenset(
    {
        "emergency_line_pressed",
        "hydraulic_oil_temp_high",
        "hydraulic_oil_low",
        "filters_clogged_alarm",
        "ultrasonic_fault",
        "lifter_encoder_fault",
        "compaction_bypass_fault",
        "maintenance_overdue",
        "inspection_door_open",
        "body_out_of_profile",
    }
)


@dataclass
class FaridTruckState:
    """Decoded full state of a Farid T1 PLUS unit.

    Defaults are intentionally blank/zeroed so an unplugged or silent CAN bus
    never fabricates telemetry. Use ``FaridTruckState.demo_defaults()`` for
    simulators and fixtures.
    """

    pto_work_hours: int = 0
    bin_lifter_cycles: int = 0
    compaction_cycles: int = 0
    discharge_cycles: int = 0
    hydraulic_oil_temp_c: int = 0
    compactor_pressure_bar: int = 0
    vehicle_speed_kmh: int = 0
    engine_rpm: int = 0

    waste_type: WasteType = WasteType.NONE
    rpm_increase_requested: bool = False
    ejection_plate_fully_retracted: bool = False
    lifter_moving_up: bool = False
    lifter_moving_down: bool = False
    can_heartbeat_pulse: bool = False

    sw_release: str = ""
    equipment_serial: str = ""

    flags: dict[str, bool] = field(
        default_factory=lambda: {
            "body_out_of_profile": False,
            "right_footboard_usable": False,
            "left_footboard_usable": False,
            "right_stabilizer_not_rest": False,
            "left_stabilizer_not_rest": False,
            "engine_off": False,
            "ejection_plate_not_retracted": False,
            "rear_tailgate_open": False,
            "roof_not_closed": False,
            "hydraulic_oil_low": False,
            "dust_suppression_water_low": False,
            "disinfectant_tank_low": False,
            "arms_1100_open": False,
            "arms_1700_ochner_open": False,
            "hydraulic_oil_temp_high": False,
            "filters_clogged_alarm": False,
            "operator_on_right_footboard": False,
            "operator_on_left_footboard": False,
            "ultrasonic_fault": False,
            "maintenance_overdue": False,
            "inspection_door_open": False,
            "emergency_line_pressed": False,
            "vehicle_brake_lock_active": False,
            "speed_limiter_30km_active": False,
            "speed_limiter_6km_active": False,
            "lifter_encoder_fault": False,
            "pto_active": False,
            "compaction_bypass_fault": False,
            "compaction_idle": True,
        }
    )

    @classmethod
    def demo_defaults(
        cls,
        equipment_serial: str = "FRD0041928",
        sw_release: str = "T1PLUS_IND40_v01.04",
    ) -> "FaridTruckState":
        state = cls(
            hydraulic_oil_temp_c=42,
            waste_type=WasteType.MIXED_WASTE,
            ejection_plate_fully_retracted=True,
            sw_release=sw_release,
            equipment_serial=equipment_serial,
        )
        state.flags["right_footboard_usable"] = True
        state.flags["left_footboard_usable"] = True
        return state

    def active_alarms(self) -> list[str]:
        return sorted(k for k in CRITICAL_ALARM_KEYS if self.flags.get(k, False))


def _unpack_dword(buf: bytes | bytearray, offset: int, endian: Endianness) -> int:
    return int.from_bytes(buf[offset : offset + 4], byteorder=endian, signed=False)


def _pack_dword(value: int, endian: Endianness) -> bytes:
    return int(value & 0xFFFFFFFF).to_bytes(4, byteorder=endian, signed=False)


def _set_bits(byte_val: int, flags: dict[str, bool], mapping: tuple[tuple[int, str], ...]) -> int:
    for bit, key in mapping:
        if flags.get(key, False):
            byte_val |= 1 << bit
    return byte_val


def _read_bits(byte_val: int, flags: dict[str, bool], mapping: tuple[tuple[int, str], ...]) -> None:
    for bit, key in mapping:
        flags[key] = bool((byte_val >> bit) & 1)


def _ascii_pad(text: str, length: int) -> bytes:
    raw = text.encode("ascii", errors="replace")[:length]
    return raw.ljust(length, b" ")


def _ascii_clean(raw: bytes) -> str:
    return bytes(b if 32 <= b <= 126 else 32 for b in raw).decode("ascii").strip()


def encode_tx_frames(state: FaridTruckState, dword_endian: Endianness = "little") -> dict[int, bytes]:
    """Encode all 8 Farid C2 TX frames (0x64..0x67, 0x80..0x83)."""
    f64 = _pack_dword(state.pto_work_hours, dword_endian) + _pack_dword(
        state.bin_lifter_cycles, dword_endian
    )
    f65 = _pack_dword(state.compaction_cycles, dword_endian) + b"\x00\x00\x00\x00"

    b6 = _set_bits(0, state.flags, _0X66_B6_FLAGS)
    b7 = _set_bits(0, state.flags, _0X66_B7_FLAGS)
    f66 = (
        _pack_dword(state.discharge_cycles, dword_endian)
        + bytes([0, state.hydraulic_oil_temp_c & 0xFF, b6, b7])
    )

    s0 = _set_bits(0, state.flags, _0X67_B0_FLAGS)
    s1 = _set_bits(0, state.flags, _0X67_B1_FLAGS)
    s2 = 1 if state.ejection_plate_fully_retracted else 0
    if state.waste_type in _WASTE_0X67_BIT:
        s2 |= 1 << _WASTE_0X67_BIT[state.waste_type]
    if state.rpm_increase_requested:
        s2 |= 1 << 6
    s3 = state.compactor_pressure_bar & 0xFF
    s7 = (
        (1 if state.lifter_moving_up else 0)
        | ((1 if state.lifter_moving_down else 0) << 1)
        | ((1 if state.can_heartbeat_pulse else 0) << 7)
    )
    f67 = bytes([s0, s1, s2, s3, 0, 0, 0, s7])

    sw = _ascii_pad(state.sw_release, 20)
    ser = _ascii_pad(state.equipment_serial, 10)
    f80 = sw[0:8]
    f81 = sw[8:16]
    f82 = sw[16:20] + bytes(
        [
            state.vehicle_speed_kmh & 0xFF,
            (state.engine_rpm // 100) & 0xFF,
        ]
    ) + ser[0:2]
    f83 = ser[2:10]

    return {
        CAN_ID_COUNTERS_1: f64,
        CAN_ID_COUNTERS_2: f65,
        CAN_ID_COUNTERS_ALARMS_1: f66,
        CAN_ID_STATUS_ALARMS_2: f67,
        CAN_ID_SW_REL_1: f80,
        CAN_ID_SW_REL_2: f81,
        CAN_ID_SW_REL_3_VEHICLE: f82,
        CAN_ID_EQUIPMENT_SERIAL: f83,
    }


def decode_frame_into_state(
    arb_id: int,
    data: bytes,
    state: FaridTruckState,
    string_buf: dict[int, bytes] | None = None,
    dword_endian: Endianness = "little",
) -> bool:
    """Decode one CAN frame into `state`. Returns True if `arb_id` is a known Farid TX ID."""
    if len(data) < 8:
        data = data.ljust(8, b"\x00")

    if arb_id == CAN_ID_COUNTERS_1:
        state.pto_work_hours = _unpack_dword(data, 0, dword_endian)
        state.bin_lifter_cycles = _unpack_dword(data, 4, dword_endian)
    elif arb_id == CAN_ID_COUNTERS_2:
        state.compaction_cycles = _unpack_dword(data, 0, dword_endian)
    elif arb_id == CAN_ID_COUNTERS_ALARMS_1:
        state.discharge_cycles = _unpack_dword(data, 0, dword_endian)
        state.hydraulic_oil_temp_c = data[5]
        _read_bits(data[6], state.flags, _0X66_B6_FLAGS)
        _read_bits(data[7], state.flags, _0X66_B7_FLAGS)
    elif arb_id == CAN_ID_STATUS_ALARMS_2:
        _read_bits(data[0], state.flags, _0X67_B0_FLAGS)
        _read_bits(data[1], state.flags, _0X67_B1_FLAGS)
        state.ejection_plate_fully_retracted = bool(data[2] & 1)
        state.rpm_increase_requested = bool((data[2] >> 6) & 1)
        detected = WasteType.NONE
        for wtype, bit in _WASTE_0X67_BIT.items():
            if (data[2] >> bit) & 1:
                detected = wtype
                break
        state.waste_type = detected
        state.compactor_pressure_bar = data[3]
        state.lifter_moving_up = bool(data[7] & 1)
        state.lifter_moving_down = bool((data[7] >> 1) & 1)
        state.can_heartbeat_pulse = bool((data[7] >> 7) & 1)
    elif arb_id in (CAN_ID_SW_REL_1, CAN_ID_SW_REL_2, CAN_ID_SW_REL_3_VEHICLE, CAN_ID_EQUIPMENT_SERIAL):
        if arb_id == CAN_ID_SW_REL_3_VEHICLE:
            state.vehicle_speed_kmh = data[4]
            state.engine_rpm = data[5] * 100
        if string_buf is not None:
            string_buf[arb_id] = bytes(data)
            if CAN_ID_SW_REL_1 in string_buf and CAN_ID_SW_REL_2 in string_buf and CAN_ID_SW_REL_3_VEHICLE in string_buf:
                sw_bytes = string_buf[CAN_ID_SW_REL_1] + string_buf[CAN_ID_SW_REL_2] + string_buf[CAN_ID_SW_REL_3_VEHICLE][:4]
                state.sw_release = _ascii_clean(sw_bytes)
            if CAN_ID_SW_REL_3_VEHICLE in string_buf and CAN_ID_EQUIPMENT_SERIAL in string_buf:
                ser_bytes = string_buf[CAN_ID_SW_REL_3_VEHICLE][6:8] + string_buf[CAN_ID_EQUIPMENT_SERIAL]
                state.equipment_serial = _ascii_clean(ser_bytes)
    else:
        return False
    return True


def encode_cmd_0x7a(
    waste_type: WasteType = WasteType.NONE,
    max_load_reached: bool = False,
    watchdog_clock: bool = False,
) -> bytes:
    """Encode 0x7A command frame sent by the telematics gateway to Farid C2."""
    b0 = 1 if max_load_reached else 0
    if waste_type in _WASTE_0X7A_BIT:
        b0 |= 1 << _WASTE_0X7A_BIT[waste_type]
    if watchdog_clock:
        b0 |= 1 << 7
    return bytes([b0, 0, 0, 0, 0, 0, 0, 0])


def decode_cmd_0x7a(data: bytes) -> tuple[WasteType, bool, bool]:
    """Decode 0x7A frame -> (waste_type, max_load_reached, watchdog_clock)."""
    b0 = data[0] if data else 0
    max_load = bool(b0 & 1)
    watchdog = bool((b0 >> 7) & 1)
    wtype = WasteType.NONE
    for candidate, bit in _WASTE_0X7A_BIT.items():
        if (b0 >> bit) & 1:
            wtype = candidate
            break
    return wtype, max_load, watchdog
