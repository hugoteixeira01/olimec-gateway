"""CAN Hardware Abstraction Layer (HAL) for virtual, SLCAN (ESP32/STM32), and SocketCAN."""

from __future__ import annotations

import can


def create_can_bus(
    interface: str = "virtual",
    channel: str = "farid-can1",
    bitrate: int = 250_000,
    receive_own_messages: bool = False,
) -> can.BusABC:
    """Create a python-can Bus instance for the configured backend.

    - `virtual`: In-process virtual CAN bus (laptop-only demo & tests)
    - `slcan`: USB Serial SLCAN (e.g. ESP32 HW-394 or STM32 Blackpill on COMx / /dev/ttyUSB0)
    - `socketcan`: Linux SocketCAN (e.g. Raspberry Pi MCP2515 on can0)
    """
    kwargs: dict = {
        "interface": interface,
        "channel": channel,
        "receive_own_messages": receive_own_messages,
    }
    if interface in ("slcan", "socketcan"):
        kwargs["bitrate"] = bitrate
    return can.interface.Bus(**kwargs)
