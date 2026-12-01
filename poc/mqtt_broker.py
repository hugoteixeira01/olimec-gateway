"""Minimal pure-Python asyncio MQTT 3.1.1 broker for the OLIMEC POC.

Supports CONNECT/CONNACK, PUBLISH (QoS 0 & 1 with PUBACK), SUBSCRIBE/SUBACK,
PINGREQ/PINGRESP, and DISCONNECT so an ESP32 (PubSubClient) can connect directly
to the POC server with zero external broker setup.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Awaitable, Callable


def _encode_remaining_length(length: int) -> bytes:
    out = bytearray()
    while True:
        byte = length % 128
        length //= 128
        if length > 0:
            byte |= 0x80
        out.append(byte)
        if length == 0:
            break
    return bytes(out)


async def _read_remaining_length(reader: asyncio.StreamReader) -> int:
    multiplier = 1
    value = 0
    while True:
        b = (await reader.readexactly(1))[0]
        value += (b & 127) * multiplier
        if (b & 128) == 0:
            return value
        multiplier *= 128
        if multiplier > 128 * 128 * 128:
            raise ValueError("Malformed MQTT remaining length")


def _encode_utf8(text: str) -> bytes:
    raw = text.encode("utf-8")
    return len(raw).to_bytes(2, "big") + raw


def _topic_matches(pattern: str, topic: str) -> bool:
    p_parts = pattern.split("/")
    t_parts = topic.split("/")
    for i, p in enumerate(p_parts):
        if p == "#":
            return True
        if i >= len(t_parts):
            return False
        if p != "+" and p != t_parts[i]:
            return False
    return len(p_parts) == len(t_parts)


@dataclass
class _ClientSession:
    writer: asyncio.StreamWriter
    subscriptions: set[str] = field(default_factory=set)


class SimpleMqttBroker:
    def __init__(
        self,
        on_publish: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> None:
        self.on_publish = on_publish
        self._clients: list[_ClientSession] = []
        self._server: asyncio.AbstractServer | None = None

    async def start(self, host: str = "0.0.0.0", port: int = 1883) -> None:
        self._server = await asyncio.start_server(self._handle_client, host, port)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for c in list(self._clients):
            c.writer.close()
        self._clients.clear()

    async def publish(self, topic: str, payload: bytes) -> None:
        topic_bytes = _encode_utf8(topic)
        body = topic_bytes + payload
        packet = b"\x30" + _encode_remaining_length(len(body)) + body
        for c in list(self._clients):
            if any(_topic_matches(sub, topic) for sub in c.subscriptions):
                try:
                    c.writer.write(packet)
                    await c.writer.drain()
                except Exception:
                    pass

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        session = _ClientSession(writer=writer)
        self._clients.append(session)
        try:
            while True:
                header = await reader.readexactly(1)
                pkt_type = (header[0] >> 4) & 0x0F
                flags = header[0] & 0x0F
                rem_len = await _read_remaining_length(reader)
                payload = await reader.readexactly(rem_len) if rem_len > 0 else b""

                if pkt_type == 1:  # CONNECT
                    writer.write(b"\x20\x02\x00\x00")  # CONNACK accepted
                    await writer.drain()
                elif pkt_type == 3:  # PUBLISH
                    qos = (flags >> 1) & 0x03
                    t_len = int.from_bytes(payload[0:2], "big")
                    topic = payload[2 : 2 + t_len].decode("utf-8", errors="replace")
                    idx = 2 + t_len
                    if qos > 0:
                        pkt_id = payload[idx : idx + 2]
                        idx += 2
                        if qos == 1:
                            writer.write(b"\x40\x02" + pkt_id)  # PUBACK
                            await writer.drain()
                    msg_bytes = payload[idx:]
                    if self.on_publish is not None:
                        await self.on_publish(topic, msg_bytes)
                    await self.publish(topic, msg_bytes)
                elif pkt_type == 8:  # SUBSCRIBE
                    pkt_id = payload[0:2]
                    idx = 2
                    rcodes = bytearray()
                    while idx < len(payload):
                        t_len = int.from_bytes(payload[idx : idx + 2], "big")
                        topic_filter = payload[idx + 2 : idx + 2 + t_len].decode("utf-8")
                        idx += 2 + t_len + 1  # +1 for QoS byte
                        session.subscriptions.add(topic_filter)
                        rcodes.append(0x00)
                    body = pkt_id + bytes(rcodes)
                    writer.write(b"\x90" + _encode_remaining_length(len(body)) + body)
                    await writer.drain()
                elif pkt_type == 12:  # PINGREQ
                    writer.write(b"\xD0\x00")  # PINGRESP
                    await writer.drain()
                elif pkt_type == 14:  # DISCONNECT
                    break
        except (asyncio.IncompleteReadError, ConnectionError, ValueError):
            pass
        finally:
            if session in self._clients:
                self._clients.remove(session)
            writer.close()
