"""Pure-Python asyncio MQTT 3.1.1 client for decoupled Edge Gateway <-> Cloud transport.

Works with both the built-in ``SimpleMqttBroker`` and standard production brokers
(Mosquitto, EMQX, HiveMQ, AWS IoT Core) with optional TLS and username/password.
Supports CONNECT/CONNACK, PUBLISH (QoS 0 & QoS 1 with PUBACK), SUBSCRIBE/SUBACK,
PINGREQ/PINGRESP, and clean DISCONNECT.
"""

from __future__ import annotations

import asyncio
import ssl
from typing import Awaitable, Callable

from .mqtt_broker import _encode_remaining_length, _encode_utf8, _read_remaining_length


class AsyncMqttClient:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 1883,
        client_id: str = "farid-edge-gw",
        keepalive_s: int = 30,
        username: str | None = None,
        password: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
        on_message: Callable[[str, bytes], Awaitable[None]] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.keepalive_s = keepalive_s
        self.username = username
        self.password = password
        self.ssl_context = ssl_context
        self.on_message = on_message

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._rx_task: asyncio.Task | None = None
        self._ping_task: asyncio.Task | None = None
        self._next_pkt_id = 1
        self._pending_acks: dict[int, asyncio.Future[None]] = {}
        self._connected = False

    @property
    def connected(self) -> bool:
        return self._connected and self._writer is not None and not self._writer.is_closing()

    def _alloc_pkt_id(self) -> int:
        pid = self._next_pkt_id
        self._next_pkt_id = (self._next_pkt_id % 65535) + 1
        return pid

    async def connect(self, timeout_s: float = 5.0) -> None:
        await self.close()
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port, ssl=self.ssl_context),
            timeout=timeout_s,
        )

        # MQTT 3.1.1 CONNECT packet
        flags = 0x02  # Clean Session
        payload = bytearray(_encode_utf8(self.client_id))
        if self.username is not None:
            flags |= 0x80
            payload.extend(_encode_utf8(self.username))
            if self.password is not None:
                flags |= 0x40
                payload.extend(_encode_utf8(self.password))

        var_header = (
            _encode_utf8("MQTT")
            + bytes([0x04, flags])
            + self.keepalive_s.to_bytes(2, "big")
        )
        body = var_header + bytes(payload)
        pkt = b"\x10" + _encode_remaining_length(len(body)) + body
        self._writer.write(pkt)
        await self._writer.drain()

        # Expect CONNACK (0x20 0x02 <sp> <rc>)
        connack = await asyncio.wait_for(self._reader.readexactly(4), timeout=timeout_s)
        if connack[0] != 0x20 or connack[1] != 0x02 or connack[3] != 0x00:
            await self.close()
            raise ConnectionError(f"MQTT CONNACK rejected: {connack.hex()}")

        self._connected = True
        self._rx_task = asyncio.create_task(self._rx_loop())
        self._ping_task = asyncio.create_task(self._ping_loop())

    async def subscribe(self, topic_filter: str, qos: int = 1, timeout_s: float = 5.0) -> None:
        if not self.connected or self._writer is None:
            raise ConnectionError("MQTT client not connected")
        pkt_id = self._alloc_pkt_id()
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._pending_acks[pkt_id] = fut

        body = pkt_id.to_bytes(2, "big") + _encode_utf8(topic_filter) + bytes([qos & 0x03])
        pkt = b"\x82" + _encode_remaining_length(len(body)) + body
        self._writer.write(pkt)
        await self._writer.drain()
        try:
            await asyncio.wait_for(fut, timeout=timeout_s)
        finally:
            self._pending_acks.pop(pkt_id, None)

    async def publish(
        self,
        topic: str,
        payload: bytes,
        qos: int = 1,
        retain: bool = False,
        timeout_s: float = 5.0,
    ) -> None:
        if not self.connected or self._writer is None:
            raise ConnectionError("MQTT client not connected")
        header = 0x30 | ((qos & 0x03) << 1) | (1 if retain else 0)
        topic_bytes = _encode_utf8(topic)

        if qos == 1:
            pkt_id = self._alloc_pkt_id()
            fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._pending_acks[pkt_id] = fut
            body = topic_bytes + pkt_id.to_bytes(2, "big") + payload
            pkt = bytes([header]) + _encode_remaining_length(len(body)) + body
            self._writer.write(pkt)
            await self._writer.drain()
            try:
                await asyncio.wait_for(fut, timeout=timeout_s)
            finally:
                self._pending_acks.pop(pkt_id, None)
        else:
            body = topic_bytes + payload
            pkt = bytes([header]) + _encode_remaining_length(len(body)) + body
            self._writer.write(pkt)
            await self._writer.drain()

    async def _rx_loop(self) -> None:
        assert self._reader is not None and self._writer is not None
        try:
            while self._connected:
                header = await self._reader.readexactly(1)
                pkt_type = (header[0] >> 4) & 0x0F
                flags = header[0] & 0x0F
                rem_len = await _read_remaining_length(self._reader)
                payload = await self._reader.readexactly(rem_len) if rem_len > 0 else b""

                if pkt_type == 3:  # PUBLISH
                    qos = (flags >> 1) & 0x03
                    t_len = int.from_bytes(payload[0:2], "big")
                    topic = payload[2 : 2 + t_len].decode("utf-8", errors="replace")
                    idx = 2 + t_len
                    if qos > 0:
                        pkt_id = payload[idx : idx + 2]
                        idx += 2
                        if qos == 1:
                            self._writer.write(b"\x40\x02" + pkt_id)
                            await self._writer.drain()
                    msg_bytes = payload[idx:]
                    if self.on_message is not None:
                        asyncio.create_task(self.on_message(topic, msg_bytes))
                elif pkt_type in (4, 9):  # PUBACK or SUBACK
                    pkt_id = int.from_bytes(payload[0:2], "big")
                    fut = self._pending_acks.get(pkt_id)
                    if fut is not None and not fut.done():
                        fut.set_result(None)
                elif pkt_type == 13:  # PINGRESP
                    pass
        except (asyncio.CancelledError, asyncio.IncompleteReadError, ConnectionError, ValueError):
            pass
        finally:
            self._connected = False
            for fut in self._pending_acks.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("MQTT connection closed"))
            self._pending_acks.clear()

    async def _ping_loop(self) -> None:
        interval = max(5.0, self.keepalive_s / 2.0)
        try:
            while self._connected and self._writer is not None:
                await asyncio.sleep(interval)
                if self.connected and self._writer is not None:
                    self._writer.write(b"\xC0\x00")  # PINGREQ
                    await self._writer.drain()
        except (asyncio.CancelledError, ConnectionError):
            pass

    async def close(self) -> None:
        self._connected = False
        for task in (self._rx_task, self._ping_task):
            if task is not None and not task.done():
                task.cancel()
        self._rx_task = None
        self._ping_task = None
        if self._writer is not None:
            try:
                if not self._writer.is_closing():
                    self._writer.write(b"\xE0\x00")  # DISCONNECT
                    await self._writer.drain()
            except Exception:
                pass
            self._writer.close()
            self._writer = None
        self._reader = None
