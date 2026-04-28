"""
Minimal WebSocket transport used by Doubtrix.

This module implements the small RFC 6455 subset needed for text JSON frames:
handshake, send, receive, close, and asyncio server/client helpers. It avoids
external dependencies so the academic demo runs on a plain Python install.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import struct
import urllib.parse
from dataclasses import dataclass
from typing import Awaitable, Callable


GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class WebSocketError(RuntimeError):
    pass


@dataclass
class WebSocketConnection:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    mask_outgoing: bool
    path: str = "/"

    async def send_json(self, payload: dict) -> None:
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        await self._send_frame(data, opcode=1)

    async def recv_json(self) -> dict | None:
        data = await self._read_frame()
        if data is None:
            return None
        return json.loads(data.decode("utf-8"))

    async def close(self) -> None:
        try:
            await self._send_frame(b"", opcode=8)
        except OSError:
            pass
        finally:
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except OSError:
                pass

    async def _send_frame(self, payload: bytes, opcode: int) -> None:
        first = 0x80 | opcode
        length = len(payload)
        mask_bit = 0x80 if self.mask_outgoing else 0

        if length < 126:
            header = bytes([first, mask_bit | length])
        elif length < 65536:
            header = bytes([first, mask_bit | 126]) + struct.pack("!H", length)
        else:
            header = bytes([first, mask_bit | 127]) + struct.pack("!Q", length)

        if self.mask_outgoing:
            key = os.urandom(4)
            payload = bytes(byte ^ key[i % 4] for i, byte in enumerate(payload))
            header += key

        self.writer.write(header + payload)
        await self.writer.drain()

    async def _read_frame(self) -> bytes | None:
        header = await self.reader.readexactly(2)
        first, second = header
        opcode = first & 0x0F
        masked = bool(second & 0x80)
        length = second & 0x7F

        if length == 126:
            length = struct.unpack("!H", await self.reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await self.reader.readexactly(8))[0]

        mask = await self.reader.readexactly(4) if masked else b""
        payload = await self.reader.readexactly(length) if length else b""
        if masked:
            payload = bytes(byte ^ mask[i % 4] for i, byte in enumerate(payload))

        if opcode == 8:
            return None
        if opcode == 9:
            await self._send_frame(payload, opcode=10)
            return await self._read_frame()
        if opcode != 1:
            raise WebSocketError(f"Unsupported opcode {opcode}")
        return payload


async def connect_ws(uri: str) -> WebSocketConnection:
    parsed = urllib.parse.urlparse(uri)
    if parsed.scheme != "ws":
        raise WebSocketError("Only ws:// URIs are supported")

    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    path = parsed.path or "/"
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    reader, writer = await asyncio.open_connection(host, port)

    request = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    )
    writer.write(request.encode("ascii"))
    await writer.drain()

    response = await reader.readuntil(b"\r\n\r\n")
    if b" 101 " not in response.split(b"\r\n", 1)[0]:
        writer.close()
        await writer.wait_closed()
        raise WebSocketError(response.decode("latin1", errors="replace"))

    return WebSocketConnection(reader, writer, mask_outgoing=True, path=path)


async def start_ws_server(
    host: str,
    port: int,
    handler: Callable[[WebSocketConnection], Awaitable[None]],
) -> asyncio.Server:
    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            path, headers = await _read_handshake(reader)
            accept = _accept_value(headers["sec-websocket-key"])
            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            writer.write(response.encode("ascii"))
            await writer.drain()
            await handler(WebSocketConnection(reader, writer, mask_outgoing=False, path=path))
        except (asyncio.IncompleteReadError, ConnectionResetError, KeyError, OSError, WebSocketError):
            writer.close()
            try:
                await writer.wait_closed()
            except OSError:
                pass

    return await asyncio.start_server(on_client, host, port)


async def _read_handshake(reader: asyncio.StreamReader) -> tuple[str, dict[str, str]]:
    raw = await reader.readuntil(b"\r\n\r\n")
    lines = raw.decode("latin1").split("\r\n")
    method, path, _ = lines[0].split(" ", 2)
    if method != "GET":
        raise WebSocketError("Invalid WebSocket method")

    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip()
    return path, headers


def _accept_value(key: str) -> str:
    digest = hashlib.sha1((key + GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")
