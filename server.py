"""
Bootstrap server for Doubtrix.

The server performs peer discovery only. It keeps a volatile registry of peer
IDs and WebSocket addresses, then returns the current peer list on JOIN.
"""

from __future__ import annotations

import argparse
import asyncio
import time
from typing import Any

from ws import WebSocketConnection, start_ws_server


class BootstrapServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 8765) -> None:
        self.host = host
        self.port = port
        self.peers: dict[str, dict[str, Any]] = {}
        self.server: asyncio.Server | None = None

    async def start(self) -> None:
        self.server = await start_ws_server(self.host, self.port, self.handle)
        print(f"Bootstrap server listening on ws://{self.host}:{self.port}")

    async def stop(self) -> None:
        if self.server:
            self.server.close()
            self.server = None

    async def handle(self, conn: WebSocketConnection) -> None:
        while True:
            message = await conn.recv_json()
            if message is None:
                return

            if message.get("type") == "JOIN":
                peer_id = message["sender_peer_id"]
                host = message.get("host", "127.0.0.1")
                port = int(message["port"])
                self.peers[peer_id] = {
                    "peer_id": peer_id,
                    "host": host,
                    "port": port,
                    "address": f"ws://{host}:{port}",
                    "last_seen": time.time(),
                }
                await conn.send_json(
                    {
                        "type": "JOIN",
                        "status": "OK",
                        "sender_peer_id": "bootstrap",
                        "message_id": "bootstrap-join",
                        "ttl": 1,
                        "peers": list(self.peers.values()),
                    }
                )


async def main() -> None:
    parser = argparse.ArgumentParser(description="Doubtrix bootstrap server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()

    server = BootstrapServer(args.host, args.port)
    await server.start()
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
