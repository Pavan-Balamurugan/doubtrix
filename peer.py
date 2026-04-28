"""
Core peer node for Doubtrix.

Each peer acts as a processor-level node: it routes doubts, answers questions,
updates local shared state, coordinates 3PC transactions, participates in
checkpointing, and stores DFS replicas.
"""

from __future__ import annotations

import argparse
import asyncio
import time
import uuid
from dataclasses import asdict
from typing import Any

from checkpoint import CheckpointStore
from dfs import LightweightDFS
from sync import DuplicateFilter, LogicalClock, SharedState
from transaction import ThreePhaseCommit
from ws import WebSocketConnection, connect_ws, start_ws_server


class PeerNode:
    def __init__(
        self,
        peer_id: str,
        host: str = "127.0.0.1",
        port: int = 9001,
        bootstrap_uri: str = "ws://127.0.0.1:8765",
    ) -> None:
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.address = f"ws://{host}:{port}"
        self.bootstrap_uri = bootstrap_uri
        self.clock = LogicalClock()
        self.duplicates = DuplicateFilter()
        self.state = SharedState()
        self.peers: dict[str, dict[str, Any]] = {}
        self.active_doubts: dict[str, dict[str, Any]] = {}
        self.reputation: dict[str, int] = {peer_id: 0}
        self.wait_for: dict[str, set[str]] = {}
        self.dfs = LightweightDFS(peer_id)
        self.checkpoints = CheckpointStore(peer_id)
        self.transactions = ThreePhaseCommit(self)
        self.server: asyncio.Server | None = None

    async def start(self) -> None:
        self.server = await start_ws_server(self.host, self.port, self.handle_connection)
        await self.join_network()
        self.restore_checkpoint()
        print(f"{self.peer_id} listening on {self.address}")

    async def stop(self) -> None:
        if self.server:
            self.server.close()
            self.server = None

    async def join_network(self) -> None:
        message = self.envelope({"type": "JOIN", "host": self.host, "port": self.port}, ttl=1)
        conn = await connect_ws(self.bootstrap_uri)
        await conn.send_json(message)
        reply = await conn.recv_json()
        await conn.close()
        for peer in reply.get("peers", []):
            if peer["peer_id"] != self.peer_id:
                self.peers[peer["peer_id"]] = peer

    async def handle_connection(self, conn: WebSocketConnection) -> None:
        try:
            while True:
                message = await conn.recv_json()
                if message is None:
                    return
                reply = await self.handle_message(message)
                if reply is not None:
                    await conn.send_json(reply)
        except (ConnectionResetError, OSError):
            return

    async def handle_message(self, message: dict[str, Any]) -> dict[str, Any] | None:
        self.clock.update(message.get("logical_time"))
        msg_type = message.get("type")
        sender = message.get("sender_peer_id")
        if sender and sender != self.peer_id and "address" in message:
            self.peers[sender] = {"peer_id": sender, "address": message["address"]}

        if msg_type in {"CANCOMMIT", "PRECOMMIT", "DOCOMMIT", "ABORT"}:
            result = await self.transactions.participant_handle(message)
            return self.envelope({msg_type.lower(): result, **(result or {})}, ttl=1)

        message_id = message.get("message_id")
        if message_id and not self.duplicates.remember(message_id):
            return None

        if msg_type == "DOUBT":
            await self.receive_doubt(message)
            await self.forward(message)
        elif msg_type == "ANSWER":
            await self.receive_answer(message)
            await self.forward(message)
        elif msg_type == "CHECKPOINT":
            await self.save_checkpoint()
            return self.envelope({"type": "CHECKPOINT", "ack": "SAVED"}, ttl=1)
        return None

    def envelope(self, message: dict[str, Any], ttl: int = 4) -> dict[str, Any]:
        return {
            "message_id": message.get("message_id", f"msg-{uuid.uuid4().hex[:12]}"),
            "sender_peer_id": self.peer_id,
            "address": self.address,
            "ttl": ttl,
            "logical_time": self.clock.tick(),
            **message,
        }

    async def submit_doubt(self, text: str) -> dict[str, Any]:
        doubt_id = f"doubt-{uuid.uuid4().hex[:8]}"
        payload = {
            "type": "DOUBT",
            "doubt_id": doubt_id,
            "text": text,
            "route": [self.peer_id],
            "created_at": time.time(),
        }
        await self.receive_doubt(payload)
        await self.broadcast(self.envelope(payload))
        return self.active_doubts[doubt_id]

    async def answer_doubt(
        self,
        doubt_id: str,
        answer_text: str,
        fail_after_precommit: bool = False,
    ) -> tuple[bool, list[str]]:
        doubt = self.active_doubts.get(doubt_id)
        if not doubt:
            raise ValueError(f"Unknown doubt {doubt_id}")

        record = {
            "answer_id": f"answer-{uuid.uuid4().hex[:8]}",
            "doubt_id": doubt_id,
            "answer": answer_text,
            "answerer": self.peer_id,
            "version": 1,
            "created_at": time.time(),
        }
        participants = list(dict.fromkeys(doubt.get("route", []) + [self.peer_id]))
        ok, flow = await self.transactions.coordinate(record, participants, fail_after_precommit)
        if ok:
            await self.broadcast_answer(record)
        return ok, flow

    async def receive_doubt(self, message: dict[str, Any]) -> None:
        doubt_id = message["doubt_id"]

        def apply() -> None:
            route = list(dict.fromkeys(message.get("route", []) + [self.peer_id]))
            self.active_doubts[doubt_id] = {
                "doubt_id": doubt_id,
                "text": message["text"],
                "route": route,
                "created_at": message.get("created_at", time.time()),
            }
            self.dfs.put(
                doubt_id,
                "doubt",
                self.active_doubts[doubt_id],
                owner_address=self.address,
                version=1,
            )

        await self.state.mutate(apply)

    async def receive_answer(self, message: dict[str, Any]) -> None:
        record = message.get("record") or message
        await self.apply_committed_record(record)

    async def apply_committed_record(self, record: dict[str, Any]) -> None:
        def apply() -> None:
            existing = self.dfs.get(record["answer_id"])
            if existing and existing.version >= record.get("version", 1):
                return
            self.dfs.put(record["answer_id"], "answer", record, self.address, record.get("version", 1))
            self.reputation[record["answerer"]] = self.reputation.get(record["answerer"], 0) + 1

        await self.state.mutate(apply)

    async def can_accept_transaction(self, record: dict[str, Any]) -> bool:
        return bool(record.get("answer_id") and record.get("doubt_id"))

    async def request_transaction(
        self,
        peer_id: str,
        msg_type: str,
        tx_id: str,
        record: dict[str, Any],
        timeout: float,
    ) -> dict[str, Any] | None:
        self.wait_for.setdefault(self.peer_id, set()).add(peer_id)
        try:
            reply = await asyncio.wait_for(
                self.send_to_peer(peer_id, {"type": msg_type, "tx_id": tx_id, "record": record}, expect_reply=True),
                timeout=timeout,
            )
            return reply
        finally:
            self.wait_for.get(self.peer_id, set()).discard(peer_id)

    async def send_to_peer(
        self,
        peer_id: str,
        message: dict[str, Any],
        expect_reply: bool = False,
    ) -> dict[str, Any] | None:
        peer = self.peers.get(peer_id)
        if not peer:
            return None
        conn = await connect_ws(peer["address"])
        await conn.send_json(self.envelope(message, ttl=1))
        reply = await conn.recv_json() if expect_reply else None
        await conn.close()
        return reply

    async def broadcast(self, message: dict[str, Any]) -> None:
        await asyncio.gather(
            *[
                self._send_raw(peer_id, message)
                for peer_id in self.peers
                if peer_id != self.peer_id
            ],
            return_exceptions=True,
        )

    async def broadcast_answer(self, record: dict[str, Any]) -> None:
        await self.broadcast(self.envelope({"type": "ANSWER", "record": record}))

    async def forward(self, message: dict[str, Any]) -> None:
        ttl = int(message.get("ttl", 0)) - 1
        if ttl <= 0:
            return
        forwarded = {**message, "ttl": ttl}
        await self.broadcast(forwarded)

    async def _send_raw(self, peer_id: str, message: dict[str, Any]) -> None:
        peer = self.peers.get(peer_id)
        if not peer:
            return
        conn = await connect_ws(peer["address"])
        await conn.send_json(message)
        await conn.close()

    async def save_checkpoint(self) -> dict[str, Any]:
        snapshot = {
            "peer_id": self.peer_id,
            "peers": self.peers,
            "active_doubts": self.active_doubts,
            "reputation": self.reputation,
            "dfs_records": self.dfs.all_records(),
            "logical_time": self.clock.value,
        }
        return self.checkpoints.save(snapshot)

    async def coordinated_checkpoint(self) -> list[str]:
        saved = [self.peer_id]
        await self.save_checkpoint()
        replies = await asyncio.gather(
            *[
                self.send_to_peer(peer_id, {"type": "CHECKPOINT"}, expect_reply=True)
                for peer_id in self.peers
            ],
            return_exceptions=True,
        )
        for peer_id, reply in zip(self.peers, replies):
            if isinstance(reply, dict) and reply.get("ack") == "SAVED":
                saved.append(peer_id)
        return saved

    def restore_checkpoint(self) -> bool:
        snapshot = self.checkpoints.load()
        if not snapshot:
            return False
        self.peers.update(snapshot.get("peers", {}))
        self.active_doubts.update(snapshot.get("active_doubts", {}))
        self.reputation.update(snapshot.get("reputation", {}))
        self.clock.value = max(self.clock.value, snapshot.get("logical_time", 0))
        self.dfs.restore_records(snapshot.get("dfs_records", []))
        return True

    def detect_wait_cycle(self) -> list[str] | None:
        for start in self.wait_for:
            stack = [(start, [start])]
            while stack:
                node, path = stack.pop()
                for nxt in self.wait_for.get(node, set()):
                    if nxt == start:
                        return path + [start]
                    if nxt not in path:
                        stack.append((nxt, path + [nxt]))
        return None

    def status(self) -> dict[str, Any]:
        return {
            "peer_id": self.peer_id,
            "address": self.address,
            "peers": sorted(self.peers),
            "active_doubts": list(self.active_doubts.values()),
            "reputation": self.reputation,
            "dfs_files": [asdict(record) for record in self.dfs.records.values()],
        }


async def main() -> None:
    parser = argparse.ArgumentParser(description="Run a Doubtrix peer node")
    parser.add_argument("--id", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--bootstrap", default="ws://127.0.0.1:8765")
    args = parser.parse_args()

    peer = PeerNode(args.id, args.host, args.port, args.bootstrap)
    await peer.start()
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
