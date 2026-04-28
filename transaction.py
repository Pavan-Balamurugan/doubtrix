"""
Three-Phase Commit implementation for doubt-answer-reputation transactions.

The coordinator runs CanCommit, PreCommit, and DoCommit. Participants store the
pending transaction during PreCommit and commit after timeout if the coordinator
fails after that phase, demonstrating the non-blocking advantage over 2PC.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class PendingTransaction:
    tx_id: str
    record: dict[str, Any]
    state: str = "init"
    participants: list[str] = field(default_factory=list)


class ThreePhaseCommit:
    def __init__(self, peer: Any, timeout: float = 2.0) -> None:
        self.peer = peer
        self.timeout = timeout
        self.pending: dict[str, PendingTransaction] = {}

    async def coordinate(
        self,
        record: dict[str, Any],
        participants: list[str],
        fail_after_precommit: bool = False,
    ) -> tuple[bool, list[str]]:
        tx_id = f"tx-{uuid.uuid4().hex[:10]}"
        participants = sorted(set(peer for peer in participants if peer != self.peer.peer_id))
        flow = [f"{tx_id}: coordinator={self.peer.peer_id} participants={participants}"]

        if not participants:
            await self.peer.apply_committed_record(record)
            return True, flow + ["local commit only"]

        votes = await self._ask_all("CANCOMMIT", tx_id, participants, record)
        flow.append(f"CanCommit votes={votes}")
        if not votes or any(vote != "YES" for vote in votes.values()):
            await self._broadcast("ABORT", tx_id, participants, record)
            flow.append("Abort: missing or negative vote")
            return False, flow

        acks = await self._ask_all("PRECOMMIT", tx_id, participants, record)
        flow.append(f"PreCommit acks={acks}")
        if len(acks) != len(participants) or any(ack != "ACK" for ack in acks.values()):
            await self._broadcast("ABORT", tx_id, participants, record)
            flow.append("Abort: a participant failed during PreCommit")
            return False, flow

        if fail_after_precommit:
            flow.append("Coordinator failed after PreCommit; participants will timeout and commit")
            return False, flow

        commits = await self._ask_all("DOCOMMIT", tx_id, participants, record)
        await self.peer.apply_committed_record(record)
        flow.append(f"DoCommit acks={commits}")
        return len(commits) == len(participants), flow

    async def participant_handle(self, message: dict[str, Any]) -> dict[str, str] | None:
        tx_id = message["tx_id"]
        record = message["record"]
        kind = message["type"]

        if kind == "CANCOMMIT":
            vote = "YES" if await self.peer.can_accept_transaction(record) else "NO"
            return {"vote": vote}

        if kind == "PRECOMMIT":
            self.pending[tx_id] = PendingTransaction(tx_id=tx_id, record=record, state="prepared")
            asyncio.create_task(self._timeout_commit(tx_id))
            return {"ack": "ACK"}

        if kind == "DOCOMMIT":
            pending = self.pending.pop(tx_id, PendingTransaction(tx_id=tx_id, record=record))
            pending.state = "committed"
            await self.peer.apply_committed_record(pending.record)
            return {"ack": "ACK"}

        if kind == "ABORT":
            self.pending.pop(tx_id, None)
            return {"ack": "ABORTED"}

        return None

    async def _ask_all(
        self,
        msg_type: str,
        tx_id: str,
        participants: list[str],
        record: dict[str, Any],
    ) -> dict[str, str]:
        tasks = [
            self.peer.request_transaction(peer_id, msg_type, tx_id, record, self.timeout)
            for peer_id in participants
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        replies: dict[str, str] = {}
        for peer_id, result in zip(participants, results):
            if isinstance(result, Exception) or result is None:
                continue
            replies[peer_id] = result.get("vote") or result.get("ack") or "UNKNOWN"
        return replies

    async def _broadcast(
        self,
        msg_type: str,
        tx_id: str,
        participants: list[str],
        record: dict[str, Any],
    ) -> None:
        await asyncio.gather(
            *[
                self.peer.send_to_peer(peer_id, {"type": msg_type, "tx_id": tx_id, "record": record})
                for peer_id in participants
            ],
            return_exceptions=True,
        )

    async def _timeout_commit(self, tx_id: str) -> None:
        await asyncio.sleep(self.timeout + 0.5)
        pending = self.pending.pop(tx_id, None)
        if pending and pending.state == "prepared":
            await self.peer.apply_committed_record(pending.record)
