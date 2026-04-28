"""
Coordinated checkpointing for Doubtrix peers.

Each checkpoint stores the active doubt list, known peers, reputation scores,
and local DFS metadata. Coordinated snapshots avoid the domino effect that can
occur with uncoordinated rollback.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any


class CheckpointStore:
    def __init__(self, peer_id: str, root: str = "data/checkpoints") -> None:
        self.peer_id = peer_id
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    @property
    def path(self) -> Path:
        return self.root / f"{self.peer_id}.json"

    def save(self, snapshot: dict[str, Any]) -> dict[str, Any]:
        snapshot = {"saved_at": time.time(), **snapshot}
        with self.path.open("w", encoding="utf-8") as handle:
            json.dump(snapshot, handle, indent=2)
        return snapshot

    def load(self) -> dict[str, Any] | None:
        if not self.path.exists():
            return None
        with self.path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
