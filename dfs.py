"""
Lightweight distributed file storage for doubts and answers.

Files are JSON records with a unique ID, version, owner address, and content.
Peers merge replicas with last-write-wins using the highest version number,
then fall back to timestamp to break ties.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any


@dataclass
class DFSRecord:
    file_id: str
    kind: str
    content: dict[str, Any]
    version: int
    owner_peer: str
    owner_address: str
    updated_at: float


class LightweightDFS:
    def __init__(self, peer_id: str, root: str = "data/dfs") -> None:
        self.peer_id = peer_id
        self.root = Path(root) / peer_id
        self.root.mkdir(parents=True, exist_ok=True)
        self.records: dict[str, DFSRecord] = {}
        self.load()

    def put(
        self,
        file_id: str,
        kind: str,
        content: dict[str, Any],
        owner_address: str,
        version: int | None = None,
    ) -> DFSRecord:
        current = self.records.get(file_id)
        next_version = version if version is not None else (current.version + 1 if current else 1)
        record = DFSRecord(
            file_id=file_id,
            kind=kind,
            content=content,
            version=next_version,
            owner_peer=self.peer_id,
            owner_address=owner_address,
            updated_at=time.time(),
        )
        self.records[file_id] = record
        self._write_record(record)
        return record

    def merge(self, incoming: dict[str, Any]) -> bool:
        record = DFSRecord(**incoming)
        current = self.records.get(record.file_id)
        if current and (current.version, current.updated_at) >= (record.version, record.updated_at):
            return False
        self.records[record.file_id] = record
        self._write_record(record)
        return True

    def get(self, file_id: str) -> DFSRecord | None:
        return self.records.get(file_id)

    def all_records(self) -> list[dict[str, Any]]:
        return [asdict(record) for record in self.records.values()]

    def restore_records(self, records: list[dict[str, Any]]) -> None:
        self.records = {}
        for raw in records:
            self.merge(raw)

    def load(self) -> None:
        if not self.root.exists():
            return
        for file in self.root.glob("*.json"):
            with file.open("r", encoding="utf-8") as handle:
                self.records[file.stem] = DFSRecord(**json.load(handle))

    def _write_record(self, record: DFSRecord) -> None:
        with (self.root / f"{record.file_id}.json").open("w", encoding="utf-8") as handle:
            json.dump(asdict(record), handle, indent=2)
