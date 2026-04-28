"""
Synchronization primitives for Doubtrix peers.

The peer network uses non-token-based synchronization: Lamport logical clocks
for message ordering, duplicate message filtering, and asyncio locks for local
shared state. This is lighter than token passing in a dynamic P2P overlay.
"""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class LogicalClock:
    value: int = 0

    def tick(self) -> int:
        self.value += 1
        return self.value

    def update(self, incoming: int | None) -> int:
        self.value = max(self.value, incoming or 0) + 1
        return self.value


@dataclass
class DuplicateFilter:
    max_items: int = 1024
    seen: OrderedDict[str, float] = field(default_factory=OrderedDict)

    def remember(self, message_id: str) -> bool:
        if message_id in self.seen:
            return False
        self.seen[message_id] = time.time()
        while len(self.seen) > self.max_items:
            self.seen.popitem(last=False)
        return True


class SharedState:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()

    async def mutate(self, callback: Callable[[], Any]) -> Any:
        async with self.lock:
            return callback()


def next_version(current: int | None) -> int:
    return (current or 0) + 1
