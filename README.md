# Doubtrix

Doubtrix is a lightweight distributed peer-to-peer learning platform aligned
with SDG 4: Quality Education. Students run as peer nodes that discover each
other through a bootstrap server, then exchange doubts and answers directly.

## Why SDG 4

Decentralized peer learning improves access because doubt solving does not
depend on one central server or one teacher being online. Each student node can
route questions, answer peers, keep replicated learning records, and recover
from local failure. This makes the system scalable for academic communities
with limited infrastructure.

## Distributed System Design

- Type: processor-level distributed system. Peers perform computation: routing,
  duplicate detection, answer validation, 3PC participation, checkpointing, and
  DFS merge decisions. This fits better than a data-level system because the
  important behavior is peer computation and coordination, not just sharding
  static files.
- Model: hybrid P2P plus bootstrap server. The bootstrap server handles JOIN
  discovery only. After joining, peers communicate directly over WebSockets.
- Application type: interactive real-time doubt solving.
- Guarantees: scalable peer fan-out, fault tolerance through replicas and
  checkpoints, and eventual consistency through last-write-wins DFS merges.

## Required Concepts Implemented

- Synchronization: Lamport logical timestamps, duplicate message IDs, TTL loop
  prevention, and asyncio locks for local shared state. Token-based locking is
  avoided because token ownership is expensive and brittle in dynamic P2P
  networks where peers join, leave, and fail frequently.
- Deadlock handling: edge chasing detects cycles in the request dependency
  graph. It is simpler and lower overhead for a small P2P network than diffusion
  computation, which is heavier and better suited to large systems.
- Transactions: the answer transaction uses Three-Phase Commit. The single
  unit of work is doubt + answer + reputation update.
- Checkpointing: coordinated checkpoints save active doubts, peer list,
  reputation, logical clock, and DFS records.
- DFS: doubt and answer files are distributed as JSON records with unique ID,
  version, owner address, and last-write-wins merge behavior.

## Run

Use Python 3.10+.

```powershell
python ui.py demo
```

Manual mode:

```powershell
python server.py
python ui.py peer --id alice --port 9001
python ui.py peer --id bob --port 9002
python ui.py peer --id carol --port 9003
```

Inside a peer:

```text
doubt How does 3PC work?
inbox
answer doubt-1234abcd Participants commit after DoCommit.
reputation
checkpoint
```

## Files

- `server.py`: bootstrap peer registry and discovery.
- `peer.py`: peer WebSocket handler, routing, state, failure recovery.
- `sync.py`: logical clocks, duplicate detection, state locks.
- `transaction.py`: 3PC coordinator and participant logic.
- `checkpoint.py`: coordinated checkpoint persistence.
- `dfs.py`: lightweight replicated file store.
- `ui.py`: terminal UI and 3-peer demo.
- `ws.py`: stdlib WebSocket transport.
