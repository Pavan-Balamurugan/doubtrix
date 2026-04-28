"""
Terminal UI and simulation runner for Doubtrix.

Use `python ui.py demo` for a 3-peer academic demonstration, or
`python ui.py peer --id alice --port 9001` for an interactive node.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from typing import Any

from peer import PeerNode
from server import BootstrapServer


async def run_demo() -> None:
    bootstrap = BootstrapServer()
    await bootstrap.start()

    suffix = str(int(time.time()))[-5:]
    alice = PeerNode(f"alice-{suffix}", port=9001)
    bob = PeerNode(f"bob-{suffix}", port=9002)
    carol = PeerNode(f"carol-{suffix}", port=9003)
    peers = [alice, bob, carol]

    for peer in peers:
        await peer.start()
    await asyncio.sleep(0.3)

    for peer in peers:
        await peer.join_network()

    print("\n1) Alice submits a doubt and peers route it with TTL.")
    doubt = await alice.submit_doubt("How does logical timestamp synchronization work?")
    await asyncio.sleep(0.5)
    print(json.dumps({peer.peer_id: list(peer.active_doubts) for peer in peers}, indent=2))

    print("\n2) Bob answers; the answer and reputation update commit with 3PC.")
    ok, flow = await bob.answer_doubt(doubt["doubt_id"], "Lamport clocks order events without a central token.")
    print("\n".join(flow))
    print(f"3PC success: {ok}")
    await asyncio.sleep(0.5)
    print(json.dumps({peer.peer_id: peer.reputation for peer in peers}, indent=2))

    print("\n3) Alice coordinates a checkpoint across all live peers.")
    saved = await alice.coordinated_checkpoint()
    print(f"Checkpoint saved by: {saved}")

    print("\n4) Carol fails, restarts, and restores from the last checkpoint.")
    await carol.stop()
    restored_carol = PeerNode(carol.peer_id, port=9013)
    await restored_carol.start()
    restored_carol.restore_checkpoint()
    for peer in [alice, bob]:
        peer.peers[restored_carol.peer_id] = {
            "peer_id": restored_carol.peer_id,
            "address": restored_carol.address,
        }
    print(json.dumps(restored_carol.status()["active_doubts"], indent=2))

    print("\n5) Coordinator failure after PreCommit: participants timeout and commit.")
    second = await restored_carol.submit_doubt("Why does 3PC avoid coordinator blocking after PreCommit?")
    await asyncio.sleep(0.5)
    ok, flow = await alice.answer_doubt(
        second["doubt_id"],
        "After PreCommit, participants know every node voted Yes, so timeout commit is safe.",
        fail_after_precommit=True,
    )
    print("\n".join(flow))
    await asyncio.sleep(3.0)
    print(json.dumps({"bob": bob.reputation, "carol": restored_carol.reputation}, indent=2))

    print("\n6) Edge chasing detects wait-for cycles locally.")
    bob.wait_for = {bob.peer_id: {restored_carol.peer_id}, restored_carol.peer_id: {alice.peer_id}, alice.peer_id: {bob.peer_id}}
    print(f"Detected cycle: {bob.detect_wait_cycle()}")

    for peer in [alice, bob, restored_carol]:
        await peer.stop()
    await bootstrap.stop()
    await cancel_demo_background_tasks()


async def cancel_demo_background_tasks() -> None:
    current = asyncio.current_task()
    pending = [task for task in asyncio.all_tasks() if task is not current and not task.done()]
    for task in pending:
        task.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


async def run_peer(args: argparse.Namespace) -> None:
    peer = PeerNode(args.id, port=args.port, bootstrap_uri=args.bootstrap)
    await peer.start()

    print("Commands: doubt <text> | answer <doubt_id> <text> | inbox | reputation | checkpoint | quit")
    while True:
        command = await asyncio.to_thread(input, f"{peer.peer_id}> ")
        if command == "quit":
            await peer.stop()
            return
        if command.startswith("doubt "):
            doubt = await peer.submit_doubt(command.removeprefix("doubt ").strip())
            print(json.dumps(doubt, indent=2))
        elif command.startswith("answer "):
            _, doubt_id, answer = command.split(" ", 2)
            ok, flow = await peer.answer_doubt(doubt_id, answer)
            print(f"committed={ok}\n" + "\n".join(flow))
        elif command == "inbox":
            print(json.dumps(peer.status()["active_doubts"], indent=2))
        elif command == "reputation":
            print(json.dumps(peer.reputation, indent=2))
        elif command == "checkpoint":
            print(await peer.coordinated_checkpoint())
        else:
            print("Unknown command")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Doubtrix terminal UI")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo")
    peer = sub.add_parser("peer")
    peer.add_argument("--id", required=True)
    peer.add_argument("--port", type=int, required=True)
    peer.add_argument("--bootstrap", default="ws://127.0.0.1:8765")
    return parser


async def main() -> None:
    args = build_parser().parse_args()
    if args.command == "demo":
        await run_demo()
    else:
        await run_peer(args)


if __name__ == "__main__":
    asyncio.run(main())
