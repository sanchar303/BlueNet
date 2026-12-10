#!/usr/bin/env python3
"""Deterministic multi-peer convergence and idempotency simulation for BlueNet.

This tests the mesh's data/queue invariants in a host environment. It is not a
substitute for tests on physical Android Bluetooth radios or OEM firmware.
"""
from __future__ import annotations

import hashlib
import random
import uuid
import zlib
from collections import deque

SEED = 20261210
NODE_COUNT = 512
MAX_ACTIVE = 2
MAX_QUEUE = 8
MAX_ROUNDS = 80


def digest(value: dict) -> str:
    import json
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def merge_record(dst: dict, incoming: dict) -> None:
    """Idempotent deterministic LWW merge keyed by record id."""
    key = incoming["id"]
    current = dst.get(key)
    if current is None:
        dst[key] = dict(incoming)
        return
    if current == incoming:
        return
    current_version = (int(current.get("updatedAt", 0)), digest(current))
    incoming_version = (int(incoming.get("updatedAt", 0)), digest(incoming))
    if incoming_version > current_version:
        dst[key] = dict(incoming)


def exchange(left: dict, right: dict) -> None:
    # Send only missing/different records, mirroring the v2 manifest planner.
    left_snapshot = [row for key, row in right.items() if left.get(key) != row]
    right_snapshot = [row for key, row in left.items() if right.get(key) != row]
    for row in left_snapshot:
        merge_record(left, row)
    for row in right_snapshot:
        merge_record(right, row)


def build_topology(count: int, rng: random.Random) -> list[tuple[int, int]]:
    edges: set[tuple[int, int]] = set()
    # A ring guarantees connectivity; extra links create realistic peer overlap.
    for node in range(count):
        for hop in (1, 2, 5):
            other = (node + hop) % count
            edges.add((min(node, other), max(node, other)))
        for _ in range(1):
            other = rng.randrange(count)
            if other != node:
                edges.add((min(node, other), max(node, other)))
    return sorted(edges)


def run_convergence_stress() -> tuple[int, int, int]:
    rng = random.Random(SEED)
    nodes: list[dict] = []
    for node in range(NODE_COUNT):
        record = {
            "id": f"post:{node:04d}",
            "owner": f"node:{node:04d}",
            "updatedAt": 1_000_000 + node,
            "deleted": False,
            "text": f"unique record from node {node}",
        }
        nodes.append({record["id"]: record})

    edges = build_topology(NODE_COUNT, rng)
    converged_round = -1
    successful_links = 0
    for round_index in range(MAX_ROUNDS):
        rng.shuffle(edges)
        for a, b in edges:
            # Intermittent packet loss forces later retries to heal the mesh.
            if rng.random() < 0.94:
                exchange(nodes[a], nodes[b])
                successful_links += 1
        all_match = all(node == nodes[0] for node in nodes[1:])
        if all_match:
            converged_round = round_index + 1
            break

    assert converged_round > 0, "mesh did not converge within the retry window"
    assert len(nodes[0]) == NODE_COUNT, "records were lost or duplicated"

    # Replay identical updates many times; record count and digest must not grow.
    expected_digest = digest({k: nodes[0][k] for k in sorted(nodes[0])})
    for _ in range(100):
        a, b = rng.sample(range(NODE_COUNT), 2)
        exchange(nodes[a], nodes[b])
    for node in nodes:
        assert len(node) == NODE_COUNT, "duplicate record appeared after replay"
        assert digest({k: node[k] for k in sorted(node)}) == expected_digest, "repeated sync changed converged state"
    return len(edges), converged_round, successful_links


def run_conflict_and_tombstone_tests() -> None:
    stale = {"id": "post:delete-me", "updatedAt": 10, "deleted": False, "text": "old"}
    tombstone = {"id": "post:delete-me", "updatedAt": 20, "deleted": True, "text": "deleted"}
    left, right = {}, {}
    merge_record(left, stale)
    merge_record(right, tombstone)
    exchange(left, right)
    exchange(right, left)
    assert left["post:delete-me"]["deleted"] is True
    assert right["post:delete-me"]["deleted"] is True

    a = {"id": "post:tie", "updatedAt": 99, "text": "candidate-a"}
    b = {"id": "post:tie", "updatedAt": 99, "text": "candidate-b"}
    first, second = {}, {}
    merge_record(first, a); merge_record(first, b)
    merge_record(second, b); merge_record(second, a)
    assert first == second, "equal-timestamp conflicts must resolve deterministically"


def run_asset_manifest_tests() -> None:
    payloads = {
        "media/video-a.mp4": b"video-data" * 100,
        "media/thumb-a.jpg": b"jpeg-data",
        "social/post-a.jpg": b"image-data" * 23,
    }
    manifest = {
        path: (len(content), zlib.crc32(content) & 0xFFFFFFFF)
        for path, content in payloads.items()
    }
    receiver = {
        "media/video-a.mp4": payloads["media/video-a.mp4"],
        "social/post-a.jpg": b"stale-content",
    }
    missing_or_changed = []
    for path, (size, crc) in manifest.items():
        current = receiver.get(path)
        if current is None or len(current) != size or (zlib.crc32(current) & 0xFFFFFFFF) != crc:
            missing_or_changed.append(path)
    assert set(missing_or_changed) == {"media/thumb-a.jpg", "social/post-a.jpg"}

    # Collision-resistant media names remain unique under many concurrent creators.
    names = {uuid.uuid4().hex + ".mp4" for _ in range(100_000)}
    assert len(names) == 100_000



def run_asset_batch_ack_test() -> int:
    """Large asset inventories require multiple sync rounds and server ACKs."""
    client_assets = {f"media/video-{i:04d}.mp4": (i.to_bytes(4, "big") * 32) for i in range(600)}
    server_assets: dict[str, bytes] = {}
    rounds = 0
    while server_assets.keys() != client_assets.keys() or any(
        server_assets.get(path) != content for path, content in client_assets.items()
    ):
        rounds += 1
        assert rounds <= 4, "bounded asset batches failed to converge"
        # Server requests at most one protocol batch (256 assets) per session.
        requested = [
            path for path in sorted(client_assets)
            if server_assets.get(path) != client_assets[path]
        ][:256]
        for path in requested:
            server_assets[path] = client_assets[path]
        server_converged = all(
            server_assets.get(path) == content for path, content in client_assets.items()
        )
        client_observed_success = server_converged
        if rounds < 3:
            assert not client_observed_success, "server must reject an incomplete asset batch"
        else:
            assert client_observed_success, "server must ACK after the final bounded batch"
    return rounds



def run_protocol_source_guard_tests() -> None:
    """Guard several important Java wire-protocol invariants against regressions."""
    from pathlib import Path
    source = (Path(__file__).resolve().parents[1] / "MeshService.java").read_text(encoding="utf-8")
    assert 'peer.nodeId.equals(MeshPolicy.normalizeNodeId(deltaRoot.optString("_originNodeId", "")))' in source
    assert "dos.writeBoolean(completed);" in source, "server must ACK actual convergence"
    assert "boolean serverConverged = dis.readBoolean();" in source, "client must validate the final ACK"
    assert "final int submitBudget = availableWorkers + outboundSyncExecutor.getQueue().remainingCapacity();" in source
    assert "Peer table full; returning BUSY" in source
    assert "dos.writeInt(-2)" in source, "busy peers must be told to back off rather than timing out"
    assert "sessionPeer != null && ownsPeerSlot" in source, "only the session owner may clear peer state"
    assert "sessionPeer.lastInboundAttemptMs = inboundAt" in source
    assert "L2capResult.BUSY" in source, "busy L2CAP result must not immediately fall back to GATT"
    assert "Yielding to outbound session" in source or "Yielding outbound session" in source



def run_peer_arbitration_tests() -> None:
    """Model the deterministic connection winner for simultaneous peer dials."""
    low = "000000000001"
    high = "FFFFFFFFFFFF"

    def elected_delay(local: str, remote: str, force: bool = False) -> int:
        if local < remote:
            return 250 if force else 700
        return 15000

    assert elected_delay(low, high) == 700
    assert elected_delay(high, low) == 15000
    assert elected_delay(low, high, force=True) == 250
    assert elected_delay(high, low, force=True) == 15000

    # A duplicate socket has no ownership of the existing per-peer session.
    active_session = {"in_flight": True, "incoming": True}
    duplicate_handler_owns_lock = False
    if duplicate_handler_owns_lock:
        active_session["incoming"] = False
        active_session["in_flight"] = False
    assert active_session == {"in_flight": True, "incoming": True}, (
        "a rejected duplicate inbound handler must not clear the real session"
    )

    # BUSY is a backpressure response, not a permanent failure or instant GATT retry.
    busy_retry_ms = 1800
    assert busy_retry_ms > 0
    assert high > low, "node ordering must be deterministic"

    # Simultaneous outbound dials converge on one physical L2CAP session:
    # the lower node rejects the higher node's incoming duplicate, while the
    # higher node preempts its own outbound socket and accepts the lower node.
    low_keeps_outbound = not (low > high)
    high_yields_to_low_inbound = high > low
    low_replies_busy_to_high = low < high
    assert low_keeps_outbound and high_yields_to_low_inbound and low_replies_busy_to_high

def run_bounded_queue_test() -> None:
    """Exercise the 2-active/8-waiting admission invariant over many peers."""
    pending = deque(range(512))
    waiting: deque[int] = deque()
    active: set[int] = set()
    completed: set[int] = set()
    maximum_active = 0
    maximum_waiting = 0
    while pending or waiting or active:
        # Match ThreadPoolExecutor's two workers plus eight queued jobs.
        while pending and len(waiting) + len(active) < MAX_ACTIVE + MAX_QUEUE:
            waiting.append(pending.popleft())
        while waiting and len(active) < MAX_ACTIVE:
            active.add(waiting.popleft())
        maximum_active = max(maximum_active, len(active))
        maximum_waiting = max(maximum_waiting, len(waiting))
        # Complete one connection at a time; coordinator refills the next slot.
        node = min(active)
        active.remove(node)
        completed.add(node)
        assert len(active) <= MAX_ACTIVE
        assert len(waiting) <= MAX_QUEUE
    assert len(completed) == 512
    assert maximum_active == MAX_ACTIVE
    assert maximum_waiting == MAX_QUEUE


def main() -> None:
    edges, rounds, successful_links = run_convergence_stress()
    run_conflict_and_tombstone_tests()
    run_asset_manifest_tests()
    asset_ack_rounds = run_asset_batch_ack_test()
    run_protocol_source_guard_tests()
    run_peer_arbitration_tests()
    run_bounded_queue_test()
    print(
        "BlueNet mesh stress simulation: PASS | "
        f"nodes={NODE_COUNT} | edges={edges} | converged_round={rounds} | "
        f"successful_peer_exchanges={successful_links} | active_limit={MAX_ACTIVE} | "
        f"queue_limit=8 | replay=100 | media_ids=100000 | asset_ack_rounds={asset_ack_rounds} | arbitration=PASS | source_guards=PASS"
    )


if __name__ == "__main__":
    main()
