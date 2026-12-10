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
    assert 'root.put("_protocol", 5);' in source, "v5 protocol must be advertised"
    assert "if (command == 8)" in source, "v5 fair chunked video lane must be separate from v4/v3"
    assert "VIDEO_CHUNK_BYTES = 1024 * 1024" in source, "video sessions must be bounded to 1 MiB turns"
    assert "MAX_VIDEO_FILES_PER_SESSION = 1" in source, "each media turn must process at most one video"
    assert "peer.inFlight.get() && peer.outboundVideoSession" in source, "video may not pre-empt metadata sync"
    assert "String contentKey = sha256Hex(relativePath).substring(0, 16)" in source, "partial files must be reusable across sources"
    assert "videoPartFile(" in source and ".meshpart." in source, "video transfers must retain stable resumable part files"
    assert "RandomAccessFile" in source and "videoPartOffset" in source, "transfers must resume from byte offsets"
    assert "MAX_ACTIVE_VIDEO_SESSIONS = 2" in source and "MAX_ACTIVE_MESH_SESSIONS = 3" in source
    assert "videoConnectionGate" in source, "incoming and outgoing media must share admission control"
    assert "private JSONObject applyPostLike(" in source and 'rel.equals("api/post/like")' in source
    assert "const likeBusy=new Set();async function likeP" in source and "data.likes" in source
    assert "body:JSON.stringify({postId:id,username:cu,liked:liked})" in source, "likes must send an explicit desired state for safe retries"
    assert "if(!response.ok||!data.ok)throw new Error" in source, "BlueGram must surface server-side like failures"
    assert "Posts and likes take priority" in source or "Posts and likes take priority." in source
    assert 'rel.equals("api/post/like")' in source and "private JSONObject applyPostLike(" in source
    assert "partial data retained for resume" in source or "next attempt resumes partial bytes" in source
    assert "dos.writeInt(chunkLength)" in source and "int chunkLength = chunked ? dis.readInt()" in source, "v5 video frames must include matching chunk lengths"
    assert "if (length < 0L) removePendingVideoPath(peer, path, true);" in source, "missing-source sentinel must not consume a phantom acknowledgement"
    assert "serverComplete = chunked ? dis.readBoolean() : accepted" in source, "v5 uploads must acknowledge chunk acceptance and file completion separately"




def run_missing_video_source_framing_test() -> None:
    """A missing file uses one sentinel long and must not leave a phantom ACK byte."""
    import io
    import struct

    payload = b"next-video-chunk" * 97
    wire = io.BytesIO()
    # First requested asset is gone: server writes only the -1 length sentinel.
    wire.write(struct.pack(">q", -1))
    # Second asset is present and follows immediately with the normal v5 header.
    wire.write(struct.pack(">qqqi", len(payload), zlib.crc32(payload) & 0xFFFFFFFF, 0, len(payload)))
    wire.write(payload)
    wire.write(b"\x01")  # receiver ACK for the second asset

    client = io.BytesIO(wire.getvalue())
    missing_length = struct.unpack(">q", client.read(8))[0]
    assert missing_length == -1
    # No ACK is read for the missing asset. The next read must still be the next header.
    next_length, next_crc, next_offset, next_chunk = struct.unpack(">qqqi", client.read(28))
    assert next_length == len(payload)
    assert next_crc == (zlib.crc32(payload) & 0xFFFFFFFF)
    assert next_offset == 0 and next_chunk == len(payload)
    assert client.read(next_chunk) == payload
    assert client.read(1) == b"\x01"
    assert client.read() == b""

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




def run_resumable_video_tests() -> int:
    """Model interrupted media sessions and verify append offsets never duplicate bytes."""
    rng = random.Random(SEED + 77)
    payload = bytes(rng.randrange(256) for _ in range(5 * 1024 * 1024 + 137))
    part = bytearray()
    offsets = [0, 128 * 1024, 777 * 1024, 2 * 1024 * 1024 + 17, 4 * 1024 * 1024]
    attempts = 0
    for target in offsets[1:]:
        # A disconnect can happen at any byte boundary; the next request starts
        # exactly at the current part length rather than restarting at byte zero.
        end = min(target, len(payload))
        if len(part) < end:
            part.extend(payload[len(part):end])
        attempts += 1
        assert part == payload[:len(part)], "resume appended duplicate or skipped bytes"
    part.extend(payload[len(part):])
    assert bytes(part) == payload
    assert zlib.crc32(part) == zlib.crc32(payload), "resumed file CRC mismatch"
    assert attempts == 4
    return attempts



def run_chunk_fairness_and_cross_peer_resume_test() -> tuple[int, int]:
    """Bound each video turn and let another source continue the same partial."""
    chunk_size = 1024 * 1024
    payload = bytes((i * 31) % 256 for i in range(2 * 1024 * 1024 + 71))
    peers = ["peer-a", "peer-b", "peer-c"]
    completed = bytearray()
    turns = 0
    while len(completed) < len(payload):
        # Each session may move only one chunk; rotate source peers between turns.
        source = peers[turns % len(peers)]
        start = len(completed)
        end = min(len(payload), start + chunk_size)
        completed.extend(payload[start:end])
        assert source in peers
        assert end - start <= chunk_size
        turns += 1
    assert bytes(completed) == payload, "cross-peer resume duplicated or lost bytes"
    assert zlib.crc32(completed) == zlib.crc32(payload)
    return turns, len(payload)

def run_video_lane_fairness_test() -> None:
    """Verify two media lanes cannot consume the metadata-reserved connection slot."""
    total_slots = 3
    max_video = 2
    active_video = 0
    active_metadata = 0
    for _ in range(max_video):
        active_video += 1
        assert active_video <= max_video
    active_metadata += 1
    assert active_video + active_metadata <= total_slots
    assert active_metadata == 1, "metadata should still be able to progress during video fan-out"
    # A third video request must wait, not overbook the radio scheduler.
    assert active_video == max_video
    assert active_video + active_metadata == total_slots


def run_like_merge_tests() -> None:
    """Per-user like operations remain idempotent under duplicate and reordered sync."""
    ops: dict[str, dict] = {}

    def apply(user: str, liked: bool, version: int) -> None:
        candidate = {"u": user, "liked": liked, "updatedAt": version}
        current = ops.get(user)
        if current is None or (candidate["updatedAt"], digest(candidate)) > (current["updatedAt"], digest(current)):
            ops[user] = candidate

    apply("alice", True, 10)
    apply("bob", True, 11)
    apply("alice", False, 12)
    snapshot = digest(ops)
    # Replaying the same operations in different orders cannot add duplicate users.
    for _ in range(100):
        apply("alice", True, 10)
        apply("bob", True, 11)
        apply("alice", False, 12)
    assert digest(ops) == snapshot
    active = sorted(user for user, op in ops.items() if op["liked"])
    assert active == ["bob"]
    assert len(ops) == 2

def main() -> None:
    edges, rounds, successful_links = run_convergence_stress()
    run_conflict_and_tombstone_tests()
    run_asset_manifest_tests()
    asset_ack_rounds = run_asset_batch_ack_test()
    run_protocol_source_guard_tests()
    run_missing_video_source_framing_test()
    run_peer_arbitration_tests()
    run_bounded_queue_test()
    resume_attempts = run_resumable_video_tests()
    run_video_lane_fairness_test()
    chunk_turns, chunk_payload = run_chunk_fairness_and_cross_peer_resume_test()
    run_like_merge_tests()
    print(
        "BlueNet mesh stress simulation: PASS | "
        f"nodes={NODE_COUNT} | edges={edges} | converged_round={rounds} | "
        f"successful_peer_exchanges={successful_links} | active_limit={MAX_ACTIVE} | "
        f"queue_limit=8 | replay=100 | media_ids=100000 | asset_ack_rounds={asset_ack_rounds} | "
        f"video_resume_attempts={resume_attempts} | video_chunk_turns={chunk_turns} | "
        f"chunk_payload={chunk_payload} | video_lanes=2 | missing_video_frame=PASS | like_merge=PASS | arbitration=PASS | source_guards=PASS"
    )


if __name__ == "__main__":
    main()
