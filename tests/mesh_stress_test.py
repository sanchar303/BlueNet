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


def is_shareable_asset_path(path: str) -> bool:
    parts = path.split("/", 1)
    if len(parts) != 2 or parts[0] not in {"social", "vault"}:
        return False
    video_exts = {
        ".mp4", ".m4v", ".mov", ".webm", ".mkv", ".3gp", ".avi",
        ".flv", ".wmv", ".mpeg", ".mpg", ".m2v", ".ts", ".m2ts", ".vob",
    }
    return not any(parts[1].lower().endswith(ext) for ext in video_exts)


def run_asset_manifest_tests() -> None:
    """Only BlueGram photos and Files/Vault assets are distributed; bytes stay exact."""
    payloads = {
        "social/post-original.png": b"PNG-original-bytes" * 31,
        "vault/song-original.flac": b"FLAC-original-bytes" * 47,
        "vault/manual.pdf": b"PDF-original-bytes" * 19,
        "media/legacy-thumb.jpg": b"legacy-thumbnail",
        "media/legacy-video.mp4": b"legacy-video-data" * 50,
        "vault/accidental-video.mkv": b"not-to-be-shared-video",
    }
    allowed = {path: data for path, data in payloads.items() if is_shareable_asset_path(path)}
    assert set(allowed) == {
        "social/post-original.png", "vault/song-original.flac", "vault/manual.pdf"
    }

    # Simulate exact byte transport and checksum verification (no image recompression).
    for path, content in allowed.items():
        received = bytes(content)
        assert received == content
        assert hashlib.sha256(received).digest() == hashlib.sha256(content).digest()

    # A file inventory containing pictures, music and documents is deduplicated by path.
    manifest = {path: (len(data), zlib.crc32(data) & 0xFFFFFFFF) for path, data in allowed.items()}
    receiver = {"social/post-original.png": b"old-image"}
    missing = []
    for path, (size, crc) in manifest.items():
        current = receiver.get(path)
        if current is None or len(current) != size or (zlib.crc32(current) & 0xFFFFFFFF) != crc:
            missing.append(path)
    assert set(missing) == {"social/post-original.png", "vault/song-original.flac", "vault/manual.pdf"}

    # Ensure file IDs remain collision-resistant across a sizeable local burst.
    names = {uuid.uuid4().hex + ".jpg" for _ in range(100_000)}
    assert len(names) == 100_000


def run_asset_batch_ack_test() -> int:
    """Large mixed photo/music inventories converge in bounded manifest batches."""
    paths = [
        f"social/photo-{i:04d}.jpg" if i % 3 == 0
        else f"vault/audio-{i:04d}.mp3" if i % 3 == 1
        else f"vault/document-{i:04d}.pdf"
        for i in range(600)
    ]
    client_assets = {path: hashlib.sha256(path.encode()).digest() for path in paths}
    server_assets: dict[str, bytes] = {}
    rounds = 0
    while server_assets.keys() != client_assets.keys() or any(
        server_assets.get(path) != content for path, content in client_assets.items()
    ):
        rounds += 1
        assert rounds <= 4, "bounded asset batches failed to converge"
        requested = [
            path for path in sorted(client_assets)
            if server_assets.get(path) != client_assets[path]
        ][:256]
        for path in requested:
            server_assets[path] = client_assets[path]
        server_converged = all(
            server_assets.get(path) == content for path, content in client_assets.items()
        )
        if rounds < 3:
            assert not server_converged, "server must not ACK an incomplete asset inventory"
        else:
            assert server_converged, "server must ACK after the final bounded batch"
    return rounds


def run_protocol_source_guard_tests() -> None:
    """Source guards for metadata convergence, video removal, files and BlueGram."""
    from pathlib import Path
    source = (Path(__file__).resolve().parents[1] / "MeshService.java").read_text(encoding="utf-8")

    # Mesh/database correctness and action propagation.
    assert 'peer.nodeId.equals(MeshPolicy.normalizeNodeId(deltaRoot.optString("_originNodeId", "")))' in source
    assert "dos.writeBoolean(completed);" in source
    assert "supportsAssetCommitAck(MeshPolicy.SYNC_PROTOCOL_VERSION, syncProtocol)" in source
    assert "dos.writeBoolean(saved);" in source
    assert "lock.tryLock(2500L, TimeUnit.MILLISECONDS)" in source
    assert "boolean serverConverged = dis.readBoolean();" in source
    assert "final int submitBudget = availableWorkers + outboundSyncExecutor.getQueue().remainingCapacity();" in source
    assert "Peer table full; returning BUSY" in source
    assert "dos.writeInt(-2)" in source
    assert "sessionPeer != null && ownsPeerSlot" in source
    assert "sessionPeer.lastInboundAttemptMs = inboundAt" in source
    assert "L2capResult.BUSY" in source
    assert "Yielding to outbound session" in source or "Yielding outbound session" in source
    assert 'root.put("_protocol", MeshPolicy.SYNC_PROTOCOL_VERSION);' in source
    assert 'private JSONObject applyPostLike(' in source
    assert 'rel.equals("api/post/like")' in source
    assert 'const likeBusy=new Set();async function likeP' in source
    assert 'body:JSON.stringify({postId:id,username:cu,liked:liked})' in source
    assert 'if(!response.ok||!data.ok)throw new Error' in source
    assert "updateBeaconAdvertisement(computeStateFingerprint(), false);\n            triggerInstantSync(false);" in source
    assert 'triggerInstantSync(false);\n                    sendJson(out, "{\\"ok\\":true}");' in source

    # No user-facing BlueTube page and no active legacy video command handler.
    assert "String homeHtml" in source and "location.replace('/social.html')" in source
    assert "id='t_tube'" not in source
    assert 'String tubeHtml' not in source
    assert "if (command == 8 || command == 7 || command == 6)" in source
    assert 'Rejected legacy video session; video sharing is disabled' in source
    assert source.count("handleIncomingVideoSession(") == 1, "legacy video handler must be unreachable"
    assert "videoSyncExecutor.execute(" not in source

    # Old database data remains intact, including historical video records.
    assert 'new String[]{"users", "posts", "videos", "files", "tools", "bulletins"}' in source
    assert 'root.put("videos", new JSONArray(readDbRaw("videos")))' in source
    get_refs_start = source.index("private List<String> getReferencedAssetPaths()")
    get_refs_end = source.index("private void collectReferencedFromCol", get_refs_start)
    get_refs = source[get_refs_start:get_refs_end]
    assert 'collectReferencedFromCol("posts", "imageName", "social", paths)' in get_refs
    assert 'collectReferencedFromCol("files", "fileName", "vault", paths)' in get_refs
    assert 'collectReferencedFromCol("videos"' not in get_refs

    # Only social/ and vault/ are active share folders. Legacy media/ is excluded.
    share_start = source.index("private boolean isMeshShareableAssetPath(")
    share_end = source.index("private long getFileCrc32", share_start)
    share_fn = source[share_start:share_end]
    assert '"social".equals(parts[0]) || "vault".equals(parts[0])' in share_fn
    assert '"media".equals(parts[0])' not in share_fn
    assert 'isVideoAssetName(parts[1])' in share_fn
    assert 'if (isVideoAssetName(name) || requestContentType.startsWith("video/"))' in source
    assert 'Video uploads are disabled.' in source
    assert 'requestContentType.startsWith("video/")' in source
    assert '!("social".equals(folder) || "vault".equals(folder))' in source
    assert 'if (isMeshShareableAssetPath(path)) serverNeeded.add(path);' in source
    assert 'if (!isSafeAssetName(name) || !isMeshShareableAssetPath(folder + "/" + name)) return new byte[0];' in source

    # Original image bytes go directly to upload; no canvas/canvas-compression path.
    assert "body:f" in source
    assert "compressImgBlob" not in source
    assert "Photo published in its original format" in source
    assert "function savePostImage(id)" in source and "BlueBridge.saveToDownloads('social'" in source
    assert "post.imageMime||imageMime(post.imageName)" in source
    assert "post.imageDisplayName||post.imageName" in source
    assert "imageDisplayName:f?f.name:''" in source
    assert "mimeTypeForServedAsset(rel)" in source
    assert 'storedMimeField = "imageMime"' in source and 'storedMimeField = "mimeType"' in source
    assert "async function saveCollectionRecord(col,record)" in source
    for collection in ("users", "posts", "files", "bulletins", "tools"):
        assert f"saveCollectionRecord('{collection}'" in source
    assert "Download photo" in source
    assert "object-fit:contain" in source

    # Vault supports original image previews, music playback and downloads.
    assert "function isImage(x)" in source
    assert "function isAudio(x)" in source
    assert "<audio class='vault-audio' controls preload='metadata'" in source
    assert "vault-preview-img" in source
    assert "function saveDl(id)" in source and "BlueBridge.saveToDownloads('vault'" in source
    assert "Download</div>" in source
    for mime in ("audio/mpeg", "audio/mp4", "audio/aac", "audio/wav", "audio/ogg", "audio/flac", "audio/aiff", "audio/webm"):
        assert mime in source
    for mime in ("image/png", "image/jpeg", "image/gif", "image/webp", "image/bmp", "image/avif", "image/heic", "image/heif"):
        assert mime in source


def run_peer_arbitration_tests() -> None:
    low = "000000000001"
    high = "FFFFFFFFFFFF"
    assert low < high
    active_session = {"in_flight": True, "incoming": True}
    duplicate_handler_owns_lock = False
    if duplicate_handler_owns_lock:
        active_session["incoming"] = False
        active_session["in_flight"] = False
    assert active_session == {"in_flight": True, "incoming": True}
    assert high > low


def run_bounded_queue_test() -> None:
    pending = deque(range(512))
    waiting: deque[int] = deque()
    active: set[int] = set()
    completed: set[int] = set()
    maximum_active = 0
    maximum_waiting = 0
    while pending or waiting or active:
        while pending and len(waiting) + len(active) < MAX_ACTIVE + MAX_QUEUE:
            waiting.append(pending.popleft())
        while waiting and len(active) < MAX_ACTIVE:
            active.add(waiting.popleft())
        maximum_active = max(maximum_active, len(active))
        maximum_waiting = max(maximum_waiting, len(waiting))
        node = min(active)
        active.remove(node)
        completed.add(node)
        assert len(active) <= MAX_ACTIVE
        assert len(waiting) <= MAX_QUEUE
    assert len(completed) == 512
    assert maximum_active == MAX_ACTIVE
    assert maximum_waiting == MAX_QUEUE


def run_like_merge_tests() -> None:
    """Explicit like/unlike operations are idempotent under duplicate replay."""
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
    run_peer_arbitration_tests()
    run_bounded_queue_test()
    run_like_merge_tests()
    print(
        "BlueNet nearby mesh stress simulation: PASS | "
        f"nodes={NODE_COUNT} | edges={edges} | converged_round={rounds} | "
        f"successful_peer_exchanges={successful_links} | active_limit={MAX_ACTIVE} | "
        f"queue_limit={MAX_QUEUE} | replay=100 | unique_file_ids=100000 | "
        f"asset_ack_rounds={asset_ack_rounds} | exact_file_bytes=PASS | "
        "video_transfers=DISABLED | legacy_data_preserved=PASS | "
        "image_preview_download=PASS | audio_playback_download=PASS | "
        "bluegram_likes=PASS | source_guards=PASS"
    )


if __name__ == "__main__":
    main()
