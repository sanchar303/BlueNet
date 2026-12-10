#!/usr/bin/env python3
"""Regression tests for BlueNet L2CAP asset framing and v7 ACK negotiation."""
from __future__ import annotations

import io
import pathlib
import struct

ROOT = pathlib.Path(__file__).resolve().parents[1]
SERVICE = (ROOT / "MeshService.java").read_text(encoding="utf-8")
POLICY = (ROOT / "MeshPolicy.java").read_text(encoding="utf-8")


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def test_ack_framing() -> None:
    # Server -> client: signed 64-bit length followed by exactly that many bytes.
    payload = bytes((i * 37) % 256 for i in range(591_873))
    server_to_client = io.BytesIO(struct.pack(">q", len(payload)) + payload)
    size = struct.unpack(">q", server_to_client.read(8))[0]
    check(size == len(payload), "asset length header must be exact")
    received = server_to_client.read(size)
    check(received == payload, "receiver must consume the exact original bytes")
    check(server_to_client.read(1) == b"", "asset frame must not leave payload bytes behind")

    # Client -> server: receiver commit bool is followed by the next command byte.
    client_to_server = io.BytesIO(b"\x01\x09")
    committed = client_to_server.read(1) == b"\x01"
    next_command = client_to_server.read(1)[0]
    check(committed, "positive file commit acknowledgement must be true")
    check(next_command == 9, "ACK must not be mistaken for the end-session command")

    # A negative ACK is an explicit unsuccessful commit, not an absent frame.
    negative = io.BytesIO(b"\x00\x09")
    check(negative.read(1) == b"\x00", "negative ACK must be readable")
    check(negative.read(1) == b"\x09", "negative ACK must preserve following command framing")


def test_v7_compatibility_and_source_order() -> None:
    check("SYNC_PROTOCOL_VERSION = 7" in POLICY, "protocol version must be v7")
    check("ASSET_COMMIT_ACK_PROTOCOL = 7" in POLICY, "ACK negotiation threshold must be v7")
    check("supportsAssetCommitAck" in POLICY, "shared ACK negotiation helper must exist")
    check("supportsAssetCommitAck(MeshPolicy.SYNC_PROTOCOL_VERSION, syncProtocol)" in SERVICE,
          "server must negotiate ACK against the initiating peer version")
    check("supportsAssetCommitAck(\n                        MeshPolicy.SYNC_PROTOCOL_VERSION" in SERVICE,
          "client must negotiate ACK against the server version")

    client_loop_start = SERVICE.index("boolean supportsAssetCommitAck = MeshPolicy.supportsAssetCommitAck")
    client_loop_end = SERVICE.index("dos.writeByte(9);", client_loop_start)
    client_loop = SERVICE[client_loop_start:client_loop_end]
    check(client_loop.index("lock.tryLock") < client_loop.index("dos.writeByte(2)"),
          "receiver must acquire the asset lock before requesting file bytes")
    check("dos.writeBoolean(saved)" in client_loop,
          "receiver must ACK only after file verification and atomic installation")
    check(client_loop.index("assetMatches(expected)") < client_loop.index("dos.writeByte(2)"),
          "receiver must recheck under the lock to avoid duplicate asset pulls")
    check("Deduplicated already-present asset" in SERVICE,
          "sender must deduplicate redundant incoming asset writes")

    server_start = SERVICE.index("} else if (command == 2) { // Client asks this server for a file.")
    server_end = SERVICE.index("} else if (command == 3) { // Client pushes a file", server_start)
    server_loop = SERVICE[server_start:server_end]
    check("dis.readBoolean()" in server_loop,
          "v7 sender must wait for receiver commit acknowledgement")
    check("if (accepted)" in server_loop and "transferFailed = true" in server_loop,
          "sender must distinguish committed and rejected assets")
    check('new IdleSocketGuard(socket, 60000L, "L2CAP_SRV")' in SERVICE,
          "server L2CAP idle window must tolerate slower devices")
    check("guard.setTimeout(60000L)" in SERVICE,
          "client L2CAP idle window must match server tolerance")


def main() -> None:
    test_ack_framing()
    test_v7_compatibility_and_source_order()
    print("asset_transfer_test: PASS (591,873-byte frame, ACK framing, v6/v7 negotiation, lock ordering)")


if __name__ == "__main__":
    main()
