# BlueNet

**Version 10.0 — mesh collision and session-ownership stability update**

BlueNet is an offline, nearby-device sharing app for Android. Phones discover BlueNet peers over Bluetooth Low Energy (BLE), then exchange database changes and referenced media over Bluetooth L2CAP CoC where available, with a GATT compatibility fallback.

## What this version improves

- **Multi-peer admission control:** tracks up to 512 recently-seen peer IDs, schedules at most 2 outbound sync sessions at once, and keeps at most 8 additional outbound jobs waiting. Incoming L2CAP and HTTP/GATT work also runs through bounded executors. Capacity pressure is deferred instead of being recorded as a peer failure.
- **Peer election and retry:** stable node IDs elect one preferred initiator per pair. The lower-ID node initiates promptly; the higher-ID node waits 15 seconds before recovery takeover and also pauses after observing an inbound attempt. Manual sync accelerates only the elected initiator and never bypasses failure backoff.
- **Collision arbitration:** inbound sessions identify their peer before consuming a global slot. If a preferred lower-ID peer arrives while the higher-ID phone is dialing, the higher-ID phone closes its competing outbound L2CAP socket and yields. A duplicate/busy session receives a protocol-level BUSY response instead of timing out and triggering a competing GATT connection.
- **Session ownership:** only the handler that successfully claimed a peer's in-flight lock can clear its inbound state or release that lock. Rejected duplicate sockets cannot accidentally mark the real session idle.
- **Transport fallback:** transient L2CAP errors are retried with backoff; they no longer immediately trigger GATT. GATT remains for peers with no L2CAP PSM or an explicitly detected legacy protocol.
- **Incremental metadata sync (L2CAP protocol v2):** peers exchange compact record manifests, then transfer only records that are missing or newer. Record comparisons are keyed and deterministic; duplicate replays do not create duplicate records. Older BlueNet peers and GATT fallback remain supported through the legacy full-bundle path (the fallback is less bandwidth-efficient).
- **Conflict handling:** records use deterministic last-writer-wins comparison (`updatedAt`, then content digest). Delete markers are retained as tombstones. Likes and comments are merged by stable per-item IDs, including unlike/comment-delete state.
- **Asset-aware sync:** peers compare referenced file path, size and CRC32. Only missing or different assets are transferred in bounded batches. The server sends an explicit convergence acknowledgement, so a large inventory that needs multiple rounds cannot be reported as complete early. Files are received to unique temporary files, checked, and atomically replaced so an interrupted transfer does not damage an existing copy.
- **Video feedback:** while a video is moving between peers, the UI shows a compact orange **“Syncing video”** dialogue with progress instead of a stream of per-file transfer messages.
- **Account data:** passcodes are stored as PBKDF2-HMAC-SHA256 verifiers rather than cleartext. A username-derived stable salt is used so accounts created independently while offline can still converge after peers meet. The verifier is still shared as mesh account metadata; use strong, unique passcodes.

## Build an APK with GitHub Actions

1. Push the repository to `main` or `master`, or open **Actions → Build BlueNet Android APK → Run workflow**.
2. The workflow runs the Java mesh-policy tests and a 512-node mesh convergence simulation (including replay, bounded media batches and completion acknowledgement) before compiling the APK.
3. Open the completed workflow run and download the **BlueNet-APK** artifact. Extract `BlueNet.apk`.

The workflow signs a debug APK for sideloading and testing. It is not a Play Store release build. For repeat installs that must update an already-installed APK without losing app data, configure these GitHub repository Actions secrets with one stable, privately held debug keystore: `BLUENET_DEBUG_KEYSTORE_BASE64` (base64-encoded JKS/PKCS12 file), `BLUENET_DEBUG_KEYSTORE_PASSWORD`, `BLUENET_DEBUG_KEY_ALIAS`, and `BLUENET_DEBUG_KEY_PASSWORD`. Without those secrets, each workflow run generates an ephemeral key; Android will not accept that APK as an update to an install signed by a different key. Do not use a debug key for production distribution.

## Local validation

Run from the repository root:

```bash
python3 tests/mesh_stress_test.py
mkdir -p /tmp/bluenet-test-out
javac --release 8 -d /tmp/bluenet-test-out MeshPolicy.java tests/MeshPolicyTest.java
java -cp /tmp/bluenet-test-out com.bluenet.mesh.MeshPolicyTest
```

These tests validate deterministic sync/merge rules, simulated multi-peer convergence, duplicate suppression, tombstones, asset mismatch detection, ID uniqueness, and scheduler limits. They do **not** emulate Android Bluetooth controllers, radio interference, vendor firmware, background process killing, or real-world throughput. Test on several physical Android devices before a public rollout.

## Important deployment limits

- This is a **local Bluetooth mesh**, not a worldwide internet mesh. Phones must be within Bluetooth range, or meet other phones that can relay their changes later. BlueNet has no cloud relay in this repository, so it cannot guarantee instant global delivery to users in other locations.
- “512 peers” is a tracking ceiling, not 512 simultaneous Bluetooth connections. Actual radio/controller limits vary by phone and Android vendor. BlueNet deliberately limits concurrent sessions to protect stability and battery life.
- Android may stop or restrict background work if the process is killed or the user/device restricts the app. The mesh service must remain running for continuous discovery and propagation. See the Android background Bluetooth guidance: <https://developer.android.com/develop/connectivity/bluetooth/ble/background>.
- The current Bluetooth transport is not end-to-end encrypted or cryptographically authenticated between BlueNet users. Do not treat nearby-peer sync as a secure private channel or store sensitive content in this build. The orange video dialogue describes transfer activity, not encryption.
- GATT fallback has smaller practical payload limits than L2CAP. Large media transfers should be tested with L2CAP on the intended device fleet.

## Android requirements

- Android 8.0 / API 26 or newer.
- Bluetooth Low Energy hardware with BLE scanning and advertising support.
- Android 12+ Nearby devices permissions. Older Android versions may require location permission and location services for BLE scanning.

## Build note: keep the mesh policy source with the service

`MeshService.java` depends on `MeshPolicy.java`. Keep the root `MeshPolicy.java`
file and the `.github/workflows/build.yml` workflow when updating the repository.
The workflow also includes `.github/build-support/MeshPolicy.java` as a recovery
copy for incomplete/manual uploads, verifies the required methods, and explicitly
copies the class to `src/com/bluenet/mesh/` before compiling. Replace the complete
repository contents when installing an updated ZIP; do not update only the two
main Java files.
