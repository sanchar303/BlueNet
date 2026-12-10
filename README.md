# BlueNet

**Version 14.0 — acknowledged, lock-safe photo/music/document transfer**

BlueNet is an offline, nearby-device sharing app for Android. Phones discover peers over Bluetooth Low Energy (BLE), then exchange database changes and referenced files over Bluetooth L2CAP CoC where available, with a GATT compatibility fallback.

## What changed in 13.0

- **BlueTube has been removed from the app.** The old home URL now opens BlueGram. There is no BlueTube page or video feed in the navigation.
- **Video sharing and video mesh transfers are disabled.** New video uploads are rejected by the local upload endpoint, video assets are excluded from the share manifest, and legacy video-only L2CAP commands are rejected before session resources are allocated. This removes the video-transfer workload that was competing with other sync activity.
- **Existing data is preserved.** The `videos` database collection and files already stored on a device are not deleted or rewritten. Legacy video metadata remains part of database compatibility/merge, but its video file bytes are no longer advertised or transferred. Old files in `media/` remain on disk; the mesh no longer shares that legacy folder.
- **BlueGram stays.** Posts, profile edits, comments, comment deletions, post deletions, likes and unlikes continue to use the shared database merge path. Like/unlike actions use a dedicated idempotent endpoint. A failed database write now returns an error instead of reporting success.
- **Original photo bytes are kept.** BlueGram uploads the selected image file directly; it does not resize, crop, canvas-render, recompress or change the file format. Every photo in a post has a **Download photo** action. The displayed image uses `object-fit: contain` so it is not cropped by the feed.
- **Files supports pictures, music and documents.** Uploaded files are stored under `vault/` with their original bytes and metadata. Pictures are previewed in the Files page and can be downloaded. Common audio formats get an in-page audio player with play/pause/seek controls and a download action. Other supported files can be opened or downloaded.
- **File integrity is checked.** BlueGram photos and Files/Vault entries are exchanged through the asset manifest using path, byte size and CRC32. Receivers validate the transferred bytes and atomically replace the destination only after a complete transfer. The active share folders are `social/` and `vault/`; legacy `media/` is intentionally excluded.
- **One checked database-write helper is used by the app pages.** The local API validates JSON, checks the durable write result, and only then updates the beacon and schedules nearby sync.
- **Orange status dialogue is for shared files.** The compact orange message says “Syncing shared files” and reports aggregate transfer progress without exposing per-file transfer chatter.

## What changed in 14.0

- **Per-file delivery acknowledgement.** Protocol v7 peers now exchange an explicit receiver commit acknowledgement after the received file is flushed, checksum-verified and atomically installed. A sender no longer treats writing bytes to a Bluetooth socket as proof that the receiver saved the file.
- **Lock before request.** A receiver now obtains its per-asset lock before asking a peer to start sending. This avoids the old deadlock/idle-timeout window where the sender began transmitting while the receiver waited for a local file lock.
- **Bounded lock waits.** Asset locks use short timed acquisition. Busy files are deferred and retried instead of holding the socket indefinitely. Incoming asset frames are drained and negatively acknowledged when a write lock is unavailable.
- **Longer idle window with progress refresh.** L2CAP session idle timeout is 60 seconds, and file I/O refreshes the watchdog. This tolerates slower storage and radio pauses while lock acquisition remains bounded.
- **Crash-safe receive.** Incoming assets are written to unique temporary files, flushed to storage, CRC32-checked against the manifest, and atomically moved into place before a positive acknowledgement is sent.
- **Backward compatibility.** The commit acknowledgement is negotiated only when both peers advertise protocol v7 or later. v6 and earlier peers continue using their existing wire behaviour.

## Mesh synchronization design

- Tracks up to 512 recently-seen peer IDs, schedules at most 2 outbound sync sessions at once, and keeps at most 8 additional jobs waiting. Incoming L2CAP, HTTP and GATT work also uses bounded executors.
- Stable node IDs elect one preferred initiator per pair. The lower-ID node initiates promptly; the higher-ID node waits before using recovery takeover. Simultaneous dials resolve deterministically, and rejected duplicate sessions cannot clear another session's active lock.
- Transient L2CAP errors use retry backoff. A BUSY response is treated as backpressure rather than an immediate GATT fallback.
- Peers exchange compact record manifests and bounded delta batches. Records merge by stable key and deterministic version/content ordering; deletes remain as tombstones. Likes and comments merge by their per-user/per-item IDs and desired state.
- Asset manifests contain only active BlueGram photo and Files/Vault paths. Existing matching files are skipped; missing or checksum-mismatched files are transferred. A completion acknowledgement prevents an incomplete batch from being marked as fully synchronized.
- The full database compatibility model retains `users`, `posts`, `videos`, `files`, `tools` and `bulletins`, so existing records are not discarded by this app update.

## Build an APK with GitHub Actions

1. Replace the repository contents with this project and push to `main` or `master`, or open **Actions → Build BlueNet Android APK → Run workflow**.
2. The workflow runs the Java mesh-policy tests and the multi-peer/asset integrity simulation before compiling the APK.
3. Open the completed workflow run and download the **BlueNet-APK** artifact. Extract `BlueNet.apk`.

The workflow signs a debug APK for sideloading and testing. It is not a Play Store release build. For repeat installs that must update an already-installed APK without losing app data, configure these GitHub repository Actions secrets with one stable, privately held debug keystore: `BLUENET_DEBUG_KEYSTORE_BASE64` (base64-encoded JKS/PKCS12 file), `BLUENET_DEBUG_KEYSTORE_PASSWORD`, `BLUENET_DEBUG_KEY_ALIAS`, and `BLUENET_DEBUG_KEY_PASSWORD`. Without those secrets, each workflow run generates an ephemeral key; Android will not accept that APK as an update to an install signed by a different key. Do not use a debug key for production distribution.

## Local validation

Run from the repository root:

```bash
python3 tests/mesh_stress_test.py
python3 tests/asset_transfer_test.py
mkdir -p /tmp/bluenet-test-out
javac --release 8 -d /tmp/bluenet-test-out MeshPolicy.java tests/MeshPolicyTest.java
java -cp /tmp/bluenet-test-out com.bluenet.mesh.MeshPolicyTest
```

The tests cover simulated multi-peer convergence, duplicate suppression, tombstones, deterministic conflicts, bounded scheduling, photo/music/document asset manifests, exact-byte preservation, per-file commit acknowledgement framing, v6/v7 compatibility negotiation, lock-before-request ordering, video-transfer exclusion, legacy database preservation, and BlueGram like-state replay. They do **not** emulate Android Bluetooth controllers, radio interference, vendor firmware, background process killing or real-world throughput. Test on several physical Android devices before public rollout.

## Important deployment limits

- This is a **local Bluetooth mesh**, not a worldwide internet mesh. Phones need to be within Bluetooth range or meet other phones that can relay changes later. There is no cloud relay in this repository, so it cannot guarantee instant global delivery to users in other locations.
- “512 peers” is a tracking ceiling, not 512 simultaneous Bluetooth connections. Actual radio/controller limits vary by phone and Android vendor. BlueNet deliberately limits concurrent sessions to protect stability and battery life. Removing video transfers gives database actions and shared pictures/music more available airtime, but Bluetooth bandwidth is still finite; large files and crowded radio environments cannot be made physically instantaneous.
- The database is synchronized before referenced files in a session. This lets posts, likes and metadata propagate before larger pictures/music finish transferring. Files are then exchanged with nearby peers and can continue spreading as devices encounter one another.
- Android may stop or restrict background work if the process is killed or the user/device restricts the app. The mesh service must remain running for continuous discovery and propagation. See Android's background Bluetooth guidance: <https://developer.android.com/develop/connectivity/bluetooth/ble/background>.
- The current Bluetooth transport is not end-to-end encrypted or cryptographically authenticated between BlueNet users. Do not treat nearby-peer sync as a secure private channel or store sensitive content in this build.
- GATT fallback has smaller practical payload limits than L2CAP. Larger picture/music files should be tested with L2CAP on the intended device fleet.

## Android requirements

- Android 8.0 / API 26 or newer.
- Bluetooth Low Energy hardware with BLE scanning and advertising support.
- Android 12+ Nearby devices permissions. Older Android versions may require location permission and location services for BLE scanning.

## Build note: keep the mesh policy source with the service

`MeshService.java` depends on `MeshPolicy.java`. Keep the root `MeshPolicy.java` file and `.github/workflows/build.yml` when updating the repository. The workflow includes `.github/build-support/MeshPolicy.java` as a recovery copy for incomplete/manual uploads, verifies the required methods, and explicitly copies the class to `src/com/bluenet/mesh/` before compiling. Replace the complete repository contents when installing an updated ZIP; do not update only the main Java files.
