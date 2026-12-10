package com.bluenet.mesh;

import android.Manifest;
import android.app.*;
import android.bluetooth.*;
import android.bluetooth.le.*;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.PackageManager;
import android.content.pm.ServiceInfo;
import android.location.LocationManager;
import android.net.Uri;
import android.os.Build;
import android.os.IBinder;
import android.os.ParcelUuid;
import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.security.SecureRandom;
import java.security.MessageDigest;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

public class MeshService extends Service {
    private static final String CHANNEL_ID = "bluenet_mesh_channel";
    private static final int NOTIF_ID = 8848;
    private static final int MAX_HTTP_HEADER_BYTES = 64 * 1024;
    private static final int MAX_HTTP_API_BODY_BYTES = 8 * 1024 * 1024;
    private static final int MAX_HTTP_UPLOAD_BYTES = 300 * 1024 * 1024;
    private static final int MAX_GATT_REQUEST_BYTES = 20 * 1024 * 1024;
    private static final int MAX_GATT_REQUEST_PARTS = 40000;
    private static final int MAX_GATT_INFLIGHT_REQUESTS = 4;
    private static final int MAX_MESH_BUNDLE_BYTES = 15 * 1024 * 1024;
    private static final int MAX_SYNC_ASSETS = 10000;
    private static final int MAX_SYNC_DELTA_BATCHES = 256;
    private static final int MAX_VIDEO_FILES_PER_SESSION = 1;
    private static final int MAX_COMPAT_VIDEO_FILES_PER_SESSION = 3;
    private static final long MAX_VIDEO_BYTES_PER_SESSION = 300L * 1024L * 1024L;
    private static final int VIDEO_IO_BUFFER_BYTES = 128 * 1024;
    // A bounded media quantum lets many nearby peers take turns instead of one large
    // video monopolizing a Bluetooth connection for its entire duration.
    private static final int VIDEO_CHUNK_BYTES = 1024 * 1024;
    private static final long VIDEO_SOCKET_IDLE_TIMEOUT_MS = 120000L;
    private static final int MAX_ACTIVE_VIDEO_SESSIONS = 2;
    private static final int MAX_ACTIVE_MESH_SESSIONS = 3;
    private static final int MAX_SYNC_DELTA_BATCH_BYTES = 3 * 1024 * 1024;
    private static final long MAX_SYNC_DELTA_TOTAL_BYTES = 64L * 1024L * 1024L;
    private static final int MAX_TRACKED_PEERS = 512;
    private static final int MAX_OUTBOUND_SYNCES = 2;
    private static final int MAX_OUTBOUND_QUEUE = 8;
    private static final int MAX_INBOUND_L2CAP_SYNCES = 2;
    private static final long PEER_FRESH_MS = 15000L;
    private static final long PEER_EXPIRE_MS = 60000L;
    private static final long PRIMARY_ROLE_DELAY_MS = 700L;
    private static final long SECONDARY_ROLE_DELAY_MS = 5500L;
    private static final int PASSWORD_HASH_ITERATIONS = 120000;
    private static final int ASSET_LOCK_STRIPES = 32;
    // Standard 16-bit Bluetooth Base UUID (0xCAFE) -> uses compact 18-byte AD Type 0x16 (fits inside 31-byte legacy BLE limit)
    private static final UUID SERVICE_UUID = UUID.fromString("0000cafe-0000-1000-8000-00805f9b34fb");
    private static final UUID REQ_UUID     = UUID.fromString("0000caf1-0000-1000-8000-00805f9b34fb");
    private static final UUID RESP_UUID    = UUID.fromString("0000caf2-0000-1000-8000-00805f9b34fb");
    // A second 16-bit service-data field carries the remaining 6 bytes of the 48-bit node ID.
    // Keeping the original 14-byte BN beacon intact lets older BlueNet builds still discover us.
    private static final UUID EXT_ID_UUID = UUID.fromString("0000caff-0000-1000-8000-00805f9b34fb");

    static class PeerNode {
        String nodeId;
        volatile BluetoothDevice device;
        volatile int stateHash;
        volatile int l2capPsm;
        volatile int protocolVersion = 1;
        volatile int rssi;
        volatile long lastSeenMs;
        volatile long firstSeenMs;
        volatile long lastStateChangeMs;
        volatile long lastAttemptMs;
        volatile long lastSuccessMs;
        volatile long retryAfterMs;
        volatile long lastInboundAttemptMs;
        volatile int consecutiveFailures;
        volatile String lastResult = "Discovered";
        volatile boolean incomingSyncInProgress;
        volatile BluetoothSocket outboundSocket;
        // True only while this peer's outbound L2CAP socket is carrying media.
        // Metadata sessions are always higher priority and must never be pre-empted by video.
        volatile boolean outboundVideoSession;
        volatile List<String> pendingVideoDownloads = Collections.emptyList();
        volatile List<String> pendingVideoUploads = Collections.emptyList();
        volatile Map<String, AssetInfo> pendingVideoDownloadInfo = Collections.emptyMap();
        volatile long videoRetryAfterMs;
        volatile int videoFailures;
        final AtomicBoolean inFlight = new AtomicBoolean(false);
        final AtomicBoolean videoInFlight = new AtomicBoolean(false);
    }

    private enum L2capResult { SUCCESS, BUSY, LEGACY_PEER, RETRY }

    static class Assembly {
        int total = -1;
        long updated = System.currentTimeMillis();
        long bytesReceived = 0L;
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    static class AssetInfo {
        final String path;
        final long length;
        final long crc32;

        AssetInfo(String path, long length, long crc32) {
            this.path = path;
            this.length = length;
            this.crc32 = crc32;
        }
    }

    static class FileDigest {
        final long length;
        final long modified;
        final long crc32;

        FileDigest(long length, long modified, long crc32) {
            this.length = length;
            this.modified = modified;
            this.crc32 = crc32;
        }
    }

    static class TransferProgress {
        final long total;
        volatile long completed;

        TransferProgress(long total) {
            this.total = Math.max(0L, total);
        }
    }

    static class RecordVersion {
        final long updatedAt;
        final String digest;
        RecordVersion(long updatedAt, String digest) {
            this.updatedAt = updatedAt;
            this.digest = digest == null ? "" : digest;
        }
    }

    static class RecordEnvelope {
        final String collection;
        final JSONObject record;
        RecordEnvelope(String collection, JSONObject record) {
            this.collection = collection;
            this.record = record;
        }
    }

    static class SyncPlan {
        final String controlBundle;
        final List<String> deltaBatches;
        SyncPlan(String controlBundle, List<String> deltaBatches) {
            this.controlBundle = controlBundle;
            this.deltaBatches = deltaBatches;
        }
    }

    private final class IdleSocketGuard implements Closeable {
        private final BluetoothSocket sock;
        private volatile long idleMs;
        private final String tag;
        private volatile long lastActivityMs = System.currentTimeMillis();
        private final ScheduledFuture<?> task;

        IdleSocketGuard(BluetoothSocket sock, long idleMs, String tag) {
            this.sock = sock;
            this.idleMs = idleMs;
            this.tag = tag;
            this.task = socketWatchdog.scheduleAtFixedRate(() -> {
                long limit = this.idleMs;
                if ((System.currentTimeMillis() - lastActivityMs) > limit) {
                    recordError(this.tag, "Socket timeout (" + limit + "ms)");
                    try { this.sock.close(); } catch (Exception ignored) {}
                }
            }, 1000L, 1000L, TimeUnit.MILLISECONDS);
        }

        void setTimeout(long newIdleMs) {
            this.idleMs = newIdleMs;
            touch();
        }

        void touch() {
            lastActivityMs = System.currentTimeMillis();
        }

        @Override
        public void close() {
            task.cancel(false);
        }
    }

    private BluetoothAdapter adapter;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private BluetoothServerSocket l2capServer;
    private BluetoothGattServer gattServer;
    private BluetoothGattCharacteristic respChar;
    private ScanCallback activeScanCallback;

    private final ScheduledExecutorService socketWatchdog = Executors.newSingleThreadScheduledExecutor(daemonThreadFactory("BlueNet-Socket-Watchdog"));
    private final ThreadPoolExecutor syncCoordinatorExecutor = new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1),
            daemonThreadFactory("BlueNet-Sync-Coordinator"), new ThreadPoolExecutor.AbortPolicy());
    private final ThreadPoolExecutor outboundSyncExecutor = new ThreadPoolExecutor(
            MAX_OUTBOUND_SYNCES, MAX_OUTBOUND_SYNCES, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(MAX_OUTBOUND_QUEUE), daemonThreadFactory("BlueNet-Peer-Sync"), new ThreadPoolExecutor.AbortPolicy());
    // Media has its own bounded, lower-priority lane. Two transfers allow a node
    // to relay content to more than one neighbour while the global gate reserves
    // at least one connection slot for latency-sensitive metadata sync.
    private final ThreadPoolExecutor videoSyncExecutor = new ThreadPoolExecutor(
            MAX_ACTIVE_VIDEO_SESSIONS, MAX_ACTIVE_VIDEO_SESSIONS, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(24), daemonThreadFactory("BlueNet-Video-Sync"),
            new ThreadPoolExecutor.AbortPolicy());
    private final Set<String> queuedVideoPeers = ConcurrentHashMap.newKeySet();
    private final ThreadPoolExecutor inboundL2capExecutor = new ThreadPoolExecutor(
            1, MAX_INBOUND_L2CAP_SYNCES, 30L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(8), daemonThreadFactory("BlueNet-L2CAP-In"), new ThreadPoolExecutor.AbortPolicy());
    private final ThreadPoolExecutor httpWorkerExecutor = new ThreadPoolExecutor(
            2, 8, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(64),
            daemonThreadFactory("BlueNet-HTTP"), new ThreadPoolExecutor.AbortPolicy());
    private final ThreadPoolExecutor gattRequestExecutor = new ThreadPoolExecutor(
            1, 2, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(8),
            daemonThreadFactory("BlueNet-GATT-Request"), new ThreadPoolExecutor.AbortPolicy());
    private final ThreadPoolExecutor gattWriteExecutor = new ThreadPoolExecutor(
            1, 2, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(8),
            daemonThreadFactory("BlueNet-GATT-Write"), new ThreadPoolExecutor.AbortPolicy());
    private final ReentrantLock dbLock = new ReentrantLock();
    private final ReentrantLock advLock = new ReentrantLock();
    private final ReentrantLock scanLock = new ReentrantLock();
    private final Semaphore gattClientGate = new Semaphore(1, true);
    private final Semaphore meshConnectionGate = new Semaphore(MAX_ACTIVE_MESH_SESSIONS, true);
    private final Semaphore videoConnectionGate = new Semaphore(MAX_ACTIVE_VIDEO_SESSIONS, true);
    private final SecureRandom secureRandom = new SecureRandom();
    private final Object fingerprintLock = new Object();
    private final Object passwordMigrationLock = new Object();
    private final Map<String, PeerNode> peers = new ConcurrentHashMap<>();
    private final Map<String, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();
    private final Map<String, Semaphore> notifyAckByDevice = new ConcurrentHashMap<>();
    private final Map<String, FileDigest> fileDigestCache = new ConcurrentHashMap<>();
    private final Map<String, TransferProgress> activeVideoTransfers = new ConcurrentHashMap<>();
    private final Set<BluetoothSocket> liveL2capSockets = ConcurrentHashMap.newKeySet();
    private final ReentrantLock[] assetLockStripes = createAssetLockStripes();
    private final ConcurrentLinkedDeque<String> debugLogs = new ConcurrentLinkedDeque<>();

    private final AtomicInteger totalBlePackets = new AtomicInteger(0);
    private final AtomicInteger blueNetBeacons = new AtomicInteger(0);
    private final AtomicInteger syncSuccessCount = new AtomicInteger(0);
    private final AtomicInteger syncFailCount = new AtomicInteger(0);
    private final AtomicInteger activeSyncSessions = new AtomicInteger(0);
    private final AtomicInteger activeOutboundSyncs = new AtomicInteger(0);
    private final AtomicInteger activeInboundSyncs = new AtomicInteger(0);
    private final AtomicBoolean syncEvaluationQueued = new AtomicBoolean(false);
    private final AtomicBoolean forceSyncPending = new AtomicBoolean(false);
    private final AtomicBoolean beaconRestartQueued = new AtomicBoolean(false);
    private final AtomicLong transferSequence = new AtomicLong(0L);

    private String nodeId;
    private volatile boolean stateFingerprintDirty = true;
    private volatile int cachedStateFingerprint;
    private final AtomicLong stateMutationVersion = new AtomicLong(0L);
    private volatile boolean legacyPasswordMigrationDone = false;
    private int myL2capPsm = 0;
    private int lastAdvertisedHash = 0;
    private int lastAdvertisedPsm = -1;
    private volatile long lastBeaconRestartMs = 0L;
    private volatile boolean isAdvertising = false;
    private volatile boolean isScanning = false;

    private File siteRoot;
    private volatile boolean serviceRunning = false;
    private volatile boolean httpRunning = false;
    private volatile boolean meshRunning = false;
    private volatile ServerSocket httpServerSocket;
    private volatile Thread httpThread;
    private volatile Thread watchdogThread;
    private volatile Thread l2capAcceptThread;
    private volatile boolean syncingNow = false;
    private volatile String syncStatus = "Starting...";
    private volatile String advState = "Idle";
    private volatile String scanState = "Idle";
    private volatile String lastError = "";
    private volatile long lastSyncCompletedMs = 0L;

    private static ThreadFactory daemonThreadFactory(String prefix) {
        AtomicInteger counter = new AtomicInteger(0);
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static ReentrantLock[] createAssetLockStripes() {
        ReentrantLock[] locks = new ReentrantLock[ASSET_LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++) locks[i] = new ReentrantLock();
        return locks;
    }

    private ReentrantLock assetLock(String relativePath) {
        return assetLockStripes[Math.floorMod(relativePath.hashCode(), assetLockStripes.length)];
    }

    private void markStateDirty() {
        // A generation counter prevents a write that races fingerprint calculation
        // from having its dirty flag accidentally overwritten by the calculator.
        stateMutationVersion.incrementAndGet();
        stateFingerprintDirty = true;
    }

    private void beginMeshSession() {
        int active = activeSyncSessions.incrementAndGet();
        syncingNow = true;
        syncStatus = "Syncing with nearby devices...";
        // Keep BLE discovery active while transferring so newly arriving peers are not missed.
    }

    private void endMeshSession() {
        int active = activeSyncSessions.decrementAndGet();
        if (active < 0) {
            activeSyncSessions.set(0);
            active = 0;
        }
        syncingNow = active > 0;
        if (active == 0) {
            if (peers.isEmpty()) syncStatus = "Scanning Mesh...";
            else syncStatus = "Mesh ready • " + peers.size() + " peer(s)";
            if (meshRunning) updateBeaconAdvertisement(computeStateFingerprint(), false);
        }
    }

    private String beginVideoTransfer(String folder, String name, long totalBytes) {
        if (!"media".equals(folder) || !isVideoAssetName(name)) return null;
        String key = "video-" + transferSequence.incrementAndGet();
        activeVideoTransfers.put(key, new TransferProgress(totalBytes));
        return key;
    }

    private void updateVideoTransfer(String key, long completedBytes) {
        if (key == null) return;
        TransferProgress progress = activeVideoTransfers.get(key);
        if (progress != null) progress.completed = Math.max(0L, completedBytes);
    }

    private void finishVideoTransfer(String key) {
        if (key != null) activeVideoTransfers.remove(key);
    }

    private static boolean isVideoAssetName(String name) {
        if (name == null) return false;
        String lower = name.toLowerCase(Locale.US);
        return lower.endsWith(".mp4") || lower.endsWith(".m4v") || lower.endsWith(".mov")
                || lower.endsWith(".webm") || lower.endsWith(".mkv") || lower.endsWith(".3gp");
    }

    private static boolean isDeferredVideoAssetPath(String relativePath) {
        if (relativePath == null || !relativePath.startsWith("media/")) return false;
        return isVideoAssetName(relativePath.substring("media/".length()));
    }

    private static List<String> filterVideoPaths(Collection<String> paths, boolean videos) {
        List<String> out = new ArrayList<>();
        if (paths == null) return out;
        for (String path : paths) {
            if (isSafeRelativePathForFilter(path) && isDeferredVideoAssetPath(path) == videos) out.add(path);
        }
        Collections.sort(out);
        return out;
    }

    private static boolean isSafeRelativePathForFilter(String path) {
        if (path == null) return false;
        String[] parts = path.split("/", 2);
        return parts.length == 2 && isAllowedAssetFolder(parts[0]) && isSafeAssetName(parts[1]);
    }

    // A stable part-file name allows the same peer pair to resume a transfer
    // after a Bluetooth disconnect or Android briefly suspending the service.
    private File videoPartFile(String relativePath, String remoteNodeId, long length, long crc32) {
        if (!isSafeRelativeAssetPath(relativePath)) return null;
        String[] parts = relativePath.split("/", 2);
        String safePeer = MeshPolicy.normalizeNodeId(remoteNodeId);
        if (!MeshPolicy.isValidNodeId(safePeer) || length <= 0L || crc32 < 0L) return null;
        // Partial data is content-addressed rather than peer-addressed. If one source
        // disconnects, any other nearby peer advertising the same path/size/CRC can
        // continue from the existing byte offset instead of restarting at byte zero.
        String contentKey = sha256Hex(relativePath).substring(0, 16);
        File dir = new File(siteRoot, parts[0]);
        return new File(dir, parts[1] + ".meshpart." + contentKey + "."
                + Long.toHexString(length) + "." + Long.toHexString(crc32));
    }

    private long videoPartOffset(File part, long expectedLength) {
        if (part == null || !part.isFile()) return 0L;
        long size = part.length();
        if (size < 0L || size > expectedLength) {
            part.delete();
            return 0L;
        }
        return size;
    }

    private void pruneVideoPartFiles(File dir, String originalName, File keep) {
        if (dir == null || originalName == null) return;
        File[] files = dir.listFiles();
        if (files == null) return;
        String prefix = originalName + ".meshpart.";
        String keepPath = keep == null ? "" : keep.getAbsolutePath();
        long staleBefore = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(7);
        for (File file : files) {
            if (file != null && file.getName().startsWith(prefix)
                    && !file.getAbsolutePath().equals(keepPath)
                    && file.lastModified() > 0L && file.lastModified() < staleBefore) {
                try { file.delete(); } catch (Exception ignored) {}
            }
        }
    }

    private void logEvent(String tag, String msg) {
        String ts = new SimpleDateFormat("HH:mm:ss", Locale.US).format(new Date());
        debugLogs.addFirst("[" + ts + "] [" + tag + "] " + msg);
        while (debugLogs.size() > 140) {
            debugLogs.pollLast();
        }
    }

    private void recordError(String tag, String msg) {
        lastError = tag + ": " + msg;
        logEvent("ERR:" + tag, msg);
    }

    private final AdvertiseCallback advCallback = new AdvertiseCallback() {
        @Override
        public void onStartSuccess(AdvertiseSettings settingsInEffect) {
            isAdvertising = true;
            advState = "Broadcasting (31B)";
            if (lastError.startsWith("BLE_ADV:")) lastError = "";
            logEvent("BLE_ADV", "Beacon active • Hash=" + Integer.toHexString(lastAdvertisedHash) + " PSM=" + myL2capPsm);
        }

        @Override
        public void onStartFailure(int errorCode) {
            isAdvertising = false;
            String reason = explainAdvError(errorCode);
            advState = "Failed (" + reason + ")";
            recordError("BLE_ADV", reason + " (code " + errorCode + ")");
        }
    };

    private static String explainAdvError(int code) {
        switch (code) {
            case AdvertiseCallback.ADVERTISE_FAILED_DATA_TOO_LARGE: return "DATA_TOO_LARGE (>31B)";
            case AdvertiseCallback.ADVERTISE_FAILED_TOO_MANY_ADVERTISERS: return "TOO_MANY_ADVERTISERS";
            case AdvertiseCallback.ADVERTISE_FAILED_ALREADY_STARTED: return "ALREADY_STARTED";
            case AdvertiseCallback.ADVERTISE_FAILED_INTERNAL_ERROR: return "INTERNAL_HAL_ERROR";
            case AdvertiseCallback.ADVERTISE_FAILED_FEATURE_UNSUPPORTED: return "BLE_PERIPHERAL_UNSUPPORTED";
            default: return "UNKNOWN_" + code;
        }
    }

    private static String explainScanError(int code) {
        switch (code) {
            case ScanCallback.SCAN_FAILED_ALREADY_STARTED: return "ALREADY_STARTED";
            case ScanCallback.SCAN_FAILED_APPLICATION_REGISTRATION_FAILED: return "APP_REG_FAILED (Toggle BT)";
            case ScanCallback.SCAN_FAILED_INTERNAL_ERROR: return "INTERNAL_HAL_ERROR";
            case ScanCallback.SCAN_FAILED_FEATURE_UNSUPPORTED: return "SCAN_UNSUPPORTED";
            default: return "UNKNOWN_" + code;
        }
    }

    private static String explainGattDisconnectStatus(int status) {
        // Android forwards HCI disconnect reason 0x13 as status 19 on many BLE stacks.
        if (status == 19) return "REMOTE_USER_TERMINATED";
        if (status == 8) return "CONNECTION_TIMEOUT";
        if (status == 22) return "LOCAL_HOST_TERMINATED";
        if (status == 34) return "LMP_RESPONSE_TIMEOUT";
        return "STATUS_" + status;
    }

    private long peerRetryDelayMs(int failures) {
        long base = MeshPolicy.retryDelayMs(failures);
        return base + java.util.concurrent.ThreadLocalRandom.current().nextLong(0L, 701L);
    }

    private void markPeerSyncFailure(PeerNode peer, String reason) {
        if (peer == null) return;
        long now = System.currentTimeMillis();
        peer.lastAttemptMs = now;
        peer.consecutiveFailures = Math.min(10, peer.consecutiveFailures + 1);
        peer.retryAfterMs = now + peerRetryDelayMs(peer.consecutiveFailures);
        peer.lastResult = "Failed: " + reason;
    }

    private final BroadcastReceiver btStateReceiver = new BroadcastReceiver() {
        @Override
        public void onReceive(Context context, Intent intent) {
            if (BluetoothAdapter.ACTION_STATE_CHANGED.equals(intent.getAction())) {
                int state = intent.getIntExtra(BluetoothAdapter.EXTRA_STATE, BluetoothAdapter.ERROR);
                if (state == BluetoothAdapter.STATE_ON) {
                    logEvent("BT", "Bluetooth turned ON -> starting mesh");
                    lastError = "";
                    startBluetoothMesh();
                } else if (state == BluetoothAdapter.STATE_OFF || state == BluetoothAdapter.STATE_TURNING_OFF) {
                    logEvent("BT", "Bluetooth turned OFF");
                    stopBluetoothMesh();
                    syncStatus = "Bluetooth Off";
                }
            }
        }
    };

    @Override
    public void onCreate() {
        super.onCreate();
        serviceRunning = true;
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        new File(siteRoot, "media").mkdirs();
        new File(siteRoot, "social").mkdirs();
        new File(siteRoot, "vault").mkdirs();
        new File(siteRoot, "_db").mkdirs();

        initIdentity();
        // startForegroundService() must be promoted within five seconds, even when
        // Bluetooth is switched off or Location is disabled.
        if (hasBlePermissions()) {
            promoteToForeground("Starting offline mesh • Node #" + nodeId);
        }
        ensureDefaultSites();
        startLocalHttpServer();
        logEvent("SYS", "Service created • Node #" + nodeId + " • Android SDK " + Build.VERSION.SDK_INT);

        try {
            registerReceiver(btStateReceiver, new IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED));
        } catch (Exception ignored) {}

        startBluetoothMesh();

        // Watchdog loop: monitors radio, updates beacon only on actual state changes, and runs collision-free sync
        watchdogThread = new Thread(() -> {
            while (serviceRunning) {
                try {
                    Thread.sleep(2000);
                    long now = System.currentTimeMillis();
                    if (!httpRunning) startLocalHttpServer();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 25000);
                    peers.entrySet().removeIf(e -> {
                        PeerNode peer = e.getValue();
                        boolean expired = (now - peer.lastSeenMs) > PEER_EXPIRE_MS && !peer.inFlight.get();
                        if (expired) logEvent("MESH", "Peer #" + e.getKey() + " expired");
                        return expired;
                    });

                    if (!hasBlePermissions()) {
                        syncStatus = "Grant BLE Access";
                        continue;
                    }
                    if (!isLocationReadyForBle()) {
                        syncStatus = "Turn On Location";
                        continue;
                    }
                    BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
                    BluetoothAdapter ad = (bm != null) ? bm.getAdapter() : null;
                    if (ad == null || !ad.isEnabled()) {
                        if (meshRunning) stopBluetoothMesh();
                        syncStatus = "Turn On Bluetooth";
                        continue;
                    }
                    if (!meshRunning) {
                        startBluetoothMesh();
                        continue;
                    }

                    int myHash = computeStateFingerprint();
                    if (!isAdvertising || myHash != lastAdvertisedHash || myL2capPsm != lastAdvertisedPsm) {
                        updateBeaconAdvertisement(myHash, false);
                    }
                    if (!isScanning && !syncingNow) {
                        startBleScan();
                    }

                    if (!peers.isEmpty()) triggerInstantSync(false);
                    boolean peersConverged = true;
                    for (PeerNode peer : peers.values()) {
                        if (peer.stateHash != myHash || peer.incomingSyncInProgress || peer.inFlight.get()) {
                            peersConverged = false;
                            break;
                        }
                    }
                    if (!syncingNow) {
                        if (peers.isEmpty()) syncStatus = "Scanning Mesh...";
                        else if (peersConverged) syncStatus = "Synced (" + peers.size() + ")";
                        else syncStatus = peers.size() + " Peer" + (peers.size() > 1 ? "s" : "") + " Found";
                    }
                } catch (Exception e) {
                    recordError("WATCHDOG", String.valueOf(e.getMessage()));
                }
            }
        }, "BlueNet-Watchdog");
        watchdogThread.setDaemon(true);
        watchdogThread.start();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (hasBlePermissions()) {
            promoteToForeground("BlueNet mesh service running • Node #" + nodeId);
        }
        if (!httpRunning) startLocalHttpServer();
        if (!meshRunning) startBluetoothMesh();
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        serviceRunning = false;
        httpRunning = false;
        ServerSocket localServer = httpServerSocket;
        if (localServer != null) {
            try { localServer.close(); } catch (IOException ignored) {}
        }
        Thread watchdog = watchdogThread;
        if (watchdog != null) watchdog.interrupt();
        Thread http = httpThread;
        if (http != null) http.interrupt();
        try { unregisterReceiver(btStateReceiver); } catch (Exception ignored) {}
        stopBluetoothMesh();
        for (BluetoothSocket socket : liveL2capSockets) {
            try { socket.close(); } catch (Exception ignored) {}
        }
        liveL2capSockets.clear();
        syncCoordinatorExecutor.shutdownNow();
        outboundSyncExecutor.shutdownNow();
        videoSyncExecutor.shutdownNow();
        queuedVideoPeers.clear();
        inboundL2capExecutor.shutdownNow();
        httpWorkerExecutor.shutdownNow();
        gattRequestExecutor.shutdownNow();
        gattWriteExecutor.shutdownNow();
        socketWatchdog.shutdownNow();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private boolean hasBlePermissions() {
        if (Build.VERSION.SDK_INT >= 31) {
            return checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_SCAN) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_ADVERTISE) == PackageManager.PERMISSION_GRANTED;
        }
        return checkSelfPermission(Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED;
    }

    private boolean isLocationReadyForBle() {
        if (Build.VERSION.SDK_INT >= 31) return true;
        try {
            LocationManager lm = (LocationManager) getSystemService(Context.LOCATION_SERVICE);
            if (lm == null) return true;
            if (Build.VERSION.SDK_INT >= 28) return lm.isLocationEnabled();
            return lm.isProviderEnabled(LocationManager.GPS_PROVIDER) || lm.isProviderEnabled(LocationManager.NETWORK_PROVIDER);
        } catch (Exception e) {
            return true;
        }
    }

    private void promoteToForeground(String text) {
        if (!hasBlePermissions()) return;
        try {
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (Build.VERSION.SDK_INT >= 26 && nm != null) {
                NotificationChannel ch = new NotificationChannel(CHANNEL_ID, "BlueNet Offline Mesh", NotificationManager.IMPORTANCE_LOW);
                ch.setShowBadge(false);
                nm.createNotificationChannel(ch);
            }
            Intent openIntent = new Intent(this, MainActivity.class);
            PendingIntent pi = PendingIntent.getActivity(this, 0, openIntent,
                    Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0);

            Notification.Builder nb = (Build.VERSION.SDK_INT >= 26)
                    ? new Notification.Builder(this, CHANNEL_ID)
                    : new Notification.Builder(this);

            Notification notif = nb.setContentTitle("BlueNet Mesh #" + nodeId)
                    .setContentText(text)
                    .setSmallIcon(R.drawable.favicon)
                    .setContentIntent(pi)
                    .setOngoing(true)
                    .build();

            if (Build.VERSION.SDK_INT >= 29) {
                startForeground(NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE);
            } else {
                startForeground(NOTIF_ID, notif);
            }
        } catch (Exception e) {
            recordError("FGS", e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private void initIdentity() {
        File idFile = new File(siteRoot, "node_id.txt");
        try {
            if (idFile.exists()) {
                String saved = MeshPolicy.normalizeNodeId(
                        new String(readBytes(new FileInputStream(idFile)), StandardCharsets.UTF_8));
                if (saved.length() == MeshPolicy.NODE_ID_HEX_LENGTH && MeshPolicy.isValidNodeId(saved)) {
                    nodeId = saved;
                    return;
                }
            }
        } catch (Exception ignored) {}
        nodeId = MeshPolicy.createNodeId(secureRandom);
        File tmp = new File(siteRoot, "node_id.txt.tmp");
        try (FileOutputStream fos = new FileOutputStream(tmp)) {
            fos.write(nodeId.getBytes(StandardCharsets.UTF_8));
            fos.getFD().sync();
        } catch (IOException ignored) {}
        if (!replaceFileAtomically(tmp, idFile)) {
            tmp.delete();
            try (FileOutputStream fos = new FileOutputStream(idFile)) {
                fos.write(nodeId.getBytes(StandardCharsets.UTF_8));
            } catch (IOException ignored) {}
        }
    }

    // A dirty flag keeps the watchdog from hashing the database and media inventory every scan tick.
    private int computeStateFingerprint() {
        if (!stateFingerprintDirty) return cachedStateFingerprint;
        synchronized (fingerprintLock) {
            if (!stateFingerprintDirty) return cachedStateFingerprint;
            long calculationVersion = stateMutationVersion.get();
            CRC32 crc = new CRC32();
            String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
            for (String c : cols) {
                String keyField = c.equals("users") ? "u" : "id";
                String canonical = mergeCollectionJson("[]", readDbRaw(c), keyField);
                crc.update((c + "\n").getBytes(StandardCharsets.UTF_8));
                crc.update(canonical.getBytes(StandardCharsets.UTF_8));
            }
            for (String relativePath : getReferencedAssetPaths()) {
                String[] parts = relativePath.split("/", 2);
                if (parts.length != 2) continue;
                File f = new File(new File(siteRoot, parts[0]), parts[1]);
                if (f.isFile() && f.length() > 0) {
                    long fileCrc = getFileCrc32(f, relativePath);
                    String marker = relativePath + ":" + f.length() + ":" + Long.toHexString(fileCrc) + "\n";
                    crc.update(marker.getBytes(StandardCharsets.UTF_8));
                }
            }
            cachedStateFingerprint = (int) crc.getValue();
            stateFingerprintDirty = false;
            if (stateMutationVersion.get() != calculationVersion) {
                // Something changed while we were hashing. Keep the cache dirty so
                // the next coordinator/watchdog pass rebuilds from the new snapshot.
                stateFingerprintDirty = true;
            }
            return cachedStateFingerprint;
        }
    }

    private synchronized void stopBluetoothMesh() {
        meshRunning = false;
        isAdvertising = false;
        advState = "Stopped";
        pauseBleScan();
        scanState = "Stopped";
        try {
            if (advertiser != null && hasBlePermissions()) {
                advertiser.stopAdvertising(advCallback);
            }
        } catch (Exception ignored) {}
        Thread acceptThread = l2capAcceptThread;
        l2capAcceptThread = null;
        if (acceptThread != null) acceptThread.interrupt();
        BluetoothServerSocket oldL2capServer = l2capServer;
        l2capServer = null;
        try {
            if (oldL2capServer != null) oldL2capServer.close();
        } catch (Exception ignored) {}
        try {
            if (gattServer != null && hasBlePermissions()) {
                gattServer.close();
                gattServer = null;
            }
        } catch (Exception ignored) {}
        myL2capPsm = 0;
        lastAdvertisedPsm = -1;
    }

    private synchronized void startBluetoothMesh() {
        if (meshRunning) return;
        if (!hasBlePermissions()) {
            syncStatus = "Grant BLE Access";
            return;
        }
        if (!isLocationReadyForBle()) {
            syncStatus = "Turn On Location";
            return;
        }
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) {
            recordError("BT", "BluetoothManager unavailable");
            return;
        }
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            syncStatus = "Turn On Bluetooth";
            return;
        }

        promoteToForeground("Offline BLE mesh active • Node #" + nodeId);

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();
        if (scanner == null) recordError("BLE_SCAN", "BluetoothLeScanner is null on this device");
        if (advertiser == null) recordError("BLE_ADV", "BluetoothLeAdvertiser is null (peripheral mode unsupported)");

        try {
            // 1. High-speed BLE 5.0 L2CAP CoC Server (Android 10+ / API 29+)
            myL2capPsm = 0;
            if (Build.VERSION.SDK_INT >= 29) {
                try {
                    l2capServer = adapter.listenUsingInsecureL2capChannel();
                    myL2capPsm = l2capServer.getPsm();
                    logEvent("L2CAP", "Server listening on PSM " + myL2capPsm);
                } catch (Throwable t) {
                    myL2capPsm = 0;
                    logEvent("L2CAP", "Unavailable (" + t.getMessage() + "), using GATT mode");
                }
            }

            // 2. Universal BLE GATT Server Fallback
            gattServer = bm.openGattServer(this, new BluetoothGattServerCallback() {
                @Override
                public void onConnectionStateChange(BluetoothDevice device, int status, int newState) {
                    if (newState == BluetoothProfile.STATE_CONNECTED) {
                        logEvent("GATT_SRV", "Incoming GATT client connected (" + device.getAddress() + ")");
                    } else if (newState == BluetoothProfile.STATE_DISCONNECTED) {
                        logEvent("GATT_SRV", "Incoming GATT client disconnected (" + device.getAddress() + ", status=" + status + ")");
                    }
                }

                @Override
                public void onMtuChanged(BluetoothDevice d, int mtu) {
                    peerMtu.put(d.getAddress(), mtu);
                }

                @Override
                public void onNotificationSent(BluetoothDevice device, int status) {
                    Semaphore ack = notifyAckByDevice.get(device.getAddress());
                    if (ack != null) ack.release();
                }

                @Override
                public void onCharacteristicWriteRequest(BluetoothDevice dev, int reqId, BluetoothGattCharacteristic ch,
                                                         boolean prep, boolean respNeeded, int off, byte[] val) {
                    try {
                        if (prep || off != 0 || val == null || val.length < 12 || val.length > 512) {
                            if (respNeeded) gattServer.sendResponse(dev, reqId,
                                    BluetoothGatt.GATT_INVALID_ATTRIBUTE_LENGTH, 0, null);
                            return;
                        }
                        if (respNeeded) gattServer.sendResponse(dev, reqId, BluetoothGatt.GATT_SUCCESS, 0, null);
                    } catch (SecurityException ignored) { return; }
                    ByteBuffer b = ByteBuffer.wrap(val).order(ByteOrder.LITTLE_ENDIAN);
                    int id = b.getInt(0), idx = b.getInt(4), total = b.getInt(8);
                    String assemblyKey = dev.getAddress() + ":" + id;
                    if (id <= 0 || idx < 0 || total <= 0 || total > MAX_GATT_REQUEST_PARTS || idx >= total) {
                        rxMap.remove(assemblyKey);
                        return;
                    }
                    if (!rxMap.containsKey(assemblyKey) && rxMap.size() >= MAX_GATT_INFLIGHT_REQUESTS) return;
                    Assembly a = rxMap.computeIfAbsent(assemblyKey, k -> new Assembly());
                    if (a.total != -1 && a.total != total) {
                        rxMap.remove(assemblyKey);
                        return;
                    }
                    a.total = total;
                    a.updated = System.currentTimeMillis();
                    byte[] chunk = Arrays.copyOfRange(val, 12, val.length);
                    byte[] previous = a.parts.put(idx, chunk);
                    if (previous != null) a.bytesReceived -= previous.length;
                    a.bytesReceived += chunk.length;
                    if (a.bytesReceived > MAX_GATT_REQUEST_BYTES) {
                        rxMap.remove(assemblyKey);
                        return;
                    }
                    if (a.parts.size() == a.total) {
                        rxMap.remove(assemblyKey);
                        ByteArrayOutputStream full = new ByteArrayOutputStream();
                        for (int i = 0; i < a.total; i++) {
                            byte[] part = a.parts.get(i);
                            if (part != null) full.write(part, 0, part.length);
                        }
                        byte[] completedRequest = full.toByteArray();
                        try {
                            gattRequestExecutor.execute(() -> handleGattRequest(dev, id, completedRequest));
                        } catch (RejectedExecutionException busy) {
                            logEvent("GATT_SRV", "Request queue full; rejecting client request");
                        }
                    }
                }
            });

            BluetoothGattService svc = new BluetoothGattService(SERVICE_UUID, BluetoothGattService.SERVICE_TYPE_PRIMARY);
            BluetoothGattCharacteristic reqCh = new BluetoothGattCharacteristic(REQ_UUID,
                    BluetoothGattCharacteristic.PROPERTY_WRITE | BluetoothGattCharacteristic.PROPERTY_WRITE_NO_RESPONSE,
                    BluetoothGattCharacteristic.PERMISSION_WRITE);
            respChar = new BluetoothGattCharacteristic(RESP_UUID,
                    BluetoothGattCharacteristic.PROPERTY_READ | BluetoothGattCharacteristic.PROPERTY_NOTIFY,
                    BluetoothGattCharacteristic.PERMISSION_READ);
            respChar.addDescriptor(new BluetoothGattDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"),
                    BluetoothGattDescriptor.PERMISSION_WRITE | BluetoothGattDescriptor.PERMISSION_READ));
            svc.addCharacteristic(reqCh);
            svc.addCharacteristic(respChar);
            if (gattServer != null) {
                gattServer.addService(svc);
                logEvent("GATT", "GATT fallback server registered");
            }

            // 3. BLE Scanner (hardware service-data filter with a software-filter fallback for OEM compatibility)
            activeScanCallback = new ScanCallback() {
                @Override
                public void onScanResult(int cbType, ScanResult res) {
                    totalBlePackets.incrementAndGet();
                    ScanRecord rec = res.getScanRecord();
                    if (rec == null) return;
                    byte[] d = rec.getServiceData(new ParcelUuid(SERVICE_UUID));
                    // ServiceData layout (14 bytes): 'B','N'(2) + originId(6) + stateHash(4) + l2capPsm(2)
                    if (d == null || d.length < 14 || d[0] != 0x42 || d[1] != 0x4E) return;
                    blueNetBeacons.incrementAndGet();

                    String originId = new String(d, 2, 6, StandardCharsets.US_ASCII);
                    byte[] ext = rec.getServiceData(new ParcelUuid(EXT_ID_UUID));
                    if (ext != null && ext.length >= 6) {
                        originId += new String(ext, 0, 6, StandardCharsets.US_ASCII);
                    }
                    originId = MeshPolicy.normalizeNodeId(originId);
                    if (!MeshPolicy.isValidNodeId(originId) || originId.equals(nodeId)) return;

                    ByteBuffer bb = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN);
                    int remoteHash = bb.getInt(8);
                    int remotePsm = bb.getShort(12) & 0xFFFF;
                    long seenAt = System.currentTimeMillis();
                    PeerNode p = peers.get(originId);
                    boolean isNew = p == null;
                    if (isNew) {
                        if (peers.size() >= MAX_TRACKED_PEERS) {
                            Map.Entry<String, PeerNode> oldest = null;
                            for (Map.Entry<String, PeerNode> entry : peers.entrySet()) {
                                PeerNode candidate = entry.getValue();
                                if (candidate.inFlight.get()) continue;
                                if (oldest == null || candidate.lastSeenMs < oldest.getValue().lastSeenMs) oldest = entry;
                            }
                            if (oldest != null) peers.remove(oldest.getKey(), oldest.getValue());
                            if (peers.size() >= MAX_TRACKED_PEERS) return;
                        }
                        PeerNode fresh = new PeerNode();
                        fresh.nodeId = originId;
                        fresh.firstSeenMs = seenAt;
                        fresh.lastStateChangeMs = seenAt;
                        PeerNode previous = peers.putIfAbsent(originId, fresh);
                        p = previous == null ? fresh : previous;
                    }
                    int prevPsm = p.l2capPsm;
                    int previousHash = p.stateHash;
                    p.nodeId = originId;
                    p.device = res.getDevice();
                    p.stateHash = remoteHash;
                    p.l2capPsm = remotePsm;
                    p.rssi = res.getRssi();
                    p.lastSeenMs = seenAt;
                    if (isNew || previousHash != remoteHash || prevPsm != remotePsm) p.lastStateChangeMs = seenAt;
                    if (isNew) {
                        logEvent("MESH", "Discovered Peer #" + originId + " (RSSI " + p.rssi + "dBm, PSM=" + remotePsm + ", Hash=" + Integer.toHexString(remoteHash) + ")");
                    } else if (prevPsm != remotePsm) {
                        logEvent("MESH", "Peer #" + originId + " updated PSM " + prevPsm + " -> " + remotePsm);
                    }
                    // Beacon handling stays O(1): database/asset scans run only in the coordinator.
                    if (isNew || previousHash != remoteHash || prevPsm != remotePsm) triggerInstantSync(false);
                }

                @Override
                public void onScanFailed(int errorCode) {
                    isScanning = false;
                    String reason = explainScanError(errorCode);
                    scanState = "Failed (" + reason + ")";
                    recordError("BLE_SCAN", reason + " (code " + errorCode + ")");
                }
            };

            meshRunning = true;
            startL2capAcceptLoop();
            updateBeaconAdvertisement(computeStateFingerprint(), true);
            startBleScan();
            syncStatus = "Scanning Mesh...";
        } catch (SecurityException se) {
            stopBluetoothMesh();
            recordError("PERM", "SecurityException: " + se.getMessage());
            syncStatus = "Grant BLE Access";
        } catch (Exception e) {
            stopBluetoothMesh();
            recordError("BLE_START", e.getClass().getSimpleName() + ": " + e.getMessage());
            syncStatus = "Bluetooth unavailable";
        }
    }

    private void startL2capAcceptLoop() {
        final BluetoothServerSocket server = l2capServer;
        if (server == null || !meshRunning || !serviceRunning) return;
        Thread previous = l2capAcceptThread;
        if (previous != null && previous.isAlive()) return;

        Thread acceptThread = new Thread(() -> {
            while (serviceRunning && meshRunning && l2capServer == server) {
                try {
                    BluetoothSocket client = server.accept();
                    if (!serviceRunning || !meshRunning) {
                        try { client.close(); } catch (IOException ignored) {}
                        break;
                    }
                    logEvent("L2CAP", "Incoming peer socket accepted");
                    try {
                        inboundL2capExecutor.execute(() -> handleL2capSession(client));
                    } catch (RejectedExecutionException busy) {
                        logEvent("L2CAP", "Inbound queue busy; rejecting connection");
                        try { client.close(); } catch (IOException ignored) {}
                    }
                } catch (Exception e) {
                    if (serviceRunning && meshRunning && l2capServer == server) {
                        logEvent("L2CAP", "Accept stopped: " + e.getMessage());
                    }
                    break;
                }
            }
        }, "BlueNet-L2CAP-Acceptor");
        acceptThread.setDaemon(true);
        l2capAcceptThread = acceptThread;
        acceptThread.start();
    }

    // Only restarts BLE advertising when payload (stateHash/PSM) actually changes—prevents unnecessary BLE MAC (RPA) rotation
    private void updateBeaconAdvertisement(int stateHash, boolean forceRestart) {
        if (advertiser == null || !hasBlePermissions()) return;
        long now = System.currentTimeMillis();
        boolean payloadChanged = stateHash != lastAdvertisedHash || myL2capPsm != lastAdvertisedPsm;
        long age = now - lastBeaconRestartMs;
        if (!forceRestart && isAdvertising && payloadChanged && age < 400L) {
            if (beaconRestartQueued.compareAndSet(false, true)) {
                try {
                    socketWatchdog.schedule(() -> {
                        beaconRestartQueued.set(false);
                        if (serviceRunning && meshRunning) {
                            updateBeaconAdvertisement(computeStateFingerprint(), true);
                        }
                    }, Math.max(80L, 400L - age), TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException ignored) {
                    beaconRestartQueued.set(false);
                }
            }
            return;
        }
        advLock.lock();
        try {
            if (!forceRestart && isAdvertising && stateHash == lastAdvertisedHash && myL2capPsm == lastAdvertisedPsm) {
                return;
            }

            byte[] idBytes = nodeId.getBytes(StandardCharsets.UTF_8);
            if (idBytes.length < 6) return;

            ByteBuffer buf = ByteBuffer.allocate(14).order(ByteOrder.LITTLE_ENDIAN);
            buf.put((byte) 0x42)
               .put((byte) 0x4E)
               .put(idBytes, 0, 6)
               .putInt(stateHash)
               .putShort((short) myL2capPsm);

            try {
                advertiser.stopAdvertising(advCallback);
                Thread.sleep(60);
            } catch (Exception ignored) {}

            AdvertiseSettings as = new AdvertiseSettings.Builder()
                    .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                    .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                    .setConnectable(true)
                    .build();

            // 31-byte legacy advertising payload: 3B Flags + 18B base ServiceData + 10B extended-ID ServiceData
            byte[] fullIdBytes = nodeId.getBytes(StandardCharsets.US_ASCII);
            byte[] extendedId = Arrays.copyOfRange(fullIdBytes, 6, 12);
            AdvertiseData ad = new AdvertiseData.Builder()
                    .setIncludeDeviceName(false)
                    .setIncludeTxPowerLevel(false)
                    .addServiceData(new ParcelUuid(SERVICE_UUID), buf.array())
                    .addServiceData(new ParcelUuid(EXT_ID_UUID), extendedId)
                    .build();

            lastAdvertisedHash = stateHash;
            lastAdvertisedPsm = myL2capPsm;
            lastBeaconRestartMs = System.currentTimeMillis();
            advertiser.startAdvertising(as, ad, advCallback);
        } catch (Exception e) {
            recordError("BLE_ADV", String.valueOf(e.getMessage()));
        } finally {
            advLock.unlock();
        }
    }

    private void startBleScan() {
        if (scanner == null || activeScanCallback == null || !hasBlePermissions()) return;
        scanLock.lock();
        try {
            if (isScanning) return;
            ScanSettings ss = new ScanSettings.Builder()
                    .setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY)
                    .build();
            try {
                List<ScanFilter> filters = Collections.singletonList(
                        new ScanFilter.Builder().setServiceData(new ParcelUuid(SERVICE_UUID),
                                new byte[]{0x42, 0x4E}, new byte[]{(byte) 0xFF, (byte) 0xFF}).build());
                scanner.startScan(filters, ss, activeScanCallback);
                scanState = "Scanning (Filtered)";
            } catch (Exception filterFailure) {
                // A few vendor BLE stacks reject hardware service-UUID filters; retain a safe fallback.
                logEvent("BLE_SCAN", "Filtered scan unavailable; using software filter");
                scanner.startScan(null, ss, activeScanCallback);
                scanState = "Scanning (Fallback)";
            }
            isScanning = true;
            if (lastError.startsWith("BLE_SCAN:")) lastError = "";
        } catch (Exception e) {
            isScanning = false;
            scanState = "Error";
            recordError("BLE_SCAN", String.valueOf(e.getMessage()));
        } finally {
            scanLock.unlock();
        }
    }

    private void pauseBleScan() {
        if (scanner == null || activeScanCallback == null || !hasBlePermissions()) return;
        scanLock.lock();
        try {
            if (!isScanning) return;
            scanner.stopScan(activeScanCallback);
            isScanning = false;
            scanState = "Paused (Transferring)";
        } catch (Exception ignored) {
            isScanning = false;
        } finally {
            scanLock.unlock();
        }
    }

    // --- Bounded inbound L2CAP session. A peer may own only one active session at a time. ---
    private void handleL2capSession(BluetoothSocket sock) {
        PeerNode sessionPeer = null;
        String remoteNodeId = null;
        boolean sawSyncCommand = false;
        boolean sawVideoCommand = false;
        boolean completed = false;
        boolean transferFailed = false;
        int pushedDeltaBatches = 0;
        long pushedDeltaBytes = 0L;
        boolean ownsPeerSlot = false;
        boolean meshSessionStarted = false;
        boolean globalSlot = false;
        boolean videoSlot = false;
        Map<String, AssetInfo> remoteManifest = Collections.emptyMap();
        JSONObject remoteBundleRoot = null;
        int syncProtocol = 1;
        liveL2capSockets.add(sock);
        try (BluetoothSocket socket = sock;
             IdleSocketGuard guard = new IdleSocketGuard(socket, 20000L, "L2CAP_SRV")) {
            DataInputStream dis = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            while (serviceRunning && meshRunning) {
                int command;
                try {
                    command = dis.readUnsignedByte();
                    guard.touch();
                } catch (EOFException eof) {
                    break;
                }

                if (command == 8) { // v5 chunked/resumable video lane with fair peer rotation.
                    handleIncomingVideoSession(dis, dos, guard, true);
                    break;
                } else if (command == 7) { // v4 full-file resumable compatibility lane.
                    handleIncomingVideoSession(dis, dos, guard, false);
                    break;
                } else if (command == 6) { // v3 compatibility lane for older BlueNet installs.
                    remoteNodeId = MeshPolicy.normalizeNodeId(dis.readUTF());
                    if (!MeshPolicy.isValidNodeId(remoteNodeId) || remoteNodeId.equals(nodeId)) {
                        dos.writeInt(-2);
                        dos.flush();
                        transferFailed = true;
                        break;
                    }
                    sessionPeer = peers.get(remoteNodeId);
                    if (sessionPeer == null) {
                        if (peers.size() >= MAX_TRACKED_PEERS) {
                            dos.writeInt(-2);
                            dos.flush();
                            break;
                        }
                        PeerNode created = new PeerNode();
                        created.nodeId = remoteNodeId;
                        PeerNode previous = peers.putIfAbsent(remoteNodeId, created);
                        sessionPeer = previous == null ? created : previous;
                    }
                    ownsPeerSlot = sessionPeer.inFlight.compareAndSet(false, true);
                    if (!ownsPeerSlot) {
                        dos.writeInt(-2);
                        dos.flush();
                        break;
                    }
                    videoSlot = videoConnectionGate.tryAcquire(1200L, TimeUnit.MILLISECONDS);
                    if (!videoSlot) {
                        dos.writeInt(-2);
                        dos.flush();
                        break;
                    }
                    globalSlot = meshConnectionGate.tryAcquire(1200L, TimeUnit.MILLISECONDS);
                    if (!globalSlot) {
                        dos.writeInt(-2);
                        dos.flush();
                        break;
                    }
                    sessionPeer.incomingSyncInProgress = true;
                    sessionPeer.lastInboundAttemptMs = System.currentTimeMillis();
                    sessionPeer.lastResult = "Receiving video";
                    beginMeshSession();
                    activeInboundSyncs.incrementAndGet();
                    meshSessionStarted = true;
                    sawVideoCommand = true;
                    guard.setTimeout(VIDEO_SOCKET_IDLE_TIMEOUT_MS);
                    dos.writeInt(0);
                    dos.flush();

                    int downloadCount = dis.readInt();
                    if (downloadCount < 0 || downloadCount > MAX_COMPAT_VIDEO_FILES_PER_SESSION) { transferFailed = true; break; }
                    List<String> requestedDownloads = new ArrayList<>(downloadCount);
                    for (int i = 0; i < downloadCount; i++) {
                        String path = dis.readUTF();
                        if (!isSafeRelativeAssetPath(path) || !isDeferredVideoAssetPath(path)) { transferFailed = true; break; }
                        requestedDownloads.add(path);
                    }
                    if (transferFailed) break;
                    int uploadCount = dis.readInt();
                    if (uploadCount < 0 || uploadCount > MAX_COMPAT_VIDEO_FILES_PER_SESSION) { transferFailed = true; break; }
                    List<AssetInfo> requestedUploads = new ArrayList<>(uploadCount);
                    long declaredUploadBytes = 0L;
                    for (int i = 0; i < uploadCount; i++) {
                        String folder = dis.readUTF();
                        String name = safeAssetName(dis.readUTF());
                        long length = dis.readLong();
                        long crc = dis.readLong();
                        String path = folder + "/" + name;
                        declaredUploadBytes += Math.max(0L, length);
                        if (!"media".equals(folder) || name == null || !isVideoAssetName(name)
                                || length <= 0L || length > MAX_HTTP_UPLOAD_BYTES || crc < 0L
                                || declaredUploadBytes > MAX_VIDEO_BYTES_PER_SESSION) {
                            transferFailed = true;
                            break;
                        }
                        requestedUploads.add(new AssetInfo(path, length, crc));
                    }
                    if (transferFailed) break;

                    boolean mediaOk = true;
                    for (String path : requestedDownloads) {
                        String[] parts = path.split("/", 2);
                        File source = new File(new File(siteRoot, parts[0]), parts[1]);
                        if (!source.isFile() || source.length() <= 0L || source.length() > MAX_HTTP_UPLOAD_BYTES) {
                            dos.writeLong(-1L);
                            dos.flush();
                            // v3 clients wrote a false ACK for this sentinel; v4 clients
                            // use command 7 and never send a byte when no payload follows.
                            if (sessionPeer.protocolVersion < 4) {
                                try { dis.readBoolean(); guard.touch(); } catch (IOException ignored) {}
                            }
                            mediaOk = false;
                            continue;
                        }
                        long length = source.length();
                        long crc = getFileCrc32(source, path);
                        if (crc < 0L) {
                            dos.writeLong(-1L);
                            dos.flush();
                            mediaOk = false;
                            continue;
                        }
                        dos.writeLong(length);
                        dos.writeLong(crc);
                        dos.flush();
                        String videoKey = beginVideoTransfer(parts[0], parts[1], length);
                        try (InputStream input = new BufferedInputStream(new FileInputStream(source), VIDEO_IO_BUFFER_BYTES)) {
                            byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                            long sent = 0L;
                            int n;
                            while ((n = input.read(buffer)) != -1) {
                                dos.write(buffer, 0, n);
                                sent += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, sent);
                            }
                            dos.flush();
                            if (!dis.readBoolean()) mediaOk = false;
                        } finally {
                            finishVideoTransfer(videoKey);
                        }
                    }

                    for (AssetInfo upload : requestedUploads) {
                        String[] parts = upload.path.split("/", 2);
                        File dir = new File(siteRoot, parts[0]);
                        if (!dir.exists() && !dir.mkdirs()) {
                            skipFully(dis, upload.length, guard);
                            dos.writeBoolean(false);
                            dos.flush();
                            mediaOk = false;
                            continue;
                        }
                        File dest = new File(dir, parts[1]);
                        File tmp = new File(dir, parts[1] + ".video.part." + nodeId + "." + transferSequence.incrementAndGet());
                        ReentrantLock lock = assetLock(upload.path);
                        lock.lock();
                        String videoKey = beginVideoTransfer(parts[0], parts[1], upload.length);
                        boolean saved = false;
                        try {
                            try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tmp), VIDEO_IO_BUFFER_BYTES)) {
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                long remaining = upload.length;
                                long received = 0L;
                                while (remaining > 0L) {
                                    int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                    if (n < 0) break;
                                    output.write(buffer, 0, n);
                                    remaining -= n;
                                    received += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, received);
                                }
                                output.flush();
                            }
                            if (tmp.isFile() && tmp.length() == upload.length
                                    && computeFileCrc32(tmp) == upload.crc32
                                    && replaceFileAtomically(tmp, dest)) {
                                saved = true;
                                fileDigestCache.remove(upload.path);
                                markStateDirty();
                                logEvent("VIDEO", "Received " + upload.path + " (" + upload.length + "B)");
                            }
                        } finally {
                            finishVideoTransfer(videoKey);
                            if (!saved) tmp.delete();
                            lock.unlock();
                        }
                        dos.writeBoolean(saved);
                        dos.flush();
                        if (!saved) mediaOk = false;
                    }
                    dos.writeBoolean(mediaOk);
                    dos.flush();
                    if (mediaOk) {
                        sessionPeer.lastResult = "Video transfer complete";
                        updateBeaconAdvertisement(computeStateFingerprint(), false);
                        triggerInstantSync(false);
                        logEvent("VIDEO", "Video exchange completed with Peer #" + remoteNodeId);
                    } else {
                        sessionPeer.lastResult = "Video transfer incomplete";
                        transferFailed = true;
                    }
                    break;
                } else if (command == 1) { // Exchange canonical database + asset manifests.
                    if (sawSyncCommand) { transferFailed = true; break; }
                    remoteNodeId = MeshPolicy.normalizeNodeId(dis.readUTF());
                    if (!MeshPolicy.isValidNodeId(remoteNodeId) || remoteNodeId.equals(nodeId)) {
                        transferFailed = true;
                        break;
                    }
                    sessionPeer = peers.get(remoteNodeId);
                    if (sessionPeer == null) {
                        if (peers.size() >= MAX_TRACKED_PEERS) {
                            logEvent("L2CAP_SRV", "Peer table full; returning BUSY to Peer #" + remoteNodeId);
                            dos.writeInt(-2);
                            dos.flush();
                            transferFailed = true;
                            break;
                        }
                        PeerNode created = new PeerNode();
                        created.nodeId = remoteNodeId;
                        PeerNode previous = peers.putIfAbsent(remoteNodeId, created);
                        sessionPeer = previous == null ? created : previous;
                    }
                    long inboundAt = System.currentTimeMillis();
                    sessionPeer.lastInboundAttemptMs = inboundAt;
                    sessionPeer.lastSeenMs = inboundAt;

                    ownsPeerSlot = sessionPeer.inFlight.compareAndSet(false, true);
                    if (!ownsPeerSlot && MeshPolicy.shouldYieldToInbound(nodeId, remoteNodeId)) {
                        // The lower-ID peer is the elected initiator. If our higher-ID
                        // node accidentally dialed at the same time, cancel that socket
                        // and let the preferred inbound session take ownership.
                        BluetoothSocket competingOutbound = sessionPeer.outboundSocket;
                        if (competingOutbound != null) {
                            logEvent("L2CAP_SRV", "Yielding outbound session to preferred Peer #" + remoteNodeId);
                            try { competingOutbound.close(); } catch (Exception ignored) {}
                            long deadline = System.currentTimeMillis() + 3000L;
                            while (System.currentTimeMillis() < deadline && serviceRunning) {
                                if (sessionPeer.inFlight.compareAndSet(false, true)) {
                                    ownsPeerSlot = true;
                                    break;
                                }
                                try { Thread.sleep(20L); } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    break;
                                }
                            }
                        }
                    }
                    if (!ownsPeerSlot) {
                        logEvent("L2CAP_SRV", "Peer #" + remoteNodeId + " already has an active session; returning BUSY");
                        dos.writeInt(-2); // Protocol response: peer busy; client must back off, not switch to GATT.
                        dos.flush();
                        transferFailed = true;
                        break;
                    }

                    globalSlot = meshConnectionGate.tryAcquire(1200L, TimeUnit.MILLISECONDS);
                    if (!globalSlot) {
                        logEvent("L2CAP_SRV", "Mesh connection limit reached for Peer #" + remoteNodeId + "; returning BUSY");
                        dos.writeInt(-2);
                        dos.flush();
                        transferFailed = true;
                        break;
                    }

                    sessionPeer.incomingSyncInProgress = true;
                    sessionPeer.lastAttemptMs = inboundAt;
                    sessionPeer.lastResult = "Syncing (Server)";
                    beginMeshSession();
                    activeInboundSyncs.incrementAndGet();
                    meshSessionStarted = true;
                    sawSyncCommand = true;

                    int bundleLength = dis.readInt();
                    if (bundleLength <= 0 || bundleLength > MAX_MESH_BUNDLE_BYTES) {
                        transferFailed = true;
                        break;
                    }
                    byte[] incoming = new byte[bundleLength];
                    dis.readFully(incoming);
                    guard.touch();
                    JSONObject remoteRoot = new JSONObject(new String(incoming, StandardCharsets.UTF_8));
                    remoteBundleRoot = remoteRoot;
                    remoteManifest = parseAssetManifest(remoteRoot);
                    syncProtocol = remoteRoot.optInt("_protocol", 1);
                    sessionPeer.protocolVersion = syncProtocol;
                    if (syncProtocol >= 2) {
                        // Exchange a compact record manifest and only send records the peer lacks/is behind on.
                        SyncPlan plan = buildMeshSyncPlan(remoteRoot);
                        byte[] control = plan.controlBundle.getBytes(StandardCharsets.UTF_8);
                        dos.writeInt(control.length);
                        dos.write(control);
                        dos.writeInt(plan.deltaBatches.size());
                        for (String batch : plan.deltaBatches) {
                            byte[] delta = batch.getBytes(StandardCharsets.UTF_8);
                            dos.writeInt(delta.length);
                            dos.write(delta);
                        }
                        dos.flush();
                        guard.touch();
                        logEvent("L2CAP_SRV", "Delta plan with Peer #" + remoteNodeId + " (" + bundleLength + "B manifest, " + plan.deltaBatches.size() + " record batch(es))");
                    } else {
                        // Backward-compatible full-bundle mode for existing BlueNet installs.
                        if (!mergeMeshBundle(remoteRoot.toString())) { transferFailed = true; break; }
                        byte[] outgoing = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
                        if (outgoing.length <= 0 || outgoing.length > MAX_MESH_BUNDLE_BYTES) {
                            transferFailed = true;
                            break;
                        }
                        List<String> neededFromClient = getMissingAssetPaths(remoteRoot);
                        dos.writeInt(outgoing.length);
                        dos.write(outgoing);
                        dos.writeInt(Math.min(neededFromClient.size(), MAX_SYNC_ASSETS));
                        for (int i = 0; i < neededFromClient.size() && i < MAX_SYNC_ASSETS; i++) {
                            dos.writeUTF(neededFromClient.get(i));
                        }
                        dos.flush();
                        guard.touch();
                        logEvent("L2CAP_SRV", "Merged legacy DB with Peer #" + remoteNodeId + " (" + bundleLength + "B rx, " + outgoing.length + "B tx)");
                    }
                } else if (command == 4) { // Client pushes a bounded batch of missing/updated records.
                    if (!sawSyncCommand || syncProtocol < 2) { transferFailed = true; break; }
                    int pushLength = dis.readInt();
                    pushedDeltaBatches++;
                    pushedDeltaBytes += Math.max(0, pushLength);
                    if (pushLength <= 0 || pushLength > MAX_SYNC_DELTA_BATCH_BYTES
                            || pushedDeltaBatches > MAX_SYNC_DELTA_BATCHES
                            || pushedDeltaBytes > MAX_SYNC_DELTA_TOTAL_BYTES) {
                        transferFailed = true;
                        break;
                    }
                    byte[] pushBytes = new byte[pushLength];
                    dis.readFully(pushBytes);
                    JSONObject pushRoot = new JSONObject(new String(pushBytes, StandardCharsets.UTF_8));
                    if (!remoteNodeId.equals(MeshPolicy.normalizeNodeId(pushRoot.optString("_originNodeId", "")))) {
                        transferFailed = true;
                        break;
                    }
                    if (!mergeMeshBundle(pushRoot.toString())) { transferFailed = true; break; }
                    guard.touch();
                } else if (command == 5) { // Finish record exchange and tell client which media assets to send.
                    if (!sawSyncCommand || syncProtocol < 2 || remoteBundleRoot == null) { transferFailed = true; break; }
                    List<String> neededFromClient = getMissingAssetPaths(remoteBundleRoot);
                    if (syncProtocol >= 3) {
                        List<String> urgent = filterVideoPaths(neededFromClient, false);
                        List<String> deferredVideos = filterVideoPaths(neededFromClient, true);
                        dos.writeInt(Math.min(urgent.size(), MAX_SYNC_ASSETS));
                        for (int i = 0; i < urgent.size() && i < MAX_SYNC_ASSETS; i++) dos.writeUTF(urgent.get(i));
                        dos.writeInt(Math.min(deferredVideos.size(), MAX_SYNC_ASSETS));
                        for (int i = 0; i < deferredVideos.size() && i < MAX_SYNC_ASSETS; i++) dos.writeUTF(deferredVideos.get(i));
                    } else {
                        int count = Math.min(neededFromClient.size(), MAX_SYNC_ASSETS);
                        dos.writeInt(count);
                        for (int i = 0; i < count; i++) dos.writeUTF(neededFromClient.get(i));
                    }
                    dos.flush();
                    guard.touch();
                } else if (command == 2) { // Client asks this server for a file.
                    if (!sawSyncCommand) { transferFailed = true; break; }
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = safeAssetName(dis.readUTF());
                    guard.touch();
                    if (!isAllowedAssetFolder(folder) || name == null) {
                        dos.writeLong(-1L);
                        dos.flush();
                        continue;
                    }
                    String relativePath = folder + "/" + name;
                    ReentrantLock lock = assetLock(relativePath);
                    lock.lock();
                    String videoKey = null;
                    try {
                        File file = new File(new File(siteRoot, folder), name);
                        if (!file.isFile() || file.length() <= 0L || file.length() > MAX_HTTP_UPLOAD_BYTES) {
                            dos.writeLong(-1L);
                            dos.flush();
                            continue;
                        }
                        long total = file.length();
                        dos.writeLong(total);
                        dos.flush();
                        videoKey = beginVideoTransfer(folder, name, total);
                        try (InputStream input = new BufferedInputStream(new FileInputStream(file))) {
                            byte[] buffer = new byte[65536];
                            long sent = 0L;
                            int n;
                            while ((n = input.read(buffer)) != -1) {
                                dos.write(buffer, 0, n);
                                sent += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, sent);
                            }
                        }
                        dos.flush();
                        logEvent("L2CAP_SRV", "Sent " + relativePath + " (" + total + "B)");
                    } finally {
                        finishVideoTransfer(videoKey);
                        lock.unlock();
                    }
                } else if (command == 3) { // Client pushes a file this server requested.
                    if (!sawSyncCommand) { transferFailed = true; break; }
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = safeAssetName(dis.readUTF());
                    long totalLength = dis.readLong();
                    guard.touch();
                    if (!isAllowedAssetFolder(folder) || name == null || totalLength <= 0L || totalLength > MAX_HTTP_UPLOAD_BYTES) {
                        transferFailed = true;
                        break;
                    }
                    String relativePath = folder + "/" + name;
                    AssetInfo expected = remoteManifest.get(relativePath);
                    if (expected != null && expected.length != totalLength) {
                        transferFailed = true;
                        break;
                    }
                    File dir = new File(siteRoot, folder);
                    if (!dir.exists() && !dir.mkdirs()) { transferFailed = true; break; }
                    File dest = new File(dir, name);
                    File tmp = new File(dir, name + ".part." + nodeId + "." + transferSequence.incrementAndGet());
                    ReentrantLock lock = assetLock(relativePath);
                    lock.lock();
                    String videoKey = beginVideoTransfer(folder, name, totalLength);
                    boolean saved = false;
                    try {
                        try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tmp))) {
                            byte[] buffer = new byte[65536];
                            long remaining = totalLength;
                            long received = 0L;
                            while (remaining > 0L) {
                                int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                if (n < 0) break;
                                output.write(buffer, 0, n);
                                remaining -= n;
                                received += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, received);
                            }
                            output.flush();
                        }
                        if (tmp.isFile() && tmp.length() == totalLength
                                && (expected == null || computeFileCrc32(tmp) == expected.crc32)
                                && replaceFileAtomically(tmp, dest)) {
                            saved = true;
                            fileDigestCache.remove(relativePath);
                            markStateDirty();
                            logEvent("L2CAP_SRV", "Received " + relativePath + " (" + totalLength + "B)");
                        }
                    } finally {
                        finishVideoTransfer(videoKey);
                        if (!saved) tmp.delete();
                        lock.unlock();
                    }
                    dos.writeBoolean(saved);
                    dos.flush();
                    if (!saved) transferFailed = true;
                } else if (command == 9) { // Explicit end marker.
                    completed = sawSyncCommand && !transferFailed;
                    if (completed && !remoteManifest.isEmpty()) {
                        for (AssetInfo asset : remoteManifest.values()) {
                            // Protocol v3 acknowledges metadata and urgent media first.
                            // Full videos run on a separate low-priority L2CAP lane.
                            if (syncProtocol >= 3 && isDeferredVideoAssetPath(asset.path)) continue;
                            if (!assetMatches(asset)) { completed = false; break; }
                        }
                    }
                    // Let the client know whether the server actually reached convergence.
                    // This matters when a manifest is larger than one bounded asset batch.
                    dos.writeBoolean(completed);
                    dos.flush();
                    break;
                } else {
                    transferFailed = true;
                    break;
                }
            }
        } catch (Exception e) {
            transferFailed = true;
            recordError("L2CAP_SRV", e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
        } finally {
            liveL2capSockets.remove(sock);
            // Only the handler that successfully claimed this peer may mutate or
            // release its session state. A rejected duplicate must never clear the
            // active session's incomingSyncInProgress flag.
            if (sessionPeer != null && ownsPeerSlot) {
                sessionPeer.incomingSyncInProgress = false;
                if (completed && sawSyncCommand) {
                    long now = System.currentTimeMillis();
                    sessionPeer.lastSeenMs = now;
                    sessionPeer.lastAttemptMs = now;
                    sessionPeer.lastSuccessMs = now;
                    sessionPeer.retryAfterMs = 0L;
                    sessionPeer.consecutiveFailures = 0;
                    sessionPeer.stateHash = computeStateFingerprint();
                    sessionPeer.lastResult = "Synced (Server)";
                    lastSyncCompletedMs = now;
                    syncSuccessCount.incrementAndGet();
                    logEvent("L2CAP_SRV", "Completed sync with Peer #" + remoteNodeId);
                    updateBeaconAdvertisement(sessionPeer.stateHash, false);
                } else if (sawSyncCommand) {
                    syncFailCount.incrementAndGet();
                    markPeerSyncFailure(sessionPeer, "inbound L2CAP incomplete");
                    logEvent("L2CAP_SRV", "Incomplete sync with Peer #" + remoteNodeId);
                }
                sessionPeer.inFlight.set(false);
            }
            if (sawVideoCommand && sessionPeer != null && !transferFailed && serviceRunning) {
                sessionPeer.lastSeenMs = System.currentTimeMillis();
            }
            if (meshSessionStarted) {
                activeInboundSyncs.decrementAndGet();
                endMeshSession();
            }
            if (globalSlot) meshConnectionGate.release();
            if (videoSlot) videoConnectionGate.release();
            if (serviceRunning && sawSyncCommand) triggerInstantSync(false);
        }
    }

    private void handleIncomingVideoSession(DataInputStream dis, DataOutputStream dos, IdleSocketGuard guard, boolean chunked) {
        PeerNode peer = null;
        String remoteId = null;
        boolean ownsPeerSlot = false;
        boolean videoSlot = false;
        boolean globalSlot = false;
        boolean sessionStarted = false;
        boolean mediaOk = true;
        boolean sessionMediaComplete = true;
        try {
            remoteId = MeshPolicy.normalizeNodeId(dis.readUTF());
            if (!MeshPolicy.isValidNodeId(remoteId) || remoteId.equals(nodeId)) {
                dos.writeInt(-2);
                dos.flush();
                return;
            }
            peer = peers.get(remoteId);
            if (peer == null || peer.protocolVersion < (chunked ? 5 : 4)) {
                dos.writeInt(-2);
                dos.flush();
                return;
            }

            // Resolve a simultaneous outbound/inbound media connection using the same
            // node-ID election as metadata sync. The higher-ID phone yields to the lower.
            if (peer.inFlight.get() && peer.outboundVideoSession && remoteId.compareTo(nodeId) < 0) {
                BluetoothSocket competing = peer.outboundSocket;
                if (competing != null) {
                    logEvent("VIDEO_SRV", "Yielding outbound media session to Peer #" + remoteId);
                    try { competing.close(); } catch (Exception ignored) {}
                    long deadline = System.currentTimeMillis() + 2500L;
                    while (System.currentTimeMillis() < deadline && serviceRunning) {
                        if (peer.inFlight.compareAndSet(false, true)) {
                            ownsPeerSlot = true;
                            break;
                        }
                        try { Thread.sleep(20L); }
                        catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
            }
            if (!ownsPeerSlot) ownsPeerSlot = peer.inFlight.compareAndSet(false, true);
            if (!ownsPeerSlot) {
                dos.writeInt(-2);
                dos.flush();
                return;
            }

            videoSlot = videoConnectionGate.tryAcquire(1200L, TimeUnit.MILLISECONDS);
            if (!videoSlot) {
                dos.writeInt(-2);
                dos.flush();
                return;
            }
            globalSlot = meshConnectionGate.tryAcquire(1200L, TimeUnit.MILLISECONDS);
            if (!globalSlot) {
                dos.writeInt(-2);
                dos.flush();
                return;
            }

            peer.incomingSyncInProgress = true;
            peer.lastInboundAttemptMs = System.currentTimeMillis();
            peer.lastResult = "Receiving video (resumable)";
            beginMeshSession();
            activeInboundSyncs.incrementAndGet();
            sessionStarted = true;
            guard.setTimeout(VIDEO_SOCKET_IDLE_TIMEOUT_MS);
            dos.writeInt(0);
            dos.flush();

            int maxFiles = chunked ? MAX_VIDEO_FILES_PER_SESSION : MAX_COMPAT_VIDEO_FILES_PER_SESSION;
            int downloadCount = dis.readInt();
            if (downloadCount < 0 || downloadCount > maxFiles) throw new IOException("Invalid video download count");
            Map<String, AssetInfo> downloads = new LinkedHashMap<>();
            Map<String, Long> downloadOffsets = new HashMap<>();
            long plannedBytes = 0L;
            for (int i = 0; i < downloadCount; i++) {
                String path = dis.readUTF();
                long length = dis.readLong();
                long crc = dis.readLong();
                long offset = dis.readLong();
                if (!isSafeRelativeAssetPath(path) || !isDeferredVideoAssetPath(path)
                        || length <= 0L || length > MAX_HTTP_UPLOAD_BYTES || crc < 0L
                        || offset < 0L || offset > length || downloads.containsKey(path)) {
                    throw new IOException("Invalid resumable download request");
                }
                plannedBytes += length - offset;
                if (plannedBytes > MAX_VIDEO_BYTES_PER_SESSION) throw new IOException("Video batch exceeds byte limit");
                downloads.put(path, new AssetInfo(path, length, crc));
                downloadOffsets.put(path, offset);
            }

            int uploadCount = dis.readInt();
            if (uploadCount < 0 || uploadCount > maxFiles) throw new IOException("Invalid video upload count");
            List<AssetInfo> uploads = new ArrayList<>(uploadCount);
            Set<String> uploadPaths = new HashSet<>();
            for (int i = 0; i < uploadCount; i++) {
                String folder = dis.readUTF();
                String name = safeAssetName(dis.readUTF());
                long length = dis.readLong();
                long crc = dis.readLong();
                String path = folder + "/" + name;
                if (!"media".equals(folder) || name == null || !isVideoAssetName(name)
                        || length <= 0L || length > MAX_HTTP_UPLOAD_BYTES || crc < 0L
                        || !uploadPaths.add(path)) {
                    throw new IOException("Invalid resumable upload request");
                }
                plannedBytes += length;
                if (plannedBytes > MAX_VIDEO_BYTES_PER_SESSION) throw new IOException("Video batch exceeds byte limit");
                uploads.add(new AssetInfo(path, length, crc));
            }

            // Serve requested video downloads. Header includes the exact resume offset;
            // bytes before that point never cross the radio again.
            for (Map.Entry<String, AssetInfo> entry : downloads.entrySet()) {
                String path = entry.getKey();
                AssetInfo expected = entry.getValue();
                long offset = downloadOffsets.get(path);
                String[] parts = path.split("/", 2);
                File source = new File(new File(siteRoot, parts[0]), parts[1]);
                ReentrantLock lock = assetLock(path);
                lock.lock();
                String videoKey = null;
                try {
                    if (!source.isFile() || source.length() != expected.length
                            || getFileCrc32(source, path) != expected.crc32 || offset > source.length()) {
                        dos.writeLong(-1L);
                        dos.flush();
                        mediaOk = false;
                        continue;
                    }
                    long remainingForFile = expected.length - offset;
                    int chunkLength = chunked
                            ? (int) Math.min((long) VIDEO_CHUNK_BYTES, Math.max(0L, remainingForFile))
                            : (int) Math.max(0L, remainingForFile);
                    if (chunked && offset + chunkLength < expected.length) sessionMediaComplete = false;
                    dos.writeLong(expected.length);
                    dos.writeLong(expected.crc32);
                    dos.writeLong(offset);
                    if (chunked) dos.writeInt(chunkLength);
                    dos.flush();
                    videoKey = beginVideoTransfer(parts[0], parts[1], expected.length);
                    updateVideoTransfer(videoKey, offset);
                    try (RandomAccessFile input = new RandomAccessFile(source, "r")) {
                        input.seek(offset);
                        byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                        long remaining = chunkLength;
                        long sent = offset;
                        while (remaining > 0L) {
                            int n = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                            if (n < 0) throw new EOFException("Video source changed during resume send");
                            dos.write(buffer, 0, n);
                            remaining -= n;
                            sent += n;
                            guard.touch();
                            updateVideoTransfer(videoKey, sent);
                        }
                    }
                    dos.flush();
                    if (!dis.readBoolean()) mediaOk = false;
                } finally {
                    finishVideoTransfer(videoKey);
                    lock.unlock();
                }
            }

            // Receive videos requested by the remote peer. v5 accepts one bounded chunk
            // per session; incomplete but verified bytes stay in the shared partial file.
            for (AssetInfo upload : uploads) {
                String[] parts = upload.path.split("/", 2);
                File dir = new File(siteRoot, parts[0]);
                if (!dir.exists() && !dir.mkdirs()) {
                    dos.writeLong(-1L);
                    dos.flush();
                    mediaOk = false;
                    continue;
                }
                File dest = new File(dir, parts[1]);
                File part = videoPartFile(upload.path, remoteId, upload.length, upload.crc32);
                if (part == null) {
                    dos.writeLong(-1L);
                    dos.flush();
                    mediaOk = false;
                    continue;
                }
                ReentrantLock lock = assetLock(upload.path);
                lock.lock();
                String videoKey = null;
                boolean saved = assetMatches(upload);
                boolean accepted = saved;
                long offset = upload.length;
                try {
                    if (!saved) {
                        offset = videoPartOffset(part, upload.length);
                        if (offset == upload.length) {
                            if (computeFileCrc32(part) == upload.crc32 && replaceFileAtomically(part, dest)) {
                                saved = true;
                                accepted = true;
                                fileDigestCache.remove(upload.path);
                                markStateDirty();
                                pruneVideoPartFiles(dir, parts[1], null);
                            } else {
                                part.delete();
                                offset = 0L;
                            }
                        }
                    }

                    if (chunked) {
                        int chunkLength = saved ? 0
                                : (int) Math.min((long) VIDEO_CHUNK_BYTES, Math.max(0L, upload.length - offset));
                        dos.writeLong(saved ? upload.length : offset);
                        dos.writeInt(chunkLength);
                        dos.flush();
                        if (!saved && chunkLength > 0) {
                            videoKey = beginVideoTransfer(parts[0], parts[1], upload.length);
                            updateVideoTransfer(videoKey, offset);
                            long remaining = chunkLength;
                            long received = offset;
                            FileOutputStream raw = new FileOutputStream(part, offset > 0L);
                            try (BufferedOutputStream output = new BufferedOutputStream(raw, VIDEO_IO_BUFFER_BYTES)) {
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                while (remaining > 0L) {
                                    int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                    if (n < 0) throw new EOFException("Video chunk interrupted; partial retained");
                                    output.write(buffer, 0, n);
                                    remaining -= n;
                                    received += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, received);
                                }
                                output.flush();
                                raw.getFD().sync();
                            }
                            accepted = part.isFile() && part.length() == offset + chunkLength;
                            if (accepted && part.length() == upload.length) {
                                if (computeFileCrc32(part) == upload.crc32 && replaceFileAtomically(part, dest)) {
                                    saved = true;
                                    fileDigestCache.remove(upload.path);
                                    markStateDirty();
                                    pruneVideoPartFiles(dir, parts[1], null);
                                    logEvent("VIDEO", "Completed " + upload.path + " after chunked resume");
                                } else {
                                    part.delete();
                                    accepted = false;
                                }
                            }
                        }
                        dos.writeBoolean(accepted);
                        dos.writeBoolean(saved);
                        dos.flush();
                        if (!accepted) mediaOk = false;
                        if (chunked && accepted && !saved) sessionMediaComplete = false;
                    } else {
                        dos.writeLong(saved ? upload.length : offset);
                        dos.flush();
                        if (!saved && offset < upload.length) {
                            videoKey = beginVideoTransfer(parts[0], parts[1], upload.length);
                            updateVideoTransfer(videoKey, offset);
                            long remaining = upload.length - offset;
                            long received = offset;
                            FileOutputStream raw = new FileOutputStream(part, offset > 0L);
                            try (BufferedOutputStream output = new BufferedOutputStream(raw, VIDEO_IO_BUFFER_BYTES)) {
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                while (remaining > 0L) {
                                    int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                    if (n < 0) throw new EOFException("Video upload interrupted; partial retained");
                                    output.write(buffer, 0, n);
                                    remaining -= n;
                                    received += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, received);
                                }
                                output.flush();
                                raw.getFD().sync();
                            }
                            if (part.isFile() && part.length() == upload.length
                                    && computeFileCrc32(part) == upload.crc32
                                    && replaceFileAtomically(part, dest)) {
                                saved = true;
                                fileDigestCache.remove(upload.path);
                                markStateDirty();
                                pruneVideoPartFiles(dir, parts[1], null);
                                logEvent("VIDEO", "Received " + upload.path + " (resumed at " + offset + "B)");
                            } else if (part.isFile() && part.length() >= upload.length) {
                                part.delete();
                            }
                        }
                        dos.writeBoolean(saved);
                        dos.flush();
                        if (!saved) mediaOk = false;
                    }
                } finally {
                    finishVideoTransfer(videoKey);
                    lock.unlock();
                }
            }

            dos.writeBoolean(mediaOk);
            dos.flush();
            if (mediaOk) {
                peer.lastSeenMs = System.currentTimeMillis();
                if (sessionMediaComplete) {
                    peer.lastResult = "Video transfer complete";
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                    triggerInstantSync(false);
                    logEvent("VIDEO_SRV", "Video exchange completed with Peer #" + remoteId);
                } else {
                    peer.lastResult = "Video chunk accepted";
                    logEvent("VIDEO_SRV", "Accepted a bounded video chunk from Peer #" + remoteId);
                }
            } else {
                peer.lastResult = "Video transfer queued for retry";
            }
        } catch (Exception e) {
            if (remoteId != null) {
                logEvent("VIDEO_SRV", "Peer #" + remoteId + " transfer interrupted; partial files retained ("
                        + e.getClass().getSimpleName() + ")");
            } else {
                logEvent("VIDEO_SRV", "Rejected malformed video session (" + e.getClass().getSimpleName() + ")");
            }
        } finally {
            if (peer != null && ownsPeerSlot) {
                peer.incomingSyncInProgress = false;
                peer.inFlight.set(false);
            }
            if (sessionStarted) {
                activeInboundSyncs.decrementAndGet();
                endMeshSession();
            }
            if (globalSlot) meshConnectionGate.release();
            if (videoSlot) videoConnectionGate.release();
        }
    }

    private void triggerInstantSync(boolean manualOverride) {
        if (manualOverride) forceSyncPending.set(true);
        if (!serviceRunning || peers.isEmpty() || !hasBlePermissions()) return;
        if (!syncEvaluationQueued.compareAndSet(false, true)) return;
        try {
            syncCoordinatorExecutor.execute(() -> {
                try {
                    boolean force = forceSyncPending.getAndSet(false);
                    schedulePeerSyncs(force);
                } finally {
                    syncEvaluationQueued.set(false);
                    if (forceSyncPending.get() && serviceRunning) triggerInstantSync(true);
                }
            });
        } catch (RejectedExecutionException busy) {
            syncEvaluationQueued.set(false);
        }
    }

    private void queueVideoAssetSync(PeerNode peer) {
        if (peer == null || peer.nodeId == null || !serviceRunning || !meshRunning) return;
        if (peer.pendingVideoDownloads.isEmpty() && peer.pendingVideoUploads.isEmpty()) return;
        if (System.currentTimeMillis() < peer.videoRetryAfterMs) return;
        if (!queuedVideoPeers.add(peer.nodeId)) return;
        try {
            videoSyncExecutor.execute(() -> {
                boolean peerLock = false;
                boolean globalSlot = false;
                boolean videoSlot = false;
                boolean sessionStarted = false;
                boolean sent = false;
                try {
                    if (!serviceRunning || !meshRunning || !hasBlePermissions()) return;
                    if (!peer.videoInFlight.compareAndSet(false, true)) return;
                    peerLock = peer.inFlight.compareAndSet(false, true);
                    if (!peerLock) return;
                    BluetoothDevice target = peer.device;
                    int psm = peer.l2capPsm;
                    if (target == null || psm <= 0 || Build.VERSION.SDK_INT < 29) return;
                    if (System.currentTimeMillis() - peer.lastSeenMs > PEER_FRESH_MS) return;
                    videoSlot = videoConnectionGate.tryAcquire(1500L, TimeUnit.MILLISECONDS);
                    if (!videoSlot) return;
                    globalSlot = meshConnectionGate.tryAcquire(2, TimeUnit.SECONDS);
                    if (!globalSlot) return;
                    beginMeshSession();
                    activeOutboundSyncs.incrementAndGet();
                    sessionStarted = true;
                    peer.lastResult = "Syncing video in background";
                    sent = peer.protocolVersion >= 5
                            ? syncVideoAssetsViaL2cap(peer, target, psm, true)
                            : (peer.protocolVersion >= 4
                                ? syncVideoAssetsViaL2cap(peer, target, psm, false)
                                : syncVideoAssetsViaL2capLegacy(peer, target, psm));
                    if (sent) {
                        peer.videoFailures = 0;
                        peer.videoRetryAfterMs = 0L;
                        peer.lastResult = (peer.pendingVideoDownloads.isEmpty() && peer.pendingVideoUploads.isEmpty())
                                ? "Synced" : "Videos queued";
                    } else {
                        peer.videoFailures = Math.min(10, peer.videoFailures + 1);
                        long delay = Math.min(120000L, 5000L << Math.min(4, peer.videoFailures - 1));
                        peer.videoRetryAfterMs = System.currentTimeMillis() + delay
                                + ThreadLocalRandom.current().nextLong(0L, 1500L);
                        peer.lastResult = "Video retry queued";
                    }
                } catch (Exception e) {
                    peer.videoFailures = Math.min(10, peer.videoFailures + 1);
                    peer.videoRetryAfterMs = System.currentTimeMillis() + Math.min(120000L, 5000L << Math.min(4, peer.videoFailures - 1));
                    logEvent("VIDEO", "Peer #" + peer.nodeId + " transfer retry: " + e.getClass().getSimpleName());
                } finally {
                    if (sessionStarted) {
                        activeOutboundSyncs.decrementAndGet();
                        endMeshSession();
                    }
                    if (globalSlot) meshConnectionGate.release();
                    if (videoSlot) videoConnectionGate.release();
                    if (peerLock) peer.inFlight.set(false);
                    peer.videoInFlight.set(false);
                    queuedVideoPeers.remove(peer.nodeId);
                    if (serviceRunning && meshRunning
                            && (!peer.pendingVideoDownloads.isEmpty() || !peer.pendingVideoUploads.isEmpty())
                            && System.currentTimeMillis() - peer.lastSeenMs <= PEER_FRESH_MS) {
                        long retryDelay = sent ? 200L : Math.max(1500L, peer.videoRetryAfterMs - System.currentTimeMillis());
                        try { socketWatchdog.schedule(() -> queueVideoAssetSync(peer), retryDelay, TimeUnit.MILLISECONDS); }
                        catch (RejectedExecutionException ignored) {}
                    }
                }
            });
        } catch (RejectedExecutionException busy) {
            queuedVideoPeers.remove(peer.nodeId);
            peer.videoRetryAfterMs = System.currentTimeMillis() + 5000L;
            try { socketWatchdog.schedule(() -> triggerInstantSync(false), 5000L, TimeUnit.MILLISECONDS); }
            catch (RejectedExecutionException ignored) {}
        }
    }

    private void schedulePeerSyncs(boolean force) {
        if (!meshRunning || !hasBlePermissions() || peers.isEmpty()) return;
        final long now = System.currentTimeMillis();
        final int localHash = computeStateFingerprint();
        // Snapshot the per-pass budget. A peer completing while this loop runs must
        // not let one coordinator pass enqueue an unbounded number of follow-on jobs.
        final int availableWorkers = Math.max(0, MAX_OUTBOUND_SYNCES - outboundSyncExecutor.getActiveCount());
        final int submitBudget = availableWorkers + outboundSyncExecutor.getQueue().remainingCapacity();
        if (submitBudget <= 0) return;
        List<PeerNode> candidates = new ArrayList<>(peers.values());
        candidates.sort((a, b) -> {
            int leastRecentlyAttempted = Long.compare(a.lastAttemptMs, b.lastAttemptMs);
            if (leastRecentlyAttempted != 0) return leastRecentlyAttempted;
            int lastSuccess = Long.compare(a.lastSuccessMs, b.lastSuccessMs);
            if (lastSuccess != 0) return lastSuccess;
            return Integer.compare(b.rssi, a.rssi);
        });
        int submitted = 0;
        for (PeerNode peer : candidates) {
            if (submitted >= submitBudget) break;
            if (peer == null || peer.device == null || peer.incomingSyncInProgress) continue;
            if (!peer.pendingVideoDownloads.isEmpty() || !peer.pendingVideoUploads.isEmpty()) {
                queueVideoAssetSync(peer);
            }
            if (peer.stateHash == localHash) {
                if (peer.pendingVideoDownloads.isEmpty() && peer.pendingVideoUploads.isEmpty()) peer.lastResult = "Synced";
                continue;
            }
            boolean fresh = now - peer.lastSeenMs <= PEER_FRESH_MS;
            long changedAt = peer.lastStateChangeMs > 0L ? peer.lastStateChangeMs : peer.firstSeenMs;
            if (MeshPolicy.shouldYieldToInbound(nodeId, peer.nodeId)
                    && peer.lastInboundAttemptMs > 0L
                    && now - peer.lastInboundAttemptMs < 30000L) continue;
            if (!MeshPolicy.shouldInitiate(nodeId, peer.nodeId, now, changedAt,
                    peer.retryAfterMs, peer.inFlight.get() || peer.incomingSyncInProgress, fresh, force)) continue;
            if (!peer.inFlight.compareAndSet(false, true)) continue;
            try {
                outboundSyncExecutor.execute(() -> syncOnePeer(peer, force));
                submitted++;
            } catch (RejectedExecutionException busy) {
                peer.inFlight.set(false);
                break;
            }
        }
    }

    private void syncOnePeer(PeerNode peer, boolean force) {
        long startSuccess = peer.lastSuccessMs;
        long startedAt = System.currentTimeMillis();
        boolean globalSlot = false;
        boolean sessionStarted = false;
        boolean capacityDeferred = false;
        boolean ok = false;
        boolean metadataSyncSucceeded = false;
        boolean useGatt = false;
        String peerId = peer.nodeId;
        try {
            long now = System.currentTimeMillis();
            if (now - peer.lastSeenMs > PEER_FRESH_MS) {
                peer.lastResult = "Waiting for fresh beacon";
                return;
            }
            if (MeshPolicy.shouldYieldToInbound(nodeId, peer.nodeId)
                    && peer.lastInboundAttemptMs > 0L
                    && now - peer.lastInboundAttemptMs < 30000L) {
                peer.lastResult = "Waiting for preferred initiator";
                capacityDeferred = true;
                return;
            }
            globalSlot = meshConnectionGate.tryAcquire(250, TimeUnit.MILLISECONDS);
            if (!globalSlot) {
                peer.lastResult = "Queued (mesh busy)";
                capacityDeferred = true;
                return;
            }
            activeOutboundSyncs.incrementAndGet();
            beginMeshSession();
            sessionStarted = true;
            peer.lastAttemptMs = startedAt;
            peer.lastResult = "Syncing";
            BluetoothDevice target = peer.device;
            int psm = peer.l2capPsm;
            if (target == null || !hasBlePermissions()) return;
            logEvent("SYNC", "Connecting to Peer #" + peerId + " (PSM=" + psm + ")...");

            if (Build.VERSION.SDK_INT >= 29 && psm > 0) {
                L2capResult l2capResult = syncPeerViaL2cap(peer, target, psm);
                if (l2capResult == L2capResult.SUCCESS) {
                    ok = true;
                } else if (l2capResult == L2capResult.LEGACY_PEER) {
                    useGatt = true;
                } else if (l2capResult == L2capResult.BUSY) {
                    peer.retryAfterMs = System.currentTimeMillis() + 1800L
                            + java.util.concurrent.ThreadLocalRandom.current().nextLong(0L, 1201L);
                    peer.lastResult = "Queued (peer busy)";
                    capacityDeferred = true;
                } else if (peer.incomingSyncInProgress || peer.lastInboundAttemptMs >= startedAt) {
                    peer.lastResult = "Yielding to inbound sync";
                    capacityDeferred = true;
                }
            } else {
                useGatt = true;
            }

            if (!ok && useGatt && !peer.incomingSyncInProgress
                    && peer.lastInboundAttemptMs < startedAt) {
                logEvent("SYNC", "Using GATT compatibility transport for Peer #" + peerId);
                ok = syncPeerViaGatt(target);
            }

            if (ok) {
                metadataSyncSucceeded = true;
                int newHash = computeStateFingerprint();
                peer.stateHash = newHash;
                long successAt = System.currentTimeMillis();
                peer.lastSuccessMs = successAt;
                peer.lastAttemptMs = successAt;
                peer.retryAfterMs = 0L;
                peer.consecutiveFailures = 0;
                peer.lastResult = "Synced OK";
                syncSuccessCount.incrementAndGet();
                if (lastError.startsWith("L2CAP:") || lastError.startsWith("GATT:")) lastError = "";
                logEvent("SYNC", "Completed sync with Peer #" + peerId + " • NewHash=" + Integer.toHexString(newHash));
                lastSyncCompletedMs = successAt;
            } else if (peer.lastSuccessMs > startSuccess) {
                peer.lastResult = "Synced (inbound)";
            } else if (!capacityDeferred) {
                syncFailCount.incrementAndGet();
                String reason = lastError.isEmpty() ? "transport error" : lastError;
                markPeerSyncFailure(peer, reason);
                logEvent("SYNC", "Peer #" + peerId + " retry deferred");
            }
        } catch (Exception e) {
            if (peer.lastInboundAttemptMs < startedAt && !peer.incomingSyncInProgress) {
                syncFailCount.incrementAndGet();
                markPeerSyncFailure(peer, e.getClass().getSimpleName());
            } else {
                capacityDeferred = true;
                peer.lastResult = "Yielding to inbound sync";
            }
            recordError("SYNC", String.valueOf(e.getMessage()));
        } finally {
            peer.inFlight.set(false);
            if (sessionStarted) {
                activeOutboundSyncs.decrementAndGet();
                endMeshSession();
            }
            if (globalSlot) meshConnectionGate.release();
            if (metadataSyncSucceeded && (!peer.pendingVideoDownloads.isEmpty() || !peer.pendingVideoUploads.isEmpty())) {
                queueVideoAssetSync(peer);
            }
            if (capacityDeferred && serviceRunning) {
                try {
                    socketWatchdog.schedule(() -> triggerInstantSync(false), 1400L, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException ignored) {}
            }
        }
        if (!capacityDeferred && serviceRunning) triggerInstantSync(false);
    }

    private L2capResult syncPeerViaL2cap(PeerNode peer, BluetoothDevice dev, int psm) {
        if (Build.VERSION.SDK_INT < 29 || psm <= 0 || dev == null) return L2capResult.LEGACY_PEER;
        BluetoothSocket socket = null;
        long startedAt = System.currentTimeMillis();
        try {
            socket = dev.createInsecureL2capChannel(psm);
            peer.outboundVideoSession = false;
            peer.outboundSocket = socket;
            try (BluetoothSocket managedSocket = socket;
                 IdleSocketGuard guard = new IdleSocketGuard(managedSocket, 12000L, "L2CAP")) {
                managedSocket.connect();
                guard.setTimeout(30000L);
                DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(managedSocket.getOutputStream()));
                DataInputStream dis = new DataInputStream(new BufferedInputStream(managedSocket.getInputStream()));
                byte[] myBundle = buildMeshHello().getBytes(StandardCharsets.UTF_8);
                if (myBundle.length <= 0 || myBundle.length > MAX_MESH_BUNDLE_BYTES) return L2capResult.RETRY;
                JSONObject myRoot = new JSONObject(new String(myBundle, StandardCharsets.UTF_8));
                dos.writeByte(1);
                dos.writeUTF(nodeId);
                dos.writeInt(myBundle.length);
                dos.write(myBundle);
                dos.flush();
                guard.touch();

                int responseLength = dis.readInt();
                if (responseLength == -2) {
                    logEvent("L2CAP", "Peer #" + peer.nodeId + " is busy; deferring this attempt");
                    peer.lastResult = "Queued (peer busy)";
                    return L2capResult.BUSY;
                }
                if (responseLength <= 0 || responseLength > MAX_MESH_BUNDLE_BYTES) return L2capResult.RETRY;
                byte[] response = new byte[responseLength];
                dis.readFully(response);
                guard.touch();
                JSONObject remoteRoot = new JSONObject(new String(response, StandardCharsets.UTF_8));
                peer.protocolVersion = remoteRoot.optInt("_protocol", 1);
                if (remoteRoot.optInt("_protocol", 1) < 2) {
                    logEvent("L2CAP", "Peer #" + peer.nodeId + " uses legacy sync; switching to GATT compatibility mode");
                    return L2capResult.LEGACY_PEER;
                }
                Map<String, AssetInfo> remoteManifest = parseAssetManifest(remoteRoot);
                Map<String, AssetInfo> localManifest = parseAssetManifest(myRoot);
                if (!mergeMeshBundle(remoteRoot.toString())) return L2capResult.RETRY;

                int remoteBatchCount = dis.readInt();
                if (remoteBatchCount < 0 || remoteBatchCount > MAX_SYNC_DELTA_BATCHES) return L2capResult.RETRY;
                long receivedDeltaBytes = 0L;
                for (int i = 0; i < remoteBatchCount; i++) {
                    int deltaLength = dis.readInt();
                    receivedDeltaBytes += Math.max(0, deltaLength);
                    if (deltaLength <= 0 || deltaLength > MAX_SYNC_DELTA_BATCH_BYTES
                            || receivedDeltaBytes > MAX_SYNC_DELTA_TOTAL_BYTES) return L2capResult.RETRY;
                    byte[] delta = new byte[deltaLength];
                    dis.readFully(delta);
                    JSONObject deltaRoot = new JSONObject(new String(delta, StandardCharsets.UTF_8));
                    if (!peer.nodeId.equals(MeshPolicy.normalizeNodeId(deltaRoot.optString("_originNodeId", "")))) return L2capResult.RETRY;
                    if (!mergeMeshBundle(deltaRoot.toString())) return L2capResult.RETRY;
                    guard.touch();
                }

                List<String> pushBatches = buildMeshRecordsForKeys(remoteRoot.optJSONArray("_requestedRecords"));
                if (pushBatches.size() > MAX_SYNC_DELTA_BATCHES) return L2capResult.RETRY;
                long pushBytes = 0L;
                for (String batch : pushBatches) {
                    byte[] delta = batch.getBytes(StandardCharsets.UTF_8);
                    pushBytes += delta.length;
                    if (delta.length > MAX_SYNC_DELTA_BATCH_BYTES || pushBytes > MAX_SYNC_DELTA_TOTAL_BYTES) return L2capResult.RETRY;
                    dos.writeByte(4);
                    dos.writeInt(delta.length);
                    dos.write(delta);
                    guard.touch();
                }
                dos.writeByte(5);
                dos.flush();
                int serverNeededCount = dis.readInt();
                if (serverNeededCount < 0 || serverNeededCount > MAX_SYNC_ASSETS) return L2capResult.RETRY;
                List<String> serverNeededFiles = new ArrayList<>(serverNeededCount);
                for (int i = 0; i < serverNeededCount; i++) {
                    String path = dis.readUTF();
                    if (!isSafeRelativeAssetPath(path)) return L2capResult.RETRY;
                    serverNeededFiles.add(path);
                }
                List<String> serverNeededVideos = new ArrayList<>();
                if (remoteRoot.optInt("_protocol", 1) >= 3) {
                    int videoCount = dis.readInt();
                    if (videoCount < 0 || videoCount > MAX_SYNC_ASSETS) return L2capResult.RETRY;
                    for (int i = 0; i < videoCount; i++) {
                        String path = dis.readUTF();
                        if (!isSafeRelativeAssetPath(path) || !isDeferredVideoAssetPath(path)) return L2capResult.RETRY;
                        serverNeededVideos.add(path);
                    }
                }
                guard.touch();

                List<String> localNeededAll = getMissingAssetPaths(remoteRoot);
                List<String> localNeeded = remoteRoot.optInt("_protocol", 1) >= 3
                        ? filterVideoPaths(localNeededAll, false) : localNeededAll;
                List<String> localNeededVideos = remoteRoot.optInt("_protocol", 1) >= 3
                        ? filterVideoPaths(localNeededAll, true) : Collections.emptyList();
                if (remoteRoot.optInt("_protocol", 1) >= 3) {
                    peer.pendingVideoDownloads = new ArrayList<>(localNeededVideos);
                    peer.pendingVideoUploads = new ArrayList<>(serverNeededVideos);
                    peer.pendingVideoDownloadInfo = new HashMap<>();
                    for (String path : localNeededVideos) {
                        AssetInfo info = remoteManifest.get(path);
                        if (info != null) peer.pendingVideoDownloadInfo.put(path, info);
                    }
                }
                boolean allTransfersOk = true;
                for (String relativePath : localNeeded) {
                    String[] parts = relativePath.split("/", 2);
                    if (parts.length != 2) { allTransfersOk = false; continue; }
                    dos.writeByte(2);
                    dos.writeUTF(parts[0]);
                    dos.writeUTF(parts[1]);
                    dos.flush();
                    guard.touch();
                    long totalLength = dis.readLong();
                    guard.touch();
                    if (totalLength <= 0L || totalLength > MAX_HTTP_UPLOAD_BYTES) {
                        allTransfersOk = false;
                        continue;
                    }
                    AssetInfo expected = remoteManifest.get(relativePath);
                    if (expected != null && expected.length != totalLength) {
                        allTransfersOk = false;
                        skipFully(dis, totalLength, guard);
                        continue;
                    }
                    File dir = new File(siteRoot, parts[0]);
                    if (!dir.exists() && !dir.mkdirs()) { allTransfersOk = false; skipFully(dis, totalLength, guard); continue; }
                    File dest = new File(dir, parts[1]);
                    File tmp = new File(dir, parts[1] + ".part." + nodeId + "." + transferSequence.incrementAndGet());
                    ReentrantLock lock = assetLock(relativePath);
                    lock.lock();
                    String videoKey = beginVideoTransfer(parts[0], parts[1], totalLength);
                    boolean saved = false;
                    try {
                        try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tmp))) {
                            byte[] buffer = new byte[65536];
                            long remaining = totalLength;
                            long received = 0L;
                            while (remaining > 0L) {
                                int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                if (n < 0) break;
                                output.write(buffer, 0, n);
                                remaining -= n;
                                received += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, received);
                            }
                            output.flush();
                        }
                        if (tmp.isFile() && tmp.length() == totalLength
                                && (expected == null || computeFileCrc32(tmp) == expected.crc32)
                                && replaceFileAtomically(tmp, dest)) {
                            saved = true;
                            fileDigestCache.remove(relativePath);
                            markStateDirty();
                            logEvent("L2CAP_CLI", "Received " + relativePath + " (" + totalLength + "B)");
                        }
                    } finally {
                        finishVideoTransfer(videoKey);
                        if (!saved) tmp.delete();
                        lock.unlock();
                    }
                    if (!saved) allTransfersOk = false;
                }

                for (String relativePath : serverNeededFiles) {
                    String[] parts = relativePath.split("/", 2);
                    if (parts.length != 2) { allTransfersOk = false; continue; }
                    File source = new File(new File(siteRoot, parts[0]), parts[1]);
                    if (!source.isFile() || source.length() <= 0L || source.length() > MAX_HTTP_UPLOAD_BYTES) {
                        allTransfersOk = false;
                        continue;
                    }
                    AssetInfo advertised = localManifest.get(relativePath);
                    if (advertised != null && (advertised.length != source.length()
                            || advertised.crc32 != getFileCrc32(source, relativePath))) {
                        allTransfersOk = false;
                        continue;
                    }
                    dos.writeByte(3);
                    dos.writeUTF(parts[0]);
                    dos.writeUTF(parts[1]);
                    dos.writeLong(source.length());
                    String videoKey = beginVideoTransfer(parts[0], parts[1], source.length());
                    try (InputStream input = new BufferedInputStream(new FileInputStream(source))) {
                        byte[] buffer = new byte[65536];
                        long sent = 0L;
                        int n;
                        while ((n = input.read(buffer)) != -1) {
                            dos.write(buffer, 0, n);
                            sent += n;
                            guard.touch();
                            updateVideoTransfer(videoKey, sent);
                        }
                    } finally {
                        finishVideoTransfer(videoKey);
                    }
                    dos.flush();
                    guard.touch();
                    if (!dis.readBoolean()) allTransfersOk = false;
                }
                dos.writeByte(9);
                dos.flush();
                boolean serverConverged = dis.readBoolean();
                guard.touch();
                return allTransfersOk && serverConverged ? L2capResult.SUCCESS : L2capResult.RETRY;
            }
        } catch (Exception e) {
            if (peer.lastInboundAttemptMs >= startedAt || peer.incomingSyncInProgress) {
                logEvent("L2CAP", "Outbound attempt yielded to inbound Peer #" + peer.nodeId);
                return L2capResult.BUSY;
            }
            recordError("L2CAP", e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
            return L2capResult.RETRY;
        } finally {
            if (peer.outboundSocket == socket) {
                peer.outboundSocket = null;
                peer.outboundVideoSession = false;
            }
        }
    }

    private boolean syncVideoAssetsViaL2cap(PeerNode peer, BluetoothDevice dev, int psm, boolean chunked) {
        List<ReentrantLock> heldAssetLocks = new ArrayList<>();
        try {
            return syncVideoAssetsViaL2capLocked(peer, dev, psm, chunked, heldAssetLocks);
        } finally {
            for (int i = heldAssetLocks.size() - 1; i >= 0; i--) {
                try { heldAssetLocks.get(i).unlock(); } catch (IllegalMonitorStateException ignored) {}
            }
        }
    }

    private boolean syncVideoAssetsViaL2capLocked(PeerNode peer, BluetoothDevice dev, int psm, boolean chunked,
                                                   List<ReentrantLock> heldAssetLocks) {
        if (peer == null || dev == null || psm <= 0 || Build.VERSION.SDK_INT < 29 || peer.protocolVersion < (chunked ? 5 : 4)) return false;
        List<String> downloadCandidates = new ArrayList<>(peer.pendingVideoDownloads);
        List<String> uploadCandidates = new ArrayList<>(peer.pendingVideoUploads);
        List<String> downloads = new ArrayList<>();
        List<AssetInfo> uploads = new ArrayList<>();
        Map<String, File> partByDownload = new HashMap<>();
        Map<String, Long> offsetByDownload = new HashMap<>();
        Map<String, AssetInfo> infoByDownload = new HashMap<>();
        long plannedBytes = 0L;

        for (String path : downloadCandidates) {
            if (downloads.size() >= MAX_VIDEO_FILES_PER_SESSION) break;
            AssetInfo expected = peer.pendingVideoDownloadInfo.get(path);
            if (expected == null || !isDeferredVideoAssetPath(path)) continue;
            if (expected.length <= 0L || expected.length > MAX_HTTP_UPLOAD_BYTES) {
                logEvent("VIDEO", "Skipping unsupported video size for " + path);
                removePendingVideoPath(peer, path, true);
                continue;
            }
            ReentrantLock pathLock = assetLock(path);
            pathLock.lock();
            if (assetMatches(expected)) {
                removePendingVideoPath(peer, path, true);
                pathLock.unlock();
                continue;
            }
            heldAssetLocks.add(pathLock);
            String[] parts = path.split("/", 2);
            File dir = new File(siteRoot, parts[0]);
            if (!dir.exists() && !dir.mkdirs()) {
                peer.videoRetryAfterMs = System.currentTimeMillis() + 30000L;
                continue;
            }
            File destination = new File(dir, parts[1]);
            File partial = videoPartFile(path, peer.nodeId, expected.length, expected.crc32);
            if (partial == null) continue;
            long offset = videoPartOffset(partial, expected.length);
            if (offset == expected.length) {
                if (computeFileCrc32(partial) == expected.crc32 && replaceFileAtomically(partial, destination)) {
                    fileDigestCache.remove(path);
                    markStateDirty();
                    pruneVideoPartFiles(dir, parts[1], null);
                    removePendingVideoPath(peer, path, true);
                    continue;
                }
                partial.delete();
                offset = 0L;
            }
            long remaining = expected.length - offset;
            if (expected.length <= 0L || expected.length > MAX_HTTP_UPLOAD_BYTES
                    || remaining <= 0L || plannedBytes + remaining > MAX_VIDEO_BYTES_PER_SESSION) continue;
            downloads.add(path);
            partByDownload.put(path, partial);
            offsetByDownload.put(path, offset);
            infoByDownload.put(path, expected);
            plannedBytes += remaining;
        }

        for (String path : uploadCandidates) {
            if (uploads.size() >= MAX_VIDEO_FILES_PER_SESSION) break;
            if (!isDeferredVideoAssetPath(path)) continue;
            ReentrantLock pathLock = assetLock(path);
            pathLock.lock();
            String[] parts = path.split("/", 2);
            File source = parts.length == 2 ? new File(new File(siteRoot, parts[0]), parts[1]) : null;
            if (source == null || !source.isFile() || source.length() <= 0L) {
                removePendingVideoPath(peer, path, false);
                pathLock.unlock();
                continue;
            }
            if (source.length() > MAX_HTTP_UPLOAD_BYTES) {
                logEvent("VIDEO", "Skipping unsupported video size for " + path);
                removePendingVideoPath(peer, path, false);
                pathLock.unlock();
                continue;
            }
            long size = source.length();
            if (plannedBytes + size > MAX_VIDEO_BYTES_PER_SESSION) { pathLock.unlock(); continue; }
            heldAssetLocks.add(pathLock);
            long crc = getFileCrc32(source, path);
            if (crc < 0L) continue;
            uploads.add(new AssetInfo(path, size, crc));
            plannedBytes += size;
        }
        if (downloads.isEmpty() && uploads.isEmpty()) {
            return peer.pendingVideoDownloads.isEmpty() && peer.pendingVideoUploads.isEmpty();
        }

        BluetoothSocket socket = null;
        long started = System.currentTimeMillis();
        try {
            socket = dev.createInsecureL2capChannel(psm);
            peer.outboundVideoSession = true;
            peer.outboundSocket = socket;
            try (BluetoothSocket managed = socket;
                 IdleSocketGuard guard = new IdleSocketGuard(managed, VIDEO_SOCKET_IDLE_TIMEOUT_MS, "VIDEO_V4")) {
                managed.connect();
                DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(managed.getOutputStream(), VIDEO_IO_BUFFER_BYTES));
                DataInputStream dis = new DataInputStream(new BufferedInputStream(managed.getInputStream(), VIDEO_IO_BUFFER_BYTES));
                dos.writeByte(chunked ? 8 : 7);
                dos.writeUTF(nodeId);
                dos.flush();
                int admission = dis.readInt();
                if (admission == -2) {
                    logEvent("VIDEO", "Peer #" + peer.nodeId + " is busy; resumable video transfer deferred");
                    return false;
                }
                if (admission != 0) return false;

                dos.writeInt(downloads.size());
                for (String path : downloads) {
                    AssetInfo info = infoByDownload.get(path);
                    dos.writeUTF(path);
                    dos.writeLong(info.length);
                    dos.writeLong(info.crc32);
                    dos.writeLong(offsetByDownload.get(path));
                }
                dos.writeInt(uploads.size());
                for (AssetInfo upload : uploads) {
                    String[] parts = upload.path.split("/", 2);
                    dos.writeUTF(parts[0]);
                    dos.writeUTF(parts[1]);
                    dos.writeLong(upload.length);
                    dos.writeLong(upload.crc32);
                }
                dos.flush();
                guard.touch();

                Set<String> completedDownloads = new HashSet<>();
                Set<String> completedUploads = new HashSet<>();
                boolean allOk = true;
                for (String path : downloads) {
                    long length = dis.readLong();
                    guard.touch();
                    if (length <= 0L) {
                        // -1 means the peer no longer has the version advertised in its manifest.
                        // No per-file acknowledgement is expected for this header.
                        allOk = false;
                        if (length < 0L) removePendingVideoPath(peer, path, true);
                        continue;
                    }
                    if (length > MAX_HTTP_UPLOAD_BYTES) throw new IOException("Remote video exceeds size limit");
                    long crc = dis.readLong();
                    long offset = dis.readLong();
                    int chunkLength = chunked ? dis.readInt() : (int) Math.max(0L, length - offset);
                    if (chunkLength < 0 || chunkLength > (chunked ? VIDEO_CHUNK_BYTES : MAX_HTTP_UPLOAD_BYTES)
                            || offset < 0L || offset > length || chunkLength > length - offset) {
                        throw new IOException("Invalid video chunk header");
                    }
                    AssetInfo expected = infoByDownload.get(path);
                    long requestedOffset = offsetByDownload.get(path);
                    boolean metadataMatches = expected != null && expected.length == length && expected.crc32 == crc
                            && requestedOffset == offset;
                    File partial = partByDownload.get(path);
                    String[] parts = path.split("/", 2);
                    File dir = new File(siteRoot, parts[0]);
                    File destination = new File(dir, parts[1]);
                    if (!metadataMatches || partial == null) {
                        if (chunkLength > 0) skipFully(dis, chunkLength, guard);
                        dos.writeBoolean(false);
                        dos.flush();
                        allOk = false;
                        continue;
                    }

                    ReentrantLock lock = assetLock(path);
                    lock.lock();
                    String videoKey = beginVideoTransfer(parts[0], parts[1], length);
                    boolean saved = false;
                    boolean accepted = false;
                    try {
                        updateVideoTransfer(videoKey, offset);
                        long remaining = chunkLength;
                        long received = offset;
                        if (remaining > 0L) {
                            FileOutputStream raw = new FileOutputStream(partial, offset > 0L);
                            try (BufferedOutputStream output = new BufferedOutputStream(raw, VIDEO_IO_BUFFER_BYTES)) {
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                while (remaining > 0L) {
                                    int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                    if (n < 0) throw new EOFException("Video download interrupted; partial retained");
                                    output.write(buffer, 0, n);
                                    remaining -= n;
                                    received += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, received);
                                }
                                output.flush();
                                raw.getFD().sync();
                            }
                        }

                        if (partial.isFile() && partial.length() == offset + chunkLength) {
                            if (partial.length() == length) {
                                if (computeFileCrc32(partial) == crc && replaceFileAtomically(partial, destination)) {
                                    saved = true;
                                    accepted = true;
                                    fileDigestCache.remove(path);
                                    markStateDirty();
                                    pruneVideoPartFiles(dir, parts[1], null);
                                    completedDownloads.add(path);
                                    logEvent("VIDEO", "Completed " + path + " after chunked resume");
                                } else {
                                    partial.delete();
                                }
                            } else {
                                // The 1 MiB quantum is safely stored. The next fair turn
                                // will resume from this exact byte offset.
                                accepted = true;
                            }
                        }
                    } finally {
                        finishVideoTransfer(videoKey);
                        lock.unlock();
                    }
                    dos.writeBoolean(accepted);
                    dos.flush();
                    if (!accepted) allOk = false;
                }

                for (AssetInfo upload : uploads) {
                    long offset = dis.readLong();
                    guard.touch();
                    if (offset < 0L) {
                        allOk = false;
                        continue;
                    }
                    if (offset > upload.length) throw new IOException("Invalid remote resume offset");
                    int chunkLength = chunked ? dis.readInt() : (int) (upload.length - offset);
                    if (chunkLength < 0 || chunkLength > (chunked ? VIDEO_CHUNK_BYTES : MAX_HTTP_UPLOAD_BYTES)
                            || chunkLength > upload.length - offset) {
                        throw new IOException("Invalid remote video upload chunk");
                    }
                    String[] parts = upload.path.split("/", 2);
                    File source = new File(new File(siteRoot, parts[0]), parts[1]);
                    boolean sourceMatches = source.isFile() && source.length() == upload.length
                            && getFileCrc32(source, upload.path) == upload.crc32;
                    String videoKey = beginVideoTransfer(parts[0], parts[1], upload.length);
                    try {
                        updateVideoTransfer(videoKey, offset);
                        long remaining = chunkLength;
                        long sent = offset;
                        if (sourceMatches) {
                            try (RandomAccessFile input = new RandomAccessFile(source, "r")) {
                                input.seek(offset);
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                while (remaining > 0L) {
                                    int n = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                    if (n < 0) throw new EOFException("Local video changed during upload");
                                    dos.write(buffer, 0, n);
                                    remaining -= n;
                                    sent += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, sent);
                                }
                            }
                        } else {
                            byte[] zeroes = new byte[VIDEO_IO_BUFFER_BYTES];
                            while (remaining > 0L) {
                                int n = (int) Math.min(zeroes.length, remaining);
                                dos.write(zeroes, 0, n);
                                remaining -= n;
                                sent += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, sent);
                            }
                        }
                        dos.flush();
                        boolean accepted = dis.readBoolean();
                        boolean serverComplete = chunked ? dis.readBoolean() : accepted;
                        guard.touch();
                        if (sourceMatches && accepted && serverComplete) completedUploads.add(upload.path);
                        else if (!accepted || !sourceMatches) allOk = false;
                    } finally {
                        finishVideoTransfer(videoKey);
                    }
                }

                boolean remoteOk = dis.readBoolean();
                guard.touch();
                allOk = allOk && remoteOk;
                for (String path : completedDownloads) removePendingVideoPath(peer, path, true);
                for (String path : completedUploads) removePendingVideoPath(peer, path, false);
                if (allOk) {
                    peer.videoFailures = 0;
                    boolean allPendingDone = peer.pendingVideoDownloads.isEmpty() && peer.pendingVideoUploads.isEmpty();
                    if (allPendingDone) {
                        peer.lastResult = "Video sync complete";
                        updateBeaconAdvertisement(computeStateFingerprint(), false);
                        logEvent("VIDEO", "Background video sync completed with Peer #" + peer.nodeId);
                    } else {
                        peer.lastResult = "Video chunk accepted; more queued";
                        logEvent("VIDEO", "Accepted a bounded video chunk with Peer #" + peer.nodeId);
                    }
                }
                return allOk;
            }
        } catch (Exception e) {
            if (peer.lastInboundAttemptMs >= started || peer.incomingSyncInProgress) {
                logEvent("VIDEO", "Peer #" + peer.nodeId + " accepted another session; resumable transfer deferred");
            } else {
                logEvent("VIDEO", "Peer #" + peer.nodeId + " transfer interrupted; next attempt resumes partial bytes ("
                        + e.getClass().getSimpleName() + ")");
            }
            return false;
        } finally {
            if (peer.outboundSocket == socket) {
                peer.outboundSocket = null;
                peer.outboundVideoSession = false;
            }
        }
    }

    private boolean syncVideoAssetsViaL2capLegacy(PeerNode peer, BluetoothDevice dev, int psm) {
        if (peer == null || dev == null || psm <= 0 || Build.VERSION.SDK_INT < 29) return false;
        List<String> downloadCandidates = new ArrayList<>(peer.pendingVideoDownloads);
        List<String> uploadCandidates = new ArrayList<>(peer.pendingVideoUploads);
        List<String> downloads = new ArrayList<>();
        List<AssetInfo> uploads = new ArrayList<>();
        long plannedBytes = 0L;

        for (String path : downloadCandidates) {
            if (downloads.size() >= MAX_VIDEO_FILES_PER_SESSION) break;
            AssetInfo expected = peer.pendingVideoDownloadInfo.get(path);
            if (expected == null || !isDeferredVideoAssetPath(path)) continue;
            if (assetMatches(expected)) {
                removePendingVideoPath(peer, path, true);
                continue;
            }
            if (expected.length <= 0L || expected.length > MAX_HTTP_UPLOAD_BYTES
                    || plannedBytes + expected.length > MAX_VIDEO_BYTES_PER_SESSION) continue;
            downloads.add(path);
            plannedBytes += expected.length;
        }
        for (String path : uploadCandidates) {
            if (uploads.size() >= MAX_VIDEO_FILES_PER_SESSION) break;
            if (!isDeferredVideoAssetPath(path)) continue;
            String[] parts = path.split("/", 2);
            File source = parts.length == 2 ? new File(new File(siteRoot, parts[0]), parts[1]) : null;
            if (source == null || !source.isFile() || source.length() <= 0L || source.length() > MAX_HTTP_UPLOAD_BYTES) {
                removePendingVideoPath(peer, path, false);
                continue;
            }
            long size = source.length();
            if (plannedBytes + size > MAX_VIDEO_BYTES_PER_SESSION) continue;
            long crc = getFileCrc32(source, path);
            if (crc < 0L) continue;
            uploads.add(new AssetInfo(path, size, crc));
            plannedBytes += size;
        }
        if (downloads.isEmpty() && uploads.isEmpty()) return true;

        BluetoothSocket socket = null;
        long started = System.currentTimeMillis();
        try {
            socket = dev.createInsecureL2capChannel(psm);
            peer.outboundVideoSession = true;
            peer.outboundSocket = socket;
            try (BluetoothSocket managed = socket;
                 IdleSocketGuard guard = new IdleSocketGuard(managed, VIDEO_SOCKET_IDLE_TIMEOUT_MS, "VIDEO")) {
                managed.connect();
                DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(managed.getOutputStream(), VIDEO_IO_BUFFER_BYTES));
                DataInputStream dis = new DataInputStream(new BufferedInputStream(managed.getInputStream(), VIDEO_IO_BUFFER_BYTES));
                dos.writeByte(6);
                dos.writeUTF(nodeId);
                dos.flush();
                int admission = dis.readInt();
                if (admission == -2) {
                    logEvent("VIDEO", "Peer #" + peer.nodeId + " is busy; video transfer deferred");
                    return false;
                }
                if (admission != 0) return false;
                dos.writeInt(downloads.size());
                for (String path : downloads) dos.writeUTF(path);
                dos.writeInt(uploads.size());
                for (AssetInfo upload : uploads) {
                    String[] parts = upload.path.split("/", 2);
                    dos.writeUTF(parts[0]);
                    dos.writeUTF(parts[1]);
                    dos.writeLong(upload.length);
                    dos.writeLong(upload.crc32);
                }
                dos.flush();
                guard.touch();

                Set<String> completedDownloads = new HashSet<>();
                Set<String> completedUploads = new HashSet<>();
                boolean allOk = true;
                for (String path : downloads) {
                    long length = dis.readLong();
                    guard.touch();
                    if (length <= 0L || length > MAX_HTTP_UPLOAD_BYTES) {
                        // The server sends only -1 when a stale manifest points to a missing file.
                        // It does not wait for a per-file ACK in this case.
                        allOk = false;
                        if (length < 0L) removePendingVideoPath(peer, path, true);
                        continue;
                    }
                    long crc = dis.readLong();
                    AssetInfo expected = peer.pendingVideoDownloadInfo.get(path);
                    boolean metadataMatches = expected == null || (expected.length == length && expected.crc32 == crc);
                    String[] parts = path.split("/", 2);
                    File dir = new File(siteRoot, parts[0]);
                    if (!dir.exists() && !dir.mkdirs()) {
                        skipFully(dis, length, guard);
                        dos.writeBoolean(false);
                        dos.flush();
                        allOk = false;
                        continue;
                    }
                    File dest = new File(dir, parts[1]);
                    File tmp = new File(dir, parts[1] + ".video.part." + nodeId + "." + transferSequence.incrementAndGet());
                    ReentrantLock lock = assetLock(path);
                    lock.lock();
                    String videoKey = beginVideoTransfer(parts[0], parts[1], length);
                    boolean saved = false;
                    try {
                        try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tmp), VIDEO_IO_BUFFER_BYTES)) {
                            byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                            long remaining = length;
                            long received = 0L;
                            while (remaining > 0L) {
                                int n = dis.read(buffer, 0, (int) Math.min(buffer.length, remaining));
                                if (n < 0) break;
                                if (metadataMatches) output.write(buffer, 0, n);
                                remaining -= n;
                                received += n;
                                guard.touch();
                                updateVideoTransfer(videoKey, received);
                            }
                            output.flush();
                        }
                        if (metadataMatches && tmp.isFile() && tmp.length() == length
                                && computeFileCrc32(tmp) == crc && replaceFileAtomically(tmp, dest)) {
                            saved = true;
                            fileDigestCache.remove(path);
                            markStateDirty();
                            completedDownloads.add(path);
                            logEvent("VIDEO", "Received " + path + " (" + length + "B)");
                        }
                    } finally {
                        finishVideoTransfer(videoKey);
                        if (!saved) tmp.delete();
                        lock.unlock();
                    }
                    dos.writeBoolean(saved);
                    dos.flush();
                    if (!saved) allOk = false;
                }

                for (AssetInfo upload : uploads) {
                    String[] parts = upload.path.split("/", 2);
                    File source = new File(new File(siteRoot, parts[0]), parts[1]);
                    boolean sourceMatches = source.isFile() && source.length() == upload.length
                            && getFileCrc32(source, upload.path) == upload.crc32;
                    String videoKey = beginVideoTransfer(parts[0], parts[1], upload.length);
                    try {
                        if (sourceMatches) {
                            try (InputStream input = new BufferedInputStream(new FileInputStream(source), VIDEO_IO_BUFFER_BYTES)) {
                                byte[] buffer = new byte[VIDEO_IO_BUFFER_BYTES];
                                long copied = 0L;
                                int n;
                                while ((n = input.read(buffer)) != -1) {
                                    dos.write(buffer, 0, n);
                                    copied += n;
                                    guard.touch();
                                    updateVideoTransfer(videoKey, copied);
                                }
                            }
                        } else {
                            byte[] zeroes = new byte[VIDEO_IO_BUFFER_BYTES];
                            long remaining = upload.length;
                            while (remaining > 0L) {
                                int n = (int) Math.min(zeroes.length, remaining);
                                dos.write(zeroes, 0, n);
                                remaining -= n;
                                guard.touch();
                            }
                        }
                        dos.flush();
                        boolean serverSaved = dis.readBoolean();
                        guard.touch();
                        sourceMatches = sourceMatches && serverSaved;
                    } finally {
                        finishVideoTransfer(videoKey);
                    }
                    if (sourceMatches) completedUploads.add(upload.path);
                    else allOk = false;
                }
                boolean remoteOk = dis.readBoolean();
                guard.touch();
                allOk = allOk && remoteOk;
                for (String path : completedDownloads) removePendingVideoPath(peer, path, true);
                for (String path : completedUploads) removePendingVideoPath(peer, path, false);
                if (allOk) {
                    peer.lastResult = "Video sync complete";
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                    logEvent("VIDEO", "Background video sync completed with Peer #" + peer.nodeId);
                }
                return allOk;
            }
        } catch (Exception e) {
            if (peer.lastInboundAttemptMs >= started || peer.incomingSyncInProgress) {
                logEvent("VIDEO", "Peer #" + peer.nodeId + " accepted another session; deferring media");
            } else {
                logEvent("VIDEO", "Peer #" + peer.nodeId + " transfer interrupted; partial data retained for resume ("
                        + e.getClass().getSimpleName() + ")");
            }
            return false;
        } finally {
            if (peer.outboundSocket == socket) {
                peer.outboundSocket = null;
                peer.outboundVideoSession = false;
            }
        }
    }

    private void removePendingVideoPath(PeerNode peer, String path, boolean download) {
        synchronized (peer) {
            List<String> current = new ArrayList<>(download ? peer.pendingVideoDownloads : peer.pendingVideoUploads);
            current.remove(path);
            if (download) {
                peer.pendingVideoDownloads = current;
                Map<String, AssetInfo> infos = new HashMap<>(peer.pendingVideoDownloadInfo);
                infos.remove(path);
                peer.pendingVideoDownloadInfo = infos;
            } else {
                peer.pendingVideoUploads = current;
            }
        }
    }

    private void skipFully(DataInputStream input, long bytes, IdleSocketGuard guard) throws IOException {
        byte[] buffer = new byte[8192];
        long remaining = bytes;
        while (remaining > 0L) {
            int n = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
            if (n < 0) throw new EOFException("Unexpected end of asset stream");
            remaining -= n;
            guard.touch();
        }
    }

    private boolean syncPeerViaGatt(BluetoothDevice dev) {
        if (dev == null || !gattClientGate.tryAcquire()) return false;
        try {
            byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
            byte[] response = callPeerGatt(dev, "POST", "/_mesh/sync", myBundle);
            if (response == null || response.length == 0) return false;
            JSONObject remoteRoot = new JSONObject(new String(response, StandardCharsets.UTF_8));
            Map<String, AssetInfo> remoteManifest = parseAssetManifest(remoteRoot);
            if (!mergeMeshBundle(remoteRoot.toString())) return false;
            JSONArray requestedByRemote = remoteRoot.optJSONArray("_requestedAssets");
            List<String> serverNeeded = new ArrayList<>();
            if (requestedByRemote != null) {
                for (int i = 0; i < Math.min(requestedByRemote.length(), MAX_SYNC_ASSETS); i++) {
                    String path = requestedByRemote.optString(i, "");
                    if (isSafeRelativeAssetPath(path)) serverNeeded.add(path);
                }
            }
            boolean allTransfersOk = true;
            for (String relativePath : getMissingAssetPaths(remoteRoot)) {
                String[] parts = relativePath.split("/", 2);
                AssetInfo expected = remoteManifest.get(relativePath);
                if (expected != null && expected.length > MAX_GATT_REQUEST_BYTES) {
                    allTransfersOk = false;
                    continue;
                }
                byte[] data = callPeerGatt(dev, "GET", "/_mesh/file?folder=" + parts[0]
                        + "&name=" + Uri.encode(parts[1]), new byte[0]);
                if (data == null || data.length == 0 || data.length > MAX_GATT_REQUEST_BYTES
                        || (expected != null && data.length != expected.length)) {
                    allTransfersOk = false;
                    continue;
                }
                File dir = new File(siteRoot, parts[0]);
                if (!dir.exists() && !dir.mkdirs()) { allTransfersOk = false; continue; }
                File dest = new File(dir, parts[1]);
                File tmp = new File(dir, parts[1] + ".part." + nodeId + "." + transferSequence.incrementAndGet());
                ReentrantLock lock = assetLock(relativePath);
                lock.lock();
                String videoKey = beginVideoTransfer(parts[0], parts[1], data.length);
                boolean saved = false;
                try {
                    try (OutputStream output = new BufferedOutputStream(new FileOutputStream(tmp))) {
                        output.write(data);
                    }
                    if (tmp.length() == data.length
                            && (expected == null || computeFileCrc32(tmp) == expected.crc32)
                            && replaceFileAtomically(tmp, dest)) {
                        saved = true;
                        fileDigestCache.remove(relativePath);
                        markStateDirty();
                    }
                } finally {
                    finishVideoTransfer(videoKey);
                    if (!saved) tmp.delete();
                    lock.unlock();
                }
                if (!saved) allTransfersOk = false;
            }

            for (String relativePath : serverNeeded) {
                String[] parts = relativePath.split("/", 2);
                File source = new File(new File(siteRoot, parts[0]), parts[1]);
                if (!source.isFile() || source.length() <= 0L || source.length() > MAX_GATT_REQUEST_BYTES) {
                    allTransfersOk = false;
                    continue;
                }
                byte[] data = readBytes(new FileInputStream(source));
                byte[] result = callPeerGatt(dev, "POST", "/_mesh/file?folder=" + parts[0]
                        + "&name=" + Uri.encode(parts[1]), data);
                if (result == null || result.length == 0) allTransfersOk = false;
            }
            return allTransfersOk;
        } catch (Exception e) {
            recordError("GATT", e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
            return false;
        } finally {
            gattClientGate.release();
        }
    }

    private List<String> getReferencedAssetPaths() {
        TreeSet<String> paths = new TreeSet<>();
        dbLock.lock();
        try {
            collectReferencedFromCol("videos", "thumbName", "media", paths);
            collectReferencedFromCol("posts", "imageName", "social", paths);
            collectReferencedFromCol("videos", "fileName", "media", paths);
            collectReferencedFromCol("files", "fileName", "vault", paths);
        } finally {
            dbLock.unlock();
        }
        return new ArrayList<>(paths);
    }

    private void collectReferencedFromCol(String col, String keyField, String folder, Set<String> out) {
        try {
            JSONArray arr = new JSONArray(readDbRaw(col));
            for (int i = 0; i < arr.length(); i++) {
                JSONObject o = arr.optJSONObject(i);
                if (o == null || o.optBoolean("deleted", false)) continue;
                String fn = o.optString(keyField, "");
                if (fn.isEmpty()) continue;
                String safeName = safeAssetName(new File(fn).getName());
                if (safeName != null) out.add(folder + "/" + safeName);
            }
        } catch (JSONException ignored) {}
    }

    private List<String> getMissingAssetPaths() {
        List<String> missing = new ArrayList<>();
        for (String relativePath : getReferencedAssetPaths()) {
            String[] parts = relativePath.split("/", 2);
            if (parts.length != 2) continue;
            File f = new File(new File(siteRoot, parts[0]), parts[1]);
            if (!f.isFile() || f.length() <= 0L) missing.add(relativePath);
        }
        return missing;
    }

    // --- BLE GATT Fallback Engine ---
    private synchronized void handleGattRequest(BluetoothDevice caller, int reqId, byte[] raw) {
        if (gattServer == null || respChar == null || !hasBlePermissions()) return;
        int nl1 = -1, nl2 = -1;
        for (int i = 0; i < raw.length; i++) {
            if (raw[i] == (byte) '\n') {
                if (nl1 < 0) nl1 = i;
                else { nl2 = i; break; }
            }
        }
        if (nl2 < 0) return;

        String method = new String(raw, 0, nl1, StandardCharsets.UTF_8).trim();
        String path   = new String(raw, nl1 + 1, nl2 - nl1 - 1, StandardCharsets.UTF_8).trim();
        byte[] body   = Arrays.copyOfRange(raw, nl2 + 1, raw.length);

        byte[] resp = execMeshInternal(method, path, body);

        int mtu = peerMtu.getOrDefault(caller.getAddress(), 23);
        int chunk = Math.max(8, Math.min(480, mtu - 16));
        int total = Math.max(1, (int) Math.ceil((double) resp.length / chunk));
        Semaphore notifyAck = notifyAckByDevice.computeIfAbsent(caller.getAddress(), k -> new Semaphore(0));
        notifyAck.drainPermits();

        for (int i = 0; i < total; i++) {
            int off = i * chunk, len = Math.min(chunk, resp.length - off);
            ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
            pkt.putInt(reqId).putInt(i).putInt(total).put(resp, off, len);
            byte[] packetBytes = pkt.array();
            try {
                boolean queued;
                if (Build.VERSION.SDK_INT >= 33) {
                    queued = (gattServer.notifyCharacteristicChanged(caller, respChar, false, packetBytes) == BluetoothStatusCodes.SUCCESS);
                } else {
                    respChar.setValue(packetBytes);
                    queued = gattServer.notifyCharacteristicChanged(caller, respChar, false);
                }
                if (!queued) break;
                if (!notifyAck.tryAcquire(2, TimeUnit.SECONDS)) break;
            } catch (Exception ignored) { break; }
        }
    }

    private byte[] execMeshInternal(String method, String rawPath, byte[] body) {
        String path = Uri.decode(rawPath);
        String query = "";
        int q = path.indexOf('?');
        if (q >= 0) { query = path.substring(q + 1); path = path.substring(0, q); }

        if (path.equals("/_mesh/sync")) {
            JSONObject incoming = null;
            if ("POST".equals(method) && body != null && body.length > 0
                    && body.length <= MAX_MESH_BUNDLE_BYTES) {
                try {
                    incoming = new JSONObject(new String(body, StandardCharsets.UTF_8));
                    if (!mergeMeshBundle(incoming.toString())) return new byte[0];
                    markStateDirty();
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                } catch (JSONException e) {
                    recordError("GATT_SYNC", "Invalid bundle: " + e.getMessage());
                    return new byte[0];
                }
            }
            try {
                String builtBundle = buildMeshBundle();
                if (builtBundle.isEmpty()) return new byte[0];
                JSONObject outgoing = new JSONObject(builtBundle);
                if (incoming != null) {
                    JSONArray requested = new JSONArray();
                    for (String relativePath : getMissingAssetPaths(incoming)) {
                        if (requested.length() >= MAX_SYNC_ASSETS) break;
                        requested.put(relativePath);
                    }
                    outgoing.put("_requestedAssets", requested);
                }
                return outgoing.toString().getBytes(StandardCharsets.UTF_8);
            } catch (JSONException e) {
                return new byte[0];
            }
        }
        if (path.equals("/_mesh/file")) {
            String name = "", folder = "media";
            for (String kv : query.split("&")) {
                if (kv.startsWith("name=")) name = safeAssetName(Uri.decode(kv.substring(5)));
                if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
            }
            if (!isAllowedAssetFolder(folder) || !isSafeAssetName(name)) return new byte[0];
            String relativePath = folder + "/" + name;
            File file = new File(new File(siteRoot, folder), name);
            if ("GET".equals(method)) {
                if (!file.isFile() || file.length() <= 0L || file.length() > MAX_GATT_REQUEST_BYTES) return new byte[0];
                try { return readBytes(new FileInputStream(file)); } catch (Exception ignored) { return new byte[0]; }
            }
            if ("POST".equals(method) && body != null && body.length > 0
                    && body.length <= MAX_GATT_REQUEST_BYTES) {
                ReentrantLock lock = assetLock(relativePath);
                lock.lock();
                File tmp = new File(file.getParentFile(), name + ".part." + nodeId + "." + transferSequence.incrementAndGet());
                try {
                    try (FileOutputStream output = new FileOutputStream(tmp)) {
                        output.write(body);
                        output.getFD().sync();
                    }
                    if (tmp.length() == body.length && replaceFileAtomically(tmp, file)) {
                        fileDigestCache.remove(relativePath);
                        markStateDirty();
                        return "OK".getBytes(StandardCharsets.UTF_8);
                    }
                } catch (IOException e) {
                    recordError("GATT_FILE", e.getMessage());
                } finally {
                    if (tmp.exists()) tmp.delete();
                    lock.unlock();
                }
            }
            return new byte[0];
        }
        return new byte[0];
    }

    private void onGattPacket(BluetoothGatt g, int reqId, int[] expected, long[] receivedBytes,
                              Map<Integer, byte[]> parts, CompletableFuture<byte[]> future, byte[] v) {
        if (v == null || v.length < 12 || v.length > 512 || future.isDone()) return;
        ByteBuffer b = ByteBuffer.wrap(v).order(ByteOrder.LITTLE_ENDIAN);
        if (b.getInt(0) != reqId) return;
        int idx = b.getInt(4);
        int total = b.getInt(8);
        if (idx < 0 || total <= 0 || total > MAX_GATT_REQUEST_PARTS || idx >= total
                || (expected[0] != -1 && expected[0] != total)) {
            future.complete(new byte[0]);
            try { g.disconnect(); } catch (SecurityException ignored) {}
            return;
        }
        expected[0] = total;
        byte[] chunk = Arrays.copyOfRange(v, 12, v.length);
        byte[] previous = parts.put(idx, chunk);
        if (previous != null) receivedBytes[0] -= previous.length;
        receivedBytes[0] += chunk.length;
        if (receivedBytes[0] > MAX_GATT_REQUEST_BYTES) {
            future.complete(new byte[0]);
            try { g.disconnect(); } catch (SecurityException ignored) {}
            return;
        }
        if (parts.size() == total) {
            ByteArrayOutputStream out = new ByteArrayOutputStream((int) receivedBytes[0]);
            for (int i = 0; i < total; i++) {
                byte[] part = parts.get(i);
                if (part == null) {
                    future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                out.write(part, 0, part.length);
            }
            future.complete(out.toByteArray());
            try { g.disconnect(); } catch (SecurityException ignored) {}
        }
    }

    private byte[] callPeerGatt(BluetoothDevice dev, String method, String path, byte[] body) {
        if (dev == null || body == null) return new byte[0];
        byte[] header = (method + "\n" + path + "\n").getBytes(StandardCharsets.UTF_8);
        if ((long) header.length + body.length > MAX_GATT_REQUEST_BYTES) return new byte[0];
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        int reqId = 100000 + secureRandom.nextInt(99999999);
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
        final int[] expected = new int[]{-1};
        final long[] receivedBytes = new long[]{0L};
        final int[] chunkSz = new int[]{18};
        final Semaphore writeAck = new Semaphore(0);
        final long connectStartedMs = System.currentTimeMillis();

        BluetoothGattCallback cb = new BluetoothGattCallback() {
            @Override
            public void onConnectionStateChange(BluetoothGatt g, int status, int newState) {
                try {
                    if (newState == BluetoothProfile.STATE_CONNECTED && status == BluetoothGatt.GATT_SUCCESS) {
                        // Brief settle delay prevents LL control PDU collision (status=19) on Samsung/Qualcomm BLE stacks
                        socketWatchdog.schedule(() -> {
                            try { g.requestMtu(512); } catch (SecurityException ignored) {}
                        }, 150, TimeUnit.MILLISECONDS);
                    } else {
                        long elapsed = System.currentTimeMillis() - connectStartedMs;
                        if (status != BluetoothGatt.GATT_SUCCESS) {
                            String detail = "status=" + status + " (" + explainGattDisconnectStatus(status)
                                    + "), state=" + newState + ", after=" + elapsed + "ms";
                            if (!future.isDone()) recordError("GATT", "Connection ended " + detail);
                            else logEvent("GATT", "Link closed after request completion (" + detail + ")");
                        } else {
                            logEvent("GATT", "Disconnected (state=" + newState + ", after=" + elapsed + "ms)");
                        }
                        if (!future.isDone()) future.complete(new byte[0]);
                        g.close();
                    }
                } catch (SecurityException ignored) {
                    if (!future.isDone()) future.complete(new byte[0]);
                }
            }

            @Override
            public void onMtuChanged(BluetoothGatt g, int mtu, int status) {
                chunkSz[0] = Math.max(8, Math.min(480, mtu - 16));
                try { g.discoverServices(); } catch (SecurityException ignored) {}
            }

            @Override
            public void onServicesDiscovered(BluetoothGatt g, int status) {
                BluetoothGattService svc = (status == BluetoothGatt.GATT_SUCCESS) ? g.getService(SERVICE_UUID) : null;
                if (svc == null) {
                    recordError("GATT", "Service 0xCAFE not found (status=" + status + ")");
                    if (!future.isDone()) future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                try {
                    g.requestConnectionPriority(BluetoothGatt.CONNECTION_PRIORITY_HIGH);
                } catch (SecurityException ignored) {}

                BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                try {
                    g.setCharacteristicNotification(cResp, true);
                    BluetoothGattDescriptor d = cResp.getDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
                    if (Build.VERSION.SDK_INT >= 33) {
                        g.writeDescriptor(d, BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE);
                    } else {
                        d.setValue(BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE);
                        g.writeDescriptor(d);
                    }
                } catch (SecurityException ignored) {}
            }

            @Override
            public void onDescriptorWrite(BluetoothGatt g, BluetoothGattDescriptor d, int status) {
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    if (!future.isDone()) future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                try {
                    gattWriteExecutor.execute(() -> {
                        try {
                            BluetoothGattService service = g.getService(SERVICE_UUID);
                            BluetoothGattCharacteristic requestCharacteristic = service == null ? null : service.getCharacteristic(REQ_UUID);
                            if (requestCharacteristic == null) { future.complete(new byte[0]); return; }
                            byte[] full = new byte[header.length + body.length];
                            System.arraycopy(header, 0, full, 0, header.length);
                            System.arraycopy(body, 0, full, header.length, body.length);
                            int totalParts = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                            for (int i = 0; i < totalParts && !future.isDone(); i++) {
                                int offset = i * chunkSz[0], length = Math.min(chunkSz[0], full.length - offset);
                                ByteBuffer packet = ByteBuffer.allocate(12 + length).order(ByteOrder.LITTLE_ENDIAN);
                                packet.putInt(reqId).putInt(i).putInt(totalParts).put(full, offset, length);
                                byte[] packetBytes = packet.array();
                                writeAck.drainPermits();
                                boolean queued;
                                if (Build.VERSION.SDK_INT >= 33) {
                                    queued = (g.writeCharacteristic(requestCharacteristic, packetBytes, BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT) == BluetoothStatusCodes.SUCCESS);
                                } else {
                                    requestCharacteristic.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT);
                                    requestCharacteristic.setValue(packetBytes);
                                    queued = g.writeCharacteristic(requestCharacteristic);
                                }
                                if (!queued || !writeAck.tryAcquire(3, TimeUnit.SECONDS)) {
                                    future.complete(new byte[0]);
                                    break;
                                }
                            }
                        } catch (Exception ignored) {
                            future.complete(new byte[0]);
                        }
                    });
                } catch (RejectedExecutionException busy) {
                    future.complete(new byte[0]);
                }
            }

            @Override
            public void onCharacteristicWrite(BluetoothGatt g, BluetoothGattCharacteristic c, int status) {
                writeAck.release();
            }

            @Override
            public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c) {
                onGattPacket(g, reqId, expected, receivedBytes, parts, future, c.getValue());
            }

            @Override
            public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c, byte[] value) {
                onGattPacket(g, reqId, expected, receivedBytes, parts, future, value);
            }
        };

        BluetoothGatt gatt = null;
        try {
            if (Build.VERSION.SDK_INT >= 23) {
                gatt = dev.connectGatt(this, false, cb, BluetoothDevice.TRANSPORT_LE);
            } else {
                gatt = dev.connectGatt(this, false, cb);
            }
            return future.get(25, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (e instanceof TimeoutException) recordError("GATT", "Request timed out after 25s");
            return new byte[0];
        } finally {
            if (gatt != null) {
                try { gatt.disconnect(); gatt.close(); } catch (SecurityException ignored) {}
            }
        }
    }

    // --- Native org.json CRDT Database Engine ---
    private String mergeCollectionJson(String localJson, String incJson, String keyField) {
        try {
            JSONArray locArr = new JSONArray(localJson);
            JSONArray incArr = new JSONArray(incJson);
            Map<String, JSONObject> map = new TreeMap<>();

            for (int i = 0; i < locArr.length(); i++) {
                JSONObject o = locArr.optJSONObject(i);
                if (o == null) continue;
                String k = stableRecordKey(o, keyField, i);
                JSONObject existing = map.get(k);
                map.put(k, existing == null ? normalizeRecord(o) : mergeRecord(existing, o));
            }

            for (int i = 0; i < incArr.length(); i++) {
                JSONObject inc = incArr.optJSONObject(i);
                if (inc == null) continue;
                String k = stableRecordKey(inc, keyField, i);
                JSONObject existing = map.get(k);
                if (existing == null) {
                    map.put(k, normalizeRecord(inc));
                } else {
                    map.put(k, mergeRecord(existing, inc));
                }
            }

            JSONArray out = new JSONArray();
            for (JSONObject obj : map.values()) out.put(obj);
            return out.toString();
        } catch (JSONException e) {
            recordError("JSON_MERGE", e.getMessage());
            return localJson;
        }
    }

    private String stableRecordKey(JSONObject object, String keyField, int fallbackIndex) {
        String key = object.optString(keyField, "").trim();
        if (!key.isEmpty() && !"null".equalsIgnoreCase(key)) return key;
        return "_anon_" + sha256Hex(normalizeRecord(object).toString()).substring(0, 24);
    }

    private JSONObject mergeRecord(JSONObject a, JSONObject b) {
        long ta = a.optLong("updatedAt", 0L);
        long tb = b.optLong("updatedAt", 0L);
        boolean bWins = tb > ta || (tb == ta && sha256Hex(b.toString()).compareTo(sha256Hex(a.toString())) >= 0);
        JSONObject winner = bWins ? b : a;
        JSONObject loser  = bWins ? a : b;

        try {
            // A profile edit may contain only public fields; never let it erase the
            // credential verifier while the same account record is merging.
            for (String protectedField : new String[]{"passwordSalt", "passwordHash"}) {
                if (!winner.has(protectedField) && loser.has(protectedField)) {
                    winner.put(protectedField, loser.optString(protectedField, ""));
                }
            }
            if (winner.has("passwordHash")) winner.remove("p");
            else if (!winner.has("p") && loser.has("p")) winner.put("p", loser.optString("p", ""));

            mergeLikeState(a, b, winner);
            mergeCommentState(a, b, winner);
        } catch (JSONException ignored) {}
        return normalizeRecord(winner);
    }

    private void mergeLikeState(JSONObject a, JSONObject b, JSONObject target) throws JSONException {
        Map<String, JSONObject> merged = new TreeMap<>();
        mergeLikeOpsFrom(a, merged);
        mergeLikeOpsFrom(b, merged);
        mergeLegacyLikes(a, merged);
        mergeLegacyLikes(b, merged);
        JSONArray ops = new JSONArray();
        JSONArray active = new JSONArray();
        for (Map.Entry<String, JSONObject> entry : merged.entrySet()) {
            JSONObject op = entry.getValue();
            ops.put(op);
            if (op.optBoolean("liked", false)) active.put(entry.getKey());
        }
        target.put("likeOps", ops);
        target.put("likes", active);
    }

    private void mergeLikeOpsFrom(JSONObject source, Map<String, JSONObject> target) {
        JSONArray ops = source.optJSONArray("likeOps");
        if (ops == null) return;
        for (int i = 0; i < ops.length(); i++) {
            JSONObject op = ops.optJSONObject(i);
            if (op == null) continue;
            String username = op.optString("u", "").trim();
            if (username.isEmpty()) continue;
            mergeLikeCandidate(username, op, target);
        }
    }

    private void mergeLegacyLikes(JSONObject source, Map<String, JSONObject> target) {
        JSONArray likes = source.optJSONArray("likes");
        if (likes == null) return;
        Set<String> hasExplicitState = new HashSet<>();
        JSONArray ops = source.optJSONArray("likeOps");
        if (ops != null) {
            for (int i = 0; i < ops.length(); i++) {
                JSONObject op = ops.optJSONObject(i);
                if (op != null) hasExplicitState.add(op.optString("u", ""));
            }
        }
        long version = source.optLong("updatedAt", 0L);
        for (int i = 0; i < likes.length(); i++) {
            String username = likes.optString(i, "").trim();
            if (username.isEmpty() || hasExplicitState.contains(username)) continue;
            JSONObject op = new JSONObject();
            try {
                op.put("u", username);
                op.put("liked", true);
                op.put("updatedAt", version);
            } catch (JSONException ignored) {}
            mergeLikeCandidate(username, op, target);
        }
    }

    private void mergeLikeCandidate(String username, JSONObject candidate, Map<String, JSONObject> target) {
        JSONObject current = target.get(username);
        if (current == null) {
            target.put(username, candidate);
            return;
        }
        long currentAt = current.optLong("updatedAt", 0L);
        long candidateAt = candidate.optLong("updatedAt", 0L);
        if (candidateAt > currentAt || (candidateAt == currentAt
                && sha256Hex(candidate.toString()).compareTo(sha256Hex(current.toString())) > 0)) {
            target.put(username, candidate);
        }
    }

    private JSONObject applyPostLike(String postId, String username, boolean liked) {
        JSONObject result = new JSONObject();
        String normalizedUser = username == null ? "" : username.trim().toLowerCase(Locale.US);
        String normalizedPostId = postId == null ? "" : postId.trim();
        if (normalizedPostId.isEmpty() || normalizedPostId.length() > 160
                || !normalizedUser.matches("[a-z0-9_]{3,24}")) {
            try { result.put("ok", false); result.put("error", "Invalid post or account. Refresh BlueGram and try again."); }
            catch (JSONException ignored) {}
            return result;
        }

        boolean updated = false;
        dbLock.lock();
        try {
            JSONArray posts = new JSONArray(readDbRaw("posts"));
            for (int i = 0; i < posts.length(); i++) {
                JSONObject stored = posts.optJSONObject(i);
                if (stored == null || !normalizedPostId.equals(stored.optString("id", ""))
                        || stored.optBoolean("deleted", false)) continue;

                // Work on independent JSON objects: mergeLikeState builds its result
                // from both inputs, and mutating a source object while merging made
                // this endpoint needlessly fragile when a post had old like data.
                JSONObject current = new JSONObject(stored.toString());
                JSONObject incoming = new JSONObject();
                JSONArray currentOps = current.optJSONArray("likeOps");
                long previousVersion = current.optLong("updatedAt", 0L);
                if (currentOps != null) {
                    for (int j = 0; j < currentOps.length(); j++) {
                        JSONObject op = currentOps.optJSONObject(j);
                        if (op != null && normalizedUser.equals(op.optString("u", ""))) {
                            previousVersion = Math.max(previousVersion, op.optLong("updatedAt", 0L));
                        }
                    }
                }
                long operationVersion = Math.max(System.currentTimeMillis(), previousVersion + 1L);
                JSONObject operation = new JSONObject();
                operation.put("u", normalizedUser);
                operation.put("liked", liked);
                operation.put("updatedAt", operationVersion);
                incoming.put("likeOps", new JSONArray().put(operation));
                incoming.put("likes", new JSONArray());

                JSONObject merged = new JSONObject(current.toString());
                mergeLikeState(current, incoming, merged);
                merged.put("updatedAt", Math.max(operationVersion, current.optLong("updatedAt", 0L) + 1L));
                posts.put(i, normalizeRecord(merged));
                String committed = posts.toString();
                if (!writeDbRaw("posts", committed)) {
                    result.put("ok", false);
                    result.put("error", "BlueGram couldn't save this like on the device. Please retry.");
                    return result;
                }

                JSONArray savedLikes = posts.optJSONObject(i).optJSONArray("likes");
                if (savedLikes == null) savedLikes = new JSONArray();
                result.put("ok", true);
                result.put("liked", liked);
                result.put("likes", savedLikes);
                result.put("likeCount", savedLikes.length());
                result.put("postId", normalizedPostId);
                updated = true;
                break;
            }
            if (!updated) {
                result.put("ok", false);
                result.put("error", "This post is no longer available on this device. Refresh BlueGram and try again.");
            }
        } catch (Exception e) {
            try { result.put("ok", false); result.put("error", "BlueGram couldn't update the like. Please retry."); }
            catch (JSONException ignored) {}
            logEvent("LIKE", "Like update failed (" + e.getClass().getSimpleName() + ")");
        } finally {
            dbLock.unlock();
        }
        if (updated) {
            updateBeaconAdvertisement(computeStateFingerprint(), false);
            triggerInstantSync(false);
        }
        return result;
    }

    private void mergeCommentState(JSONObject a, JSONObject b, JSONObject target) throws JSONException {
        Map<String, JSONObject> merged = new TreeMap<>();
        mergeCommentsFrom(a.optJSONArray("comments"), merged);
        mergeCommentsFrom(b.optJSONArray("comments"), merged);
        if (a.has("comments") || b.has("comments")) {
            JSONArray comments = new JSONArray();
            for (JSONObject comment : merged.values()) comments.put(comment);
            target.put("comments", comments);
        }
    }

    private void mergeCommentsFrom(JSONArray source, Map<String, JSONObject> target) {
        if (source == null) return;
        for (int i = 0; i < source.length(); i++) {
            JSONObject comment = source.optJSONObject(i);
            if (comment == null) continue;
            String key = commentStableKey(comment, i);
            JSONObject current = target.get(key);
            if (current == null) {
                target.put(key, comment);
            } else {
                long currentAt = current.optLong("updatedAt", 0L);
                long candidateAt = comment.optLong("updatedAt", 0L);
                if (candidateAt > currentAt || (candidateAt == currentAt
                        && sha256Hex(comment.toString()).compareTo(sha256Hex(current.toString())) > 0)) {
                    target.put(key, comment);
                }
            }
        }
    }

    private String commentStableKey(JSONObject comment, int index) {
        String id = comment.optString("cid", "").trim();
        if (!id.isEmpty()) return id;
        return "_anon_comment_" + sha256Hex(comment.toString()).substring(0, 24);
    }

    private JSONObject normalizeRecord(JSONObject source) {
        try {
            JSONObject out = new JSONObject(source.toString());
            JSONArray likesIn = out.optJSONArray("likes");
            if (likesIn != null) {
                TreeSet<String> likes = new TreeSet<>();
                for (int i = 0; i < likesIn.length(); i++) {
                    String username = likesIn.optString(i, "").trim();
                    if (!username.isEmpty()) likes.add(username);
                }
                JSONArray likesOut = new JSONArray();
                for (String like : likes) likesOut.put(like);
                out.put("likes", likesOut);
            }

            JSONArray commentsIn = out.optJSONArray("comments");
            if (commentsIn != null) {
                Map<String, JSONObject> comments = new TreeMap<>();
                mergeCommentsFrom(commentsIn, comments);
                JSONArray commentsOut = new JSONArray();
                for (JSONObject comment : comments.values()) commentsOut.put(comment);
                out.put("comments", commentsOut);
            }
            return out;
        } catch (JSONException e) {
            return source;
        }
    }

    private String readDbRaw(String col) {
        dbLock.lock();
        try {
            File db = new File(new File(siteRoot, "_db"), col + ".json");
            if (!db.exists()) return "[]";
            String s = new String(readBytes(new FileInputStream(db)), StandardCharsets.UTF_8).trim();
            return s.startsWith("[") ? s : "[]";
        } catch (Exception e) {
            return "[]";
        } finally {
            dbLock.unlock();
        }
    }

    private boolean writeDbRaw(String col, String json) {
        dbLock.lock();
        try {
            File db = new File(new File(siteRoot, "_db"), col + ".json");
            if (db.isFile() && readDbRaw(col).equals(json)) return true;
            File tmp = new File(new File(siteRoot, "_db"), col + ".tmp");
            try (FileOutputStream fos = new FileOutputStream(tmp)) {
                fos.write(json.getBytes(StandardCharsets.UTF_8));
                fos.getFD().sync();
            }
            if (!replaceFileAtomically(tmp, db)) {
                tmp.delete();
                recordError("DB_WRITE", "Could not atomically replace " + db.getName());
                return false;
            }
            markStateDirty();
            return true;
        } catch (IOException e) {
            recordError("DB_WRITE", e.getMessage());
            return false;
        } finally {
            dbLock.unlock();
        }
    }

    private static String bytesToHex(byte[] bytes) {
        StringBuilder out = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) out.append(String.format(Locale.US, "%02x", value & 0xff));
        return out.toString();
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((value == null ? "" : value).getBytes(StandardCharsets.UTF_8));
            return bytesToHex(digest);
        } catch (Exception e) {
            return "";
        }
    }

    private static byte[] hexToBytes(String value) {
        if (value == null || (value.length() & 1) != 0) return new byte[0];
        byte[] out = new byte[value.length() / 2];
        try {
            for (int i = 0; i < out.length; i++) out[i] = (byte) Integer.parseInt(value.substring(i * 2, i * 2 + 2), 16);
            return out;
        } catch (RuntimeException e) {
            return new byte[0];
        }
    }

    private String passwordSaltForUser(String username) throws Exception {
        String normalized = username == null ? "" : username.trim().toLowerCase(Locale.US);
        byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(("BlueNet-account-salt-v1:" + normalized).getBytes(StandardCharsets.UTF_8));
        return bytesToHex(Arrays.copyOf(digest, 16));
    }

    private String derivePasswordHash(String passcode, String saltHex) throws Exception {
        if (passcode == null || saltHex == null) return "";
        PBEKeySpec spec = new PBEKeySpec(passcode.toCharArray(), hexToBytes(saltHex), PASSWORD_HASH_ITERATIONS, 256);
        try {
            byte[] encoded = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded();
            return bytesToHex(encoded);
        } finally {
            spec.clearPassword();
        }
    }

    private void ensureLegacyPasswordMigration() {
        if (legacyPasswordMigrationDone) return;
        synchronized (passwordMigrationLock) {
            if (legacyPasswordMigrationDone) return;
            boolean migrationSucceeded = true;
            try {
                JSONArray users = new JSONArray(readDbRaw("users"));
                boolean changed = false;
                for (int i = 0; i < users.length(); i++) {
                    JSONObject user = users.optJSONObject(i);
                    if (user == null) continue;
                    if (user.optString("passwordHash", "").isEmpty()) {
                        String legacy = user.optString("p", "");
                        if (!legacy.isEmpty()) {
                            String salt = passwordSaltForUser(user.optString("u", ""));
                            user.put("passwordSalt", salt);
                            user.put("passwordHash", derivePasswordHash(legacy, salt));
                            changed = true;
                        }
                    }
                    if (user.has("p")) {
                        user.remove("p");
                        changed = true;
                    }
                }
                if (changed && !writeDbRaw("users", users.toString())) migrationSucceeded = false;
                if (changed && migrationSucceeded) {
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                    triggerInstantSync(false);
                }
            } catch (Exception e) {
                migrationSucceeded = false;
                recordError("AUTH_MIGRATE", e.getClass().getSimpleName());
            } finally {
                legacyPasswordMigrationDone = migrationSucceeded;
            }
        }
    }

    private JSONObject publicUser(JSONObject user) {
        JSONObject copy;
        try { copy = new JSONObject(user.toString()); }
        catch (JSONException e) { return new JSONObject(); }
        copy.remove("p");
        copy.remove("passwordSalt");
        copy.remove("passwordHash");
        return copy;
    }

    private JSONArray publicUsersJson() {
        ensureLegacyPasswordMigration();
        JSONArray result = new JSONArray();
        try {
            JSONArray users = new JSONArray(readDbRaw("users"));
            for (int i = 0; i < users.length(); i++) {
                JSONObject user = users.optJSONObject(i);
                if (user != null) result.put(publicUser(user));
            }
        } catch (JSONException ignored) {}
        return result;
    }

    private JSONObject authenticateUser(JSONObject request) {
        JSONObject result = new JSONObject();
        try {
            String username = request.optString("u", "").trim().toLowerCase(Locale.US);
            String passcode = request.optString("p", "");
            if (!username.matches("[a-z0-9_]{3,24}") || passcode.length() < 4 || passcode.length() > 128) {
                result.put("ok", false);
                result.put("error", "Use a 3–24 character username and a 4–128 character passcode.");
                return result;
            }
            ensureLegacyPasswordMigration();
            JSONArray users = new JSONArray(readDbRaw("users"));
            JSONObject found = null;
            int foundIndex = -1;
            for (int i = 0; i < users.length(); i++) {
                JSONObject candidate = users.optJSONObject(i);
                if (candidate != null && username.equals(candidate.optString("u", ""))) {
                    found = candidate;
                    foundIndex = i;
                    break;
                }
            }
            if (found == null) {
                String salt = passwordSaltForUser(username);
                JSONObject user = new JSONObject();
                user.put("u", username);
                user.put("passwordSalt", salt);
                user.put("passwordHash", derivePasswordHash(passcode, salt));
                user.put("displayName", username);
                user.put("badge", "Member");
                user.put("bio", "BlueNet Member");
                user.put("color", "#3fb950");
                user.put("updatedAt", System.currentTimeMillis());
                boolean saved = writeDbRaw("users", mergeCollectionJson(users.toString(), "[" + user.toString() + "]", "u"));
                if (!saved) {
                    result.put("ok", false);
                    result.put("error", "Could not save account on this device.");
                    return result;
                }
                updateBeaconAdvertisement(computeStateFingerprint(), false);
                triggerInstantSync(false);
                result.put("ok", true);
                result.put("user", publicUser(user));
                return result;
            }
            String salt = found.optString("passwordSalt", "");
            String expected = found.optString("passwordHash", "");
            if (salt.isEmpty() || expected.isEmpty()) {
                result.put("ok", false);
                result.put("error", "This account has no usable passcode verifier. Update it on a trusted device.");
                return result;
            }
            String actual = derivePasswordHash(passcode, salt);
            boolean valid = MessageDigest.isEqual(expected.getBytes(StandardCharsets.US_ASCII), actual.getBytes(StandardCharsets.US_ASCII));
            result.put("ok", valid);
            if (valid) result.put("user", publicUser(found));
            else result.put("error", "Incorrect username or passcode.");
            return result;
        } catch (Exception e) {
            try { result.put("ok", false); result.put("error", "Authentication failed."); } catch (JSONException ignored) {}
            recordError("AUTH", e.getClass().getSimpleName());
            return result;
        }
    }

    private static String manifestKey(String collection, String key) {
        return collection.length() + ":" + collection + key;
    }

    private JSONObject newMeshRoot() throws JSONException {
        JSONObject root = new JSONObject();
        for (String collection : new String[]{"users", "posts", "videos", "files", "tools", "bulletins"}) {
            root.put(collection, new JSONArray());
        }
        root.put("_protocol", 5);
        root.put("_originNodeId", nodeId);
        root.put("_stateHash", Integer.toHexString(computeStateFingerprint()));
        return root;
    }

    private JSONArray buildRecordManifest() throws JSONException {
        JSONArray manifest = new JSONArray();
        String[] collections = {"users", "posts", "videos", "files", "tools", "bulletins"};
        for (String collection : collections) {
            String keyField = "users".equals(collection) ? "u" : "id";
            JSONArray records = new JSONArray(mergeCollectionJson("[]", readDbRaw(collection), keyField));
            for (int i = 0; i < records.length(); i++) {
                JSONObject record = records.optJSONObject(i);
                if (record == null) continue;
                JSONObject item = new JSONObject();
                item.put("c", collection);
                item.put("k", stableRecordKey(record, keyField, i));
                item.put("v", record.optLong("updatedAt", 0L));
                item.put("h", sha256Hex(record.toString()));
                manifest.put(item);
            }
            if (manifest.length() > 100000) {
                throw new JSONException("Record manifest exceeds 100,000 entries");
            }
        }
        return manifest;
    }

    private Map<String, RecordVersion> parseRecordManifest(JSONObject root) {
        Map<String, RecordVersion> result = new TreeMap<>();
        JSONArray manifest = root == null ? null : root.optJSONArray("_recordManifest");
        if (manifest == null) return result;
        int count = Math.min(manifest.length(), 100000);
        for (int i = 0; i < count; i++) {
            JSONObject item = manifest.optJSONObject(i);
            if (item == null) continue;
            String collection = item.optString("c", "");
            String key = item.optString("k", "");
            String digest = item.optString("h", "");
            if (!isMeshCollection(collection) || key.isEmpty() || digest.length() != 64) continue;
            result.put(manifestKey(collection, key),
                    new RecordVersion(item.optLong("v", 0L), digest));
        }
        return result;
    }

    private boolean isMeshCollection(String collection) {
        return "users".equals(collection) || "posts".equals(collection) || "videos".equals(collection)
                || "files".equals(collection) || "tools".equals(collection) || "bulletins".equals(collection);
    }

    private String buildMeshHello() {
        ensureLegacyPasswordMigration();
        try {
            JSONObject root = newMeshRoot();
            root.put("_recordManifest", buildRecordManifest());
            root.put("_assets", buildAssetManifest());
            String serialized = root.toString();
            if (serialized.getBytes(StandardCharsets.UTF_8).length > MAX_MESH_BUNDLE_BYTES) {
                recordError("SYNC_PLAN", "Hello manifest exceeds size limit");
                return "";
            }
            return serialized;
        } catch (Exception e) {
            recordError("SYNC_PLAN", "Could not build manifest: " + e.getClass().getSimpleName());
            return "";
        }
    }

    private List<String> serializeRecordBatches(List<RecordEnvelope> records) throws JSONException {
        List<String> batches = new ArrayList<>();
        List<RecordEnvelope> current = new ArrayList<>();
        int estimatedBytes = 0;
        long totalBytes = 0L;
        for (RecordEnvelope entry : records) {
            int cost = entry.record.toString().getBytes(StandardCharsets.UTF_8).length + 64;
            if (cost > MAX_SYNC_DELTA_BATCH_BYTES - 1024) {
                throw new JSONException("A single record exceeds the delta batch limit");
            }
            if (!current.isEmpty() && estimatedBytes + cost > MAX_SYNC_DELTA_BATCH_BYTES) {
                String batch = buildRecordBatch(current);
                totalBytes += batch.getBytes(StandardCharsets.UTF_8).length;
                if (totalBytes > MAX_SYNC_DELTA_TOTAL_BYTES) throw new JSONException("Sync delta exceeds total size limit");
                batches.add(batch);
                current.clear();
                estimatedBytes = 0;
                if (batches.size() >= MAX_SYNC_DELTA_BATCHES) throw new JSONException("Too many record batches");
            }
            current.add(entry);
            estimatedBytes += cost;
        }
        if (!current.isEmpty()) {
            String batch = buildRecordBatch(current);
            totalBytes += batch.getBytes(StandardCharsets.UTF_8).length;
            if (totalBytes > MAX_SYNC_DELTA_TOTAL_BYTES) throw new JSONException("Sync delta exceeds total size limit");
            batches.add(batch);
        }
        if (batches.size() > MAX_SYNC_DELTA_BATCHES) throw new JSONException("Too many record batches");
        return batches;
    }

    private String buildRecordBatch(List<RecordEnvelope> records) throws JSONException {
        JSONObject root = newMeshRoot();
        for (RecordEnvelope entry : records) {
            JSONArray collection = root.optJSONArray(entry.collection);
            collection.put(entry.record);
        }
        String serialized = root.toString();
        if (serialized.getBytes(StandardCharsets.UTF_8).length > MAX_MESH_BUNDLE_BYTES) {
            throw new JSONException("Record batch exceeds size limit");
        }
        return serialized;
    }

    private SyncPlan buildMeshSyncPlan(JSONObject remoteHello) throws JSONException {
        Map<String, RecordVersion> remoteVersions = parseRecordManifest(remoteHello);
        List<RecordEnvelope> outgoing = new ArrayList<>();
        JSONArray requestedByThisNode = new JSONArray();
        Set<String> localCompositeKeys = new HashSet<>();
        String[] collections = {"users", "posts", "videos", "files", "tools", "bulletins"};

        // One database pass builds the local key index and compares versions.
        for (String collection : collections) {
            String keyField = "users".equals(collection) ? "u" : "id";
            JSONArray localRecords = new JSONArray(mergeCollectionJson("[]", readDbRaw(collection), keyField));
            for (int i = 0; i < localRecords.length(); i++) {
                JSONObject local = localRecords.optJSONObject(i);
                if (local == null) continue;
                String key = stableRecordKey(local, keyField, i);
                String composite = manifestKey(collection, key);
                localCompositeKeys.add(composite);
                RecordVersion remote = remoteVersions.get(composite);
                if (remote == null) {
                    outgoing.add(new RecordEnvelope(collection, local));
                } else {
                    long localAt = local.optLong("updatedAt", 0L);
                    int comparison = Long.compare(localAt, remote.updatedAt);
                    if (comparison == 0) comparison = sha256Hex(local.toString()).compareTo(remote.digest);
                    if (comparison > 0) {
                        outgoing.add(new RecordEnvelope(collection, local));
                    } else if (comparison < 0) {
                        JSONObject request = new JSONObject();
                        request.put("c", collection);
                        request.put("k", key);
                        requestedByThisNode.put(request);
                    }
                }
            }
        }

        // Request remote-only records using the index; no repeated JSON reads/scans.
        for (String composite : remoteVersions.keySet()) {
            if (localCompositeKeys.contains(composite)) continue;
            for (String collection : collections) {
                String prefix = collection.length() + ":" + collection;
                if (!composite.startsWith(prefix)) continue;
                String key = composite.substring(prefix.length());
                if (key.isEmpty()) break;
                JSONObject request = new JSONObject();
                request.put("c", collection);
                request.put("k", key);
                requestedByThisNode.put(request);
                break;
            }
        }

        JSONObject control = newMeshRoot();
        control.put("_recordManifest", buildRecordManifest());
        control.put("_assets", buildAssetManifest());
        control.put("_requestedRecords", requestedByThisNode);
        List<String> batches = serializeRecordBatches(outgoing);
        String controlJson = control.toString();
        if (controlJson.getBytes(StandardCharsets.UTF_8).length > MAX_MESH_BUNDLE_BYTES) {
            throw new JSONException("Sync control manifest exceeds size limit");
        }
        return new SyncPlan(controlJson, batches);
    }

    private List<String> buildMeshRecordsForKeys(JSONArray requestedKeys) throws JSONException {
        if (requestedKeys == null || requestedKeys.length() == 0) return Collections.emptyList();
        Map<String, Set<String>> needed = new HashMap<>();
        for (int i = 0; i < Math.min(requestedKeys.length(), 100000); i++) {
            JSONObject request = requestedKeys.optJSONObject(i);
            if (request == null) continue;
            String collection = request.optString("c", "");
            String key = request.optString("k", "");
            if (!isMeshCollection(collection) || key.isEmpty()) continue;
            needed.computeIfAbsent(collection, ignored -> new HashSet<>()).add(key);
        }
        List<RecordEnvelope> records = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : needed.entrySet()) {
            String collection = entry.getKey();
            String keyField = "users".equals(collection) ? "u" : "id";
            JSONArray localRecords = new JSONArray(mergeCollectionJson("[]", readDbRaw(collection), keyField));
            for (int i = 0; i < localRecords.length(); i++) {
                JSONObject local = localRecords.optJSONObject(i);
                if (local == null) continue;
                if (entry.getValue().contains(stableRecordKey(local, keyField, i))) {
                    records.add(new RecordEnvelope(collection, local));
                }
            }
        }
        return serializeRecordBatches(records);
    }

    private String buildMeshBundle() {
        ensureLegacyPasswordMigration();
        JSONObject root = new JSONObject();
        dbLock.lock();
        try {
            root.put("users", new JSONArray(readDbRaw("users")));
            root.put("posts", new JSONArray(readDbRaw("posts")));
            root.put("videos", new JSONArray(readDbRaw("videos")));
            root.put("files", new JSONArray(readDbRaw("files")));
            root.put("tools", new JSONArray(readDbRaw("tools")));
            root.put("bulletins", new JSONArray(readDbRaw("bulletins")));
        } catch (JSONException e) {
            recordError("BUNDLE_BUILD", e.getMessage());
            return "{\"users\":[],\"posts\":[],\"videos\":[],\"files\":[],\"tools\":[],\"bulletins\":[]}";
        } finally {
            dbLock.unlock();
        }
        try {
            root.put("_originNodeId", nodeId);
            root.put("_assets", buildAssetManifest());
            String serialized = root.toString();
            if (serialized.getBytes(StandardCharsets.UTF_8).length > MAX_MESH_BUNDLE_BYTES) {
                recordError("BUNDLE_BUILD", "Metadata bundle exceeds " + MAX_MESH_BUNDLE_BYTES + " bytes");
                return "";
            }
            return serialized;
        } catch (JSONException e) {
            recordError("BUNDLE_BUILD", e.getMessage());
            return "{\"users\":[],\"posts\":[],\"videos\":[],\"files\":[],\"tools\":[],\"bulletins\":[]}";
        }
    }

    private JSONArray buildAssetManifest() throws JSONException {
        JSONArray assets = new JSONArray();
        int count = 0;
        for (String relativePath : getReferencedAssetPaths()) {
            if (count++ >= MAX_SYNC_ASSETS) break;
            String[] parts = relativePath.split("/", 2);
            if (parts.length != 2) continue;
            File file = new File(new File(siteRoot, parts[0]), parts[1]);
            if (!file.isFile() || file.length() <= 0L) continue;
            JSONObject item = new JSONObject();
            item.put("path", relativePath);
            item.put("size", file.length());
            item.put("crc32", getFileCrc32(file, relativePath));
            assets.put(item);
        }
        return assets;
    }

    private Map<String, AssetInfo> parseAssetManifest(JSONObject root) {
        Map<String, AssetInfo> result = new HashMap<>();
        if (root == null) return result;
        JSONArray assets = root.optJSONArray("_assets");
        if (assets == null) return result;
        int n = Math.min(assets.length(), MAX_SYNC_ASSETS);
        for (int i = 0; i < n; i++) {
            JSONObject item = assets.optJSONObject(i);
            if (item == null) continue;
            String path = item.optString("path", "");
            if (!isSafeRelativeAssetPath(path)) continue;
            long size = item.optLong("size", -1L);
            long crc = item.optLong("crc32", -1L);
            if (size <= 0L || size > MAX_HTTP_UPLOAD_BYTES || crc < 0L) continue;
            result.put(path, new AssetInfo(path, size, crc));
        }
        return result;
    }

    private boolean isSafeRelativeAssetPath(String path) {
        if (path == null) return false;
        String[] parts = path.split("/", 2);
        return parts.length == 2 && isAllowedAssetFolder(parts[0]) && isSafeAssetName(parts[1]);
    }

    private long getFileCrc32(File file, String cacheKey) {
        if (file == null || !file.isFile()) return -1L;
        long length = file.length();
        long modified = file.lastModified();
        FileDigest cached = fileDigestCache.get(cacheKey);
        if (cached != null && cached.length == length && cached.modified == modified) return cached.crc32;
        CRC32 crc = new CRC32();
        try (InputStream in = new BufferedInputStream(new FileInputStream(file))) {
            byte[] buffer = new byte[65536];
            int n;
            while ((n = in.read(buffer)) != -1) crc.update(buffer, 0, n);
            long value = crc.getValue();
            if (fileDigestCache.size() > 4096) fileDigestCache.clear();
            fileDigestCache.put(cacheKey, new FileDigest(length, modified, value));
            return value;
        } catch (IOException e) {
            return -1L;
        }
    }

    private long computeFileCrc32(File file) {
        if (file == null || !file.isFile()) return -1L;
        CRC32 crc = new CRC32();
        try (InputStream in = new BufferedInputStream(new FileInputStream(file))) {
            byte[] buffer = new byte[65536];
            int n;
            while ((n = in.read(buffer)) != -1) crc.update(buffer, 0, n);
            return crc.getValue();
        } catch (IOException e) {
            return -1L;
        }
    }

    private boolean assetMatches(AssetInfo expected) {
        if (expected == null) return false;
        String[] parts = expected.path.split("/", 2);
        if (parts.length != 2) return false;
        File f = new File(new File(siteRoot, parts[0]), parts[1]);
        return f.isFile() && f.length() == expected.length
                && getFileCrc32(f, expected.path) == expected.crc32;
    }

    private List<String> getMissingAssetPaths(JSONObject remoteBundle) {
        // An explicitly empty v2 manifest means the peer has no shared assets. Only
        // older payloads with no _assets property use the legacy local-file fallback.
        if (remoteBundle == null || remoteBundle.optJSONArray("_assets") == null) {
            return getMissingAssetPaths();
        }
        Map<String, AssetInfo> remote = parseAssetManifest(remoteBundle);
        List<String> missing = new ArrayList<>();
        for (AssetInfo asset : remote.values()) if (!assetMatches(asset)) missing.add(asset.path);
        Collections.sort(missing);
        return missing;
    }

    private boolean mergeMeshBundle(String bundle) {
        if (bundle == null || !bundle.startsWith("{")) return false;
        boolean written = true;
        dbLock.lock();
        try {
            JSONObject root = new JSONObject(bundle);
            String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
            for (String col : cols) {
                JSONArray inc = root.optJSONArray(col);
                if (inc != null) {
                    String key = col.equals("users") ? "u" : "id";
                    String merged = mergeCollectionJson(readDbRaw(col), inc.toString(), key);
                    if (!writeDbRaw(col, merged)) written = false;
                }
            }
            return written;
        } catch (JSONException e) {
            recordError("BUNDLE_MERGE", e.getMessage());
            return false;
        } finally {
            dbLock.unlock();
        }
    }

    // --- Local HTTP Server with Streaming I/O & Full Diagnostics API ---
    private synchronized void startLocalHttpServer() {
        if (httpRunning || !serviceRunning) return;
        httpRunning = true;
        httpThread = new Thread(() -> {
            try (ServerSocket ss = new ServerSocket()) {
                ss.setReuseAddress(true);
                ss.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 8848), 64);
                httpServerSocket = ss;
                logEvent("HTTP", "Local server bound to http://127.0.0.1:8848");
                while (httpRunning && serviceRunning) {
                    Socket client = ss.accept();
                    client.setSoTimeout(15000);
                    try {
                        httpWorkerExecutor.execute(() -> handleHttpSocket(client));
                    } catch (RejectedExecutionException busy) {
                        try {
                            OutputStream reject = client.getOutputStream();
                            sendHttpError(reject, 503, "BlueNet busy; retry shortly");
                        } catch (Exception ignored) {}
                        try { client.close(); } catch (IOException ignored) {}
                    }
                }
            } catch (Exception e) {
                if (httpRunning && serviceRunning) {
                    recordError("HTTP_SRV", String.valueOf(e.getMessage()));
                }
            } finally {
                httpServerSocket = null;
                httpRunning = false;
            }
        }, "BlueNet-HTTP-Server");
        httpThread.setDaemon(true);
        httpThread.start();
    }

    private void handleHttpSocket(Socket s) {
        try (InputStream in = s.getInputStream(); OutputStream out = s.getOutputStream()) {
            ByteArrayOutputStream hdrBuf = new ByteArrayOutputStream();
            int b, prev = 0, cLen = 0;
            while ((b = in.read()) != -1) {
                hdrBuf.write(b);
                if (hdrBuf.size() > MAX_HTTP_HEADER_BYTES) {
                    sendHttpError(out, 431, "Request Header Fields Too Large");
                    return;
                }
                if (prev == '\r' && b == '\n' && hdrBuf.toString("UTF-8").endsWith("\r\n\r\n")) break;
                prev = b;
            }
            String[] lines = hdrBuf.toString("UTF-8").split("\r\n");
            if (lines.length == 0 || lines[0].isEmpty()) return;
            String[] reqLine = lines[0].split(" ");
            if (reqLine.length < 2) return;
            String method = reqLine[0], rawUrl = reqLine[1];
            String rangeHdr = null;
            try {
                for (String h : lines) {
                    String low = h.toLowerCase(Locale.US);
                    if (low.startsWith("content-length:")) cLen = Integer.parseInt(h.substring(h.indexOf(':') + 1).trim());
                    if (low.startsWith("range:")) rangeHdr = h.substring(6).trim();
                }
            } catch (NumberFormatException e) {
                sendHttpError(out, 400, "Invalid Content-Length");
                return;
            }
            if (cLen < 0 || cLen > MAX_HTTP_UPLOAD_BYTES) {
                sendHttpError(out, 413, "Request Body Too Large");
                return;
            }

            String decoded = Uri.decode(rawUrl);
            String query = "";
            int q = decoded.indexOf('?');
            if (q >= 0) { query = decoded.substring(q + 1); decoded = decoded.substring(0, q); }
            String rel = decoded.replaceFirst("^/+", "");
            if (rel.isEmpty()) rel = "index.html";

            if (rel.equals("_upload") && "POST".equals(method)) {
                String name = "item_" + System.currentTimeMillis() + ".bin", folder = "media";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("name=")) name = safeAssetName(Uri.decode(kv.substring(5)));
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                }
                if (!isAllowedAssetFolder(folder) || name == null || cLen <= 0) {
                    sendJson(out, "{\"ok\":false,\"error\":\"Invalid upload destination or empty file\"}");
                    return;
                }
                File dir = new File(siteRoot, folder);
                if (!dir.exists() && !dir.mkdirs()) {
                    sendJson(out, "{\"ok\":false,\"error\":\"Could not create destination\"}");
                    return;
                }
                File dest = new File(dir, name);
                String relativePath = folder + "/" + name;
                File tmp = new File(dir, name + ".part." + nodeId + "." + transferSequence.incrementAndGet());
                ReentrantLock lock = assetLock(relativePath);
                lock.lock();
                try {
                    int remaining = cLen;
                    try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(tmp))) {
                        byte[] buf = new byte[65536];
                        while (remaining > 0) {
                            int r = in.read(buf, 0, Math.min(buf.length, remaining));
                            if (r <= 0) break;
                            fos.write(buf, 0, r);
                            remaining -= r;
                        }
                    }
                    if (remaining != 0 || tmp.length() != cLen) {
                        tmp.delete();
                        sendHttpError(out, 400, "Incomplete Upload");
                        return;
                    }
                    if (!replaceFileAtomically(tmp, dest)) {
                        tmp.delete();
                        sendJson(out, "{\"ok\":false,\"error\":\"Could not save uploaded file\"}");
                        return;
                    }
                    fileDigestCache.remove(relativePath);
                    markStateDirty();
                } finally { lock.unlock(); }
                logEvent("HTTP_UP", "Saved " + folder + "/" + name + " (" + dest.length() + "B)");
                sendJson(out, "{\"ok\":true,\"bytes\":" + dest.length() + "}");
                return;
            }

            if (cLen > MAX_HTTP_API_BODY_BYTES) {
                sendHttpError(out, 413, "API Request Body Too Large");
                return;
            }
            byte[] body = new byte[Math.max(0, cLen)];
            int read = 0;
            while (read < cLen) {
                int r = in.read(body, read, cLen - read);
                if (r <= 0) break;
                read += r;
            }
            if (read != cLen) {
                sendHttpError(out, 400, "Incomplete Request Body");
                return;
            }

            if (rel.equals("api/auth") && "POST".equals(method)) {
                try {
                    JSONObject authRequest = new JSONObject(new String(body, StandardCharsets.UTF_8));
                    sendJson(out, authenticateUser(authRequest).toString());
                } catch (JSONException e) {
                    sendJson(out, "{\"ok\":false,\"error\":\"Invalid authentication request.\"}");
                }
                return;
            }

            if (rel.equals("api/post/like") && "POST".equals(method)) {
                try {
                    JSONObject request = new JSONObject(new String(body, StandardCharsets.UTF_8));
                    String postId = request.optString("postId", "").trim();
                    String username = request.optString("username", "").trim().toLowerCase(Locale.US);
                    Object likedValue = request.opt("liked");
                    if (!(likedValue instanceof Boolean)) {
                        sendJson(out, "{\"ok\":false,\"error\":\"Missing like state. Please retry.\"}");
                        return;
                    }
                    JSONObject likeResult = applyPostLike(postId, username, ((Boolean) likedValue).booleanValue());
                    if (!likeResult.optBoolean("ok", false)) {
                        logEvent("LIKE", "Rejected like update for post " + postId + ": "
                                + likeResult.optString("error", "unknown failure"));
                    } else {
                        logEvent("LIKE", "Saved like state for post " + postId
                                + " (" + likeResult.optInt("likeCount", 0) + " likes)");
                    }
                    sendJson(out, likeResult.toString());
                } catch (JSONException e) {
                    sendJson(out, "{\"ok\":false,\"error\":\"Invalid like request.\"}");
                }
                return;
            }

            if (rel.equals("api/status")) {
                BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
                BluetoothAdapter ad = (bm != null) ? bm.getAdapter() : null;
                boolean btOn = (ad != null && ad.isEnabled());
                boolean permsOk = hasBlePermissions();
                boolean locOk = isLocationReadyForBle();
                JSONObject st = new JSONObject();
                st.put("nodeId", nodeId);
                st.put("btOn", btOn);
                st.put("permsOk", permsOk);
                st.put("locOk", locOk);
                st.put("bleActive", meshRunning);
                st.put("syncing", syncingNow);
                st.put("peerCount", peers.size());
                st.put("activeSyncCount", activeSyncSessions.get());
                st.put("syncQueueDepth", outboundSyncExecutor.getQueue().size());
                long videoDone = 0L, videoTotal = 0L;
                for (TransferProgress progress : activeVideoTransfers.values()) {
                    videoDone += progress.completed;
                    videoTotal += progress.total;
                }
                st.put("videoSyncActive", !activeVideoTransfers.isEmpty());
                st.put("videoSyncCount", activeVideoTransfers.size());
                st.put("videoQueueDepth", Math.max(0, queuedVideoPeers.size() - videoSyncExecutor.getActiveCount()) + videoSyncExecutor.getQueue().size());
                int pendingVideoAssets = 0;
                for (PeerNode pendingPeer : peers.values()) {
                    pendingVideoAssets += pendingPeer.pendingVideoDownloads.size() + pendingPeer.pendingVideoUploads.size();
                }
                st.put("videoPendingAssets", pendingVideoAssets);
                st.put("videoSessionsActive", videoSyncExecutor.getActiveCount());
                st.put("videoBytesDone", videoDone);
                st.put("videoBytesTotal", videoTotal);
                st.put("psm", myL2capPsm);
                st.put("status", syncStatus);
                st.put("err", lastError);
                sendJson(out, st.toString());
                return;
            }

            if (rel.equals("api/debug")) {
                BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
                BluetoothAdapter ad = (bm != null) ? bm.getAdapter() : null;
                JSONObject dbg = new JSONObject();
                dbg.put("nodeId", nodeId);
                dbg.put("sdkInt", Build.VERSION.SDK_INT);
                dbg.put("deviceModel", Build.MANUFACTURER + " " + Build.MODEL);
                dbg.put("btOn", ad != null && ad.isEnabled());
                dbg.put("permsOk", hasBlePermissions());
                dbg.put("locOk", isLocationReadyForBle());
                dbg.put("meshRunning", meshRunning);
                dbg.put("advState", advState);
                dbg.put("scanState", scanState);
                dbg.put("psm", myL2capPsm);
                dbg.put("stateHash", Integer.toHexString(computeStateFingerprint()));
                dbg.put("packetsSeen", totalBlePackets.get());
                dbg.put("beaconsSeen", blueNetBeacons.get());
                dbg.put("syncOkCount", syncSuccessCount.get());
                dbg.put("syncFailCount", syncFailCount.get());
                dbg.put("activeSyncCount", activeSyncSessions.get());
                dbg.put("activeOutbound", activeOutboundSyncs.get());
                dbg.put("activeInbound", activeInboundSyncs.get());
                dbg.put("syncQueueDepth", outboundSyncExecutor.getQueue().size());
                dbg.put("videoQueueDepth", Math.max(0, queuedVideoPeers.size() - videoSyncExecutor.getActiveCount()) + videoSyncExecutor.getQueue().size());
                int pendingVideoAssets = 0;
                for (PeerNode pendingPeer : peers.values()) {
                    pendingVideoAssets += pendingPeer.pendingVideoDownloads.size() + pendingPeer.pendingVideoUploads.size();
                }
                dbg.put("videoPendingAssets", pendingVideoAssets);
                dbg.put("videoSessionsActive", videoSyncExecutor.getActiveCount());
                dbg.put("trackedPeers", peers.size());
                dbg.put("lastError", lastError);

                JSONObject counts = new JSONObject();
                for (String col : new String[]{"users", "posts", "videos", "files", "bulletins", "tools"}) {
                    counts.put(col, new JSONArray(readDbRaw(col)).length());
                }
                dbg.put("dbCounts", counts);

                JSONArray missingArr = new JSONArray();
                for (String m : getMissingAssetPaths()) missingArr.put(m);
                dbg.put("missingAssets", missingArr);

                JSONArray peerArr = new JSONArray();
                long now = System.currentTimeMillis();
                for (PeerNode p : peers.values()) {
                    JSONObject po = new JSONObject();
                    po.put("nodeId", p.nodeId);
                    po.put("rssi", p.rssi);
                    po.put("psm", p.l2capPsm);
                    po.put("hash", Integer.toHexString(p.stateHash));
                    po.put("ageSec", Math.max(0, (now - p.lastSeenMs) / 1000));
                    po.put("lastResult", p.lastResult);
                    peerArr.put(po);
                }
                dbg.put("peers", peerArr);

                JSONArray logsArr = new JSONArray();
                for (String line : debugLogs) logsArr.put(line);
                dbg.put("logs", logsArr);

                sendJson(out, dbg.toString());
                return;
            }

            if (rel.equals("api/log") && "POST".equals(method)) {
                String msg = new String(body, StandardCharsets.UTF_8).trim();
                if (!msg.isEmpty()) recordError("WEB_JS", msg);
                sendJson(out, "{\"ok\":true}");
                return;
            }

            if (rel.equals("api/logs/clear") && "POST".equals(method)) {
                debugLogs.clear();
                lastError = "";
                logEvent("SYS", "Debug logs cleared");
                sendJson(out, "{\"ok\":true}");
                return;
            }

            if (rel.equals("api/radio/restart") && "POST".equals(method)) {
                logEvent("SYS", "Manual BLE radio restart requested");
                lastError = "";
                stopBluetoothMesh();
                startBluetoothMesh();
                sendJson(out, "{\"ok\":true}");
                return;
            }

            if (rel.equals("api/ready")) {
                String folder = "media", name = "";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                    if (kv.startsWith("name=")) name = safeAssetName(Uri.decode(kv.substring(5)));
                }
                File f = (name != null && isAllowedAssetFolder(folder)) ? new File(new File(siteRoot, folder), name) : null;
                boolean ok = f != null && f.exists() && f.isFile() && f.length() > 0;
                sendJson(out, "{\"ready\":" + ok + "}");
                return;
            }

            if (rel.equals("api/sync") && "POST".equals(method)) {
                logEvent("SYS", "Manual Force Sync tapped");
                if (!hasBlePermissions()) {
                    syncStatus = "Grant BLE Access";
                } else {
                    if (!meshRunning) startBluetoothMesh();
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                    triggerInstantSync(true);
                }
                sendJson(out, "{\"ok\":true}");
                return;
            }

            if (rel.startsWith("_bluedb/")) {
                String col = rel.substring(8).replaceAll("[^a-zA-Z0-9_-]", "");
                if (!Arrays.asList("users", "posts", "videos", "files", "tools", "bulletins").contains(col)) {
                    sendHttpError(out, 404, "Unknown collection");
                    return;
                }
                if ("POST".equals(method)) {
                    String payload = new String(body, StandardCharsets.UTF_8).trim();
                    String keyField = col.equals("users") ? "u" : "id";
                    dbLock.lock();
                    try {
                        if (payload.startsWith("[")) writeDbRaw(col, mergeCollectionJson(readDbRaw(col), payload, keyField));
                        else if (payload.startsWith("{")) writeDbRaw(col, mergeCollectionJson(readDbRaw(col), "[" + payload + "]", keyField));
                    } finally {
                        dbLock.unlock();
                    }
                    logEvent("DB_WRITE", "Updated collection '" + col + "'");
                    updateBeaconAdvertisement(computeStateFingerprint(), false);
                    triggerInstantSync(false);
                    sendJson(out, "{\"ok\":true}");
                    return;
                }
                sendJson(out, "users".equals(col) ? publicUsersJson().toString() : readDbRaw(col));
                return;
            }

            if (rel.equals("_delete_file") && "POST".equals(method)) {
                String raw = new String(body, StandardCharsets.UTF_8).trim();
                String[] parts = raw.split("\\|", 2);
                String folder = parts.length == 2 ? parts[0].replaceAll("[^a-zA-Z0-9_-]", "") : "media";
                String fname = safeAssetName(parts.length == 2 ? parts[1] : parts[0]);
                if (isAllowedAssetFolder(folder) && fname != null) {
                    String relativePath = folder + "/" + fname;
                    ReentrantLock lock = assetLock(relativePath);
                    lock.lock();
                    try {
                        File f = new File(new File(siteRoot, folder), fname);
                        if (f.exists()) f.delete();
                        fileDigestCache.remove(relativePath);
                        markStateDirty();
                    } finally { lock.unlock(); }
                }
                sendJson(out, "{\"ok\":true}");
                return;
            }

            File target;
            try {
                target = resolvePublicSiteFile(rel);
            } catch (IOException e) {
                target = null;
            }
            if (target == null) {
                sendHttpError(out, 403, "Forbidden");
                return;
            }
            if (target.exists() && target.isFile()) {
                String mime = mimeTypeForPath(rel);

                long fileLen = target.length();
                if (rangeHdr != null && rangeHdr.startsWith("bytes=") && fileLen > 0) {
                    try {
                        String[] parts = rangeHdr.substring(6).split("-", -1);
                        if (parts.length != 2) throw new IllegalArgumentException("Invalid range format");
                        long start;
                        long end;
                        if (parts[0].isEmpty()) {
                            long suffixLength = (parts.length > 1) ? Long.parseLong(parts[1]) : 0L;
                            if (suffixLength <= 0L) throw new IllegalArgumentException("Invalid suffix range");
                            start = Math.max(0L, fileLen - suffixLength);
                            end = fileLen - 1L;
                        } else {
                            start = Long.parseLong(parts[0]);
                            end = (parts.length > 1 && !parts[1].isEmpty())
                                    ? Long.parseLong(parts[1]) : fileLen - 1L;
                        }
                        if (start < 0L || start >= fileLen || end < start) {
                            sendHttpError(out, 416, "Range Not Satisfiable");
                            return;
                        }
                        if (end >= fileLen) end = fileLen - 1L;
                        long len = end - start + 1L;

                        String httpHdr = "HTTP/1.1 206 Partial Content\r\n" +
                                "Content-Type: " + mime + "\r\n" +
                                "Accept-Ranges: bytes\r\n" +
                                "Content-Range: bytes " + start + "-" + end + "/" + fileLen + "\r\n" +
                                "Content-Length: " + len + "\r\nConnection: close\r\n\r\n";
                        out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                        streamFileSlice(target, start, len, out);
                    } catch (IllegalArgumentException badRange) {
                        sendHttpError(out, 416, "Range Not Satisfiable");
                    }
                } else {
                    String httpHdr = "HTTP/1.1 200 OK\r\n" +
                            "Content-Type: " + mime + "\r\n" +
                            "Accept-Ranges: bytes\r\n" +
                            "Cache-Control: no-store\r\n" +
                            "Content-Length: " + fileLen + "\r\nConnection: close\r\n\r\n";
                    out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                    streamFileSlice(target, 0L, fileLen, out);
                }
                return;
            }

            byte[] nf = "<h2>Not found</h2>".getBytes(StandardCharsets.UTF_8);
            out.write(("HTTP/1.1 404 Not Found\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: " + nf.length + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(nf);
        } catch (Exception ignored) {}
    }

    private static boolean isAllowedAssetFolder(String folder) {
        return "media".equals(folder) || "social".equals(folder) || "vault".equals(folder);
    }

    private static String safeAssetName(String rawName) {
        if (rawName == null) return null;
        String name = new File(rawName).getName();
        if (name.isEmpty() || ".".equals(name) || "..".equals(name)
                || name.endsWith(".part") || name.endsWith(".tmp")
                || name.indexOf('\\') >= 0 || name.indexOf('/') >= 0 || name.indexOf('\0') >= 0) return null;
        return name;
    }

    private static boolean isSafeAssetName(String name) {
        return name != null && !name.isEmpty() && !".".equals(name) && !"..".equals(name)
                && !name.endsWith(".part") && !name.endsWith(".tmp");
    }

    private File resolvePublicSiteFile(String relativePath) throws IOException {
        if (relativePath == null || relativePath.isEmpty()) return null;
        String rel = relativePath.replace('\\', '/');
        while (rel.startsWith("/")) rel = rel.substring(1);
        if (rel.isEmpty() || rel.indexOf('\0') >= 0) return null;
        String firstSegment = rel.contains("/") ? rel.substring(0, rel.indexOf('/')) : rel;
        if ("_db".equals(firstSegment) || "node_id.txt".equals(firstSegment)) return null;
        String lowerName = new File(rel).getName().toLowerCase(Locale.US);
        if (lowerName.endsWith(".part") || lowerName.endsWith(".tmp")) return null;
        File root = siteRoot.getCanonicalFile();
        File candidate = new File(root, rel).getCanonicalFile();
        String rootPrefix = root.getPath() + File.separator;
        if (!candidate.getPath().startsWith(rootPrefix)) return null;
        File databaseDir = new File(root, "_db").getCanonicalFile();
        String databasePrefix = databaseDir.getPath() + File.separator;
        if (candidate.equals(databaseDir) || candidate.getPath().startsWith(databasePrefix)
                || candidate.equals(new File(root, "node_id.txt").getCanonicalFile())) return null;
        return candidate;
    }

    private static boolean replaceFileAtomically(File source, File destination) {
        try {
            Files.move(source.toPath(), destination.toPath(),
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            return true;
        } catch (AtomicMoveNotSupportedException unsupported) {
            try {
                Files.move(source.toPath(), destination.toPath(), StandardCopyOption.REPLACE_EXISTING);
                return true;
            } catch (Exception failed) {
                return false;
            }
        } catch (Exception failed) {
            return false;
        }
    }

    private static String mimeTypeForPath(String path) {
        String lower = path == null ? "" : path.toLowerCase(Locale.US);
        if (lower.endsWith(".html") || lower.endsWith(".htm")) return "text/html; charset=utf-8";
        if (lower.endsWith(".css")) return "text/css; charset=utf-8";
        if (lower.endsWith(".js")) return "application/javascript; charset=utf-8";
        if (lower.endsWith(".json")) return "application/json; charset=utf-8";
        if (lower.endsWith(".txt")) return "text/plain; charset=utf-8";
        if (lower.endsWith(".pdf")) return "application/pdf";
        if (lower.endsWith(".mp4")) return "video/mp4";
        if (lower.endsWith(".webm")) return "video/webm";
        if (lower.endsWith(".mov")) return "video/quicktime";
        if (lower.endsWith(".mp3")) return "audio/mpeg";
        if (lower.endsWith(".wav")) return "audio/wav";
        if (lower.endsWith(".png")) return "image/png";
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) return "image/jpeg";
        if (lower.endsWith(".gif")) return "image/gif";
        if (lower.endsWith(".webp")) return "image/webp";
        if (lower.endsWith(".svg")) return "image/svg+xml";
        if (lower.endsWith(".ico")) return "image/x-icon";
        return "application/octet-stream";
    }

    private static void sendHttpError(OutputStream out, int code, String message) throws IOException {
        byte[] body = message.getBytes(StandardCharsets.UTF_8);
        String header = "HTTP/1.1 " + code + " " + message + "\r\n"
                + "Content-Type: text/plain; charset=utf-8\r\n"
                + "Content-Length: " + body.length + "\r\n"
                + "Connection: close\r\n\r\n";
        out.write(header.getBytes(StandardCharsets.UTF_8));
        out.write(body);
    }

    private static void sendJson(OutputStream out, String json) throws IOException {
        byte[] b = json.getBytes(StandardCharsets.UTF_8);
        String hdr = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nCache-Control: no-store\r\nContent-Length: " + b.length + "\r\nConnection: close\r\n\r\n";
        out.write(hdr.getBytes(StandardCharsets.UTF_8));
        out.write(b);
    }

    private static void streamFileSlice(File file, long offset, long length, OutputStream out) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
            raf.seek(offset);
            byte[] buf = new byte[32768];
            long remaining = length;
            while (remaining > 0) {
                int r = raf.read(buf, 0, (int) Math.min(buf.length, remaining));
                if (r <= 0) break;
                out.write(buf, 0, r);
                remaining -= r;
            }
        }
    }

    private static byte[] readBytes(InputStream in) throws IOException {
        try (InputStream is = in; ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
            byte[] buf = new byte[32768];
            int n;
            while ((n = is.read(buf)) != -1) bos.write(buf, 0, n);
            return bos.toByteArray();
        }
    }

    private void ensureDefaultSites() {
        String sharedCss =
            "*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}" +
            "body{margin:0;min-height:100dvh;font-family:system-ui,-apple-system,sans-serif;background:radial-gradient(circle at 12% 0%,#142342 0%,#070b14 50%,#05080f 100%);color:#edf2f7;padding:0 14px 36px;user-select:none}" +
            ".hdr{position:sticky;top:0;z-index:50;display:flex;justify-content:space-between;align-items:center;gap:6px;padding:11px 0;background:rgba(5,8,15,0.9);backdrop-filter:blur(14px);border-bottom:1px solid rgba(255,255,255,0.06);margin-bottom:12px}" +
            ".tabs{display:flex;gap:5px;overflow-x:auto;scrollbar-width:none}" +
            ".tabs::-webkit-scrollbar{display:none}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;gap:5px;padding:7px 11px;border-radius:999px;background:rgba(56,139,253,0.12);border:1px solid rgba(88,166,255,0.34);color:#79c0ff;font-weight:700;font-size:11.5px;text-decoration:none;white-space:nowrap;box-shadow:inset 0 1px 0 rgba(255,255,255,0.1);transition:transform .12s ease}" +
            ".pill:active{transform:scale(0.95)}" +
            ".pill.active-r{background:linear-gradient(135deg,#ff5f56,#e03e36);border-color:#ff7b72;color:#fff;box-shadow:0 4px 16px rgba(248,81,73,0.38)}" +
            ".pill.active-g{background:linear-gradient(135deg,#3fb950,#2ea043);border-color:#56d364;color:#05080f;box-shadow:0 4px 16px rgba(63,185,80,0.35)}" +
            ".pill.active-b{background:linear-gradient(135deg,#58a6ff,#388bfd);border-color:#79c0ff;color:#05080f;box-shadow:0 4px 16px rgba(88,166,255,0.35)}" +
            ".pill.active-p{background:linear-gradient(135deg,#d2a8ff,#a371f7);border-color:#e2c5ff;color:#05080f;box-shadow:0 4px 16px rgba(210,168,255,0.35)}" +
            ".pill.active-y{background:linear-gradient(135deg,#f0883e,#d97706);border-color:#ffa657;color:#05080f;box-shadow:0 4px 16px rgba(240,136,62,0.35)}" +
            ".pill.g{background:rgba(63,185,80,0.15);border-color:rgba(63,185,80,0.45);color:#56d364}" +
            ".pill.r{background:rgba(248,81,73,0.15);border-color:rgba(248,81,73,0.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,0.15);border-color:rgba(210,168,255,0.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#05080f;border-color:#56d364}" +
            ".sync-pill{display:inline-flex;align-items:center;gap:5px;font-size:11px;font-weight:700;padding:6px 10px;border-radius:999px;background:rgba(63,185,80,0.14);border:1px solid rgba(63,185,80,0.4);color:#56d364;white-space:nowrap}" +
            ".dot{width:7px;height:7px;border-radius:999px;background:currentColor}" +
            ".card{background:rgba(17,24,39,0.78);backdrop-filter:blur(12px);border:1px solid rgba(255,255,255,0.09);border-radius:24px;padding:16px;margin-top:12px;box-shadow:0 12px 30px rgba(0,0,0,0.45),inset 0 1px 0 rgba(255,255,255,0.06)}" +
            ".alert-bar{display:none;justify-content:space-between;align-items:center;gap:10px;background:rgba(248,81,73,0.16);border:1px solid rgba(248,81,73,0.5);border-radius:18px;padding:10px 14px;margin-bottom:12px;font-size:12px;color:#ffb4ae}" +
            "input,textarea,select{width:100%;background:#090e19;border:1px solid #28344b;color:#f0f6fc;padding:11px 14px;border-radius:16px;margin:6px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff;box-shadow:0 0 0 3px rgba(88,166,255,0.15)}" +
            ".toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:#131c2e;border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;font-weight:600;z-index:999;display:none;box-shadow:0 10px 28px rgba(0,0,0,0.7);max-width:90vw;text-align:center}" +
            ".mesh-sync-dialog{position:fixed;z-index:998;top:78px;left:50%;transform:translateX(-50%);width:min(420px,calc(100vw - 28px));display:none;align-items:center;gap:12px;padding:13px 15px;border-radius:18px;background:linear-gradient(135deg,rgba(65,38,18,.97),rgba(34,25,19,.97));border:1px solid rgba(240,136,62,.75);box-shadow:0 14px 36px rgba(0,0,0,.55),0 0 22px rgba(240,136,62,.14);color:#ffddb8;pointer-events:none}" +
            ".mesh-sync-icon{width:36px;height:36px;flex:0 0 36px;border-radius:12px;display:flex;align-items:center;justify-content:center;background:rgba(240,136,62,.18);color:#ffa657;font-size:20px;font-weight:900}" +
            ".mesh-sync-copy{flex:1;min-width:0}.mesh-sync-copy b{display:block;font-size:13px;color:#ffd7b0}.mesh-sync-copy small{display:block;font-size:11px;color:#e3a879;margin-top:2px}" +
            ".mesh-sync-track{height:4px;width:100%;margin-top:8px;border-radius:99px;background:rgba(255,255,255,.12);overflow:hidden}.mesh-sync-track i{display:block;width:8%;height:100%;border-radius:99px;background:linear-gradient(90deg,#d97706,#ffb454);transition:width .2s ease}";

        String navHtml =
            "<div class='hdr'>" +
            "<div class='tabs'>" +
            "<a id='t_tube' class='pill' href='/index.html'>BlueTube</a>" +
            "<a id='t_gram' class='pill' href='/social.html'>BlueGram</a>" +
            "<a id='t_vault' class='pill' href='/vault.html'>Files</a>" +
            "<a id='t_tools' class='pill' href='/tools.html'>Tools</a>" +
            "<a id='t_dbg' class='pill' href='/debug.html'>Debug</a>" +
            "</div>" +
            "<div style='display:flex;align-items:center;gap:5px'>" +
            "<a id='usrBadge' class='pill' style='padding:6px 9px;font-size:11px' href='/social.html'>Sign In</a>" +
            "<div id='syncBadge' class='sync-pill' onclick='handleSyncTap()'><span class='dot'></span><span id='syncTxt'>Scanning...</span></div>" +
            "</div></div>" +
            "<div id='bleBanner' class='alert-bar'><span id='bleMsg' style='user-select:text'>Checking mesh radio...</span><div style='display:flex;gap:6px'><div id='bleFixBtn' class='pill r' style='padding:6px 11px;font-size:11px' onclick='fixBleIssue()'>Fix</div><a class='pill' style='padding:6px 10px;font-size:11px' href='/debug.html'>Logs</a></div></div>" +
            "<div id='meshSyncDialog' class='mesh-sync-dialog' role='status' aria-live='polite'><div class='mesh-sync-icon'>⇄</div><div class='mesh-sync-copy'><b>Syncing video</b><small id='meshSyncSub'>Updating video from nearby devices…</small><div class='mesh-sync-track'><i id='meshSyncBar'></i></div><small id='meshSyncMeta'>Nearby device transfer • Keep Bluetooth on</small></div></div>";

        String statusJs =
            "window._lastSt={};" +
            "function meshId(){if(window.crypto&&crypto.randomUUID)return crypto.randomUUID().replace(/-/g,'');const b=new Uint8Array(16);if(window.crypto&&crypto.getRandomValues)crypto.getRandomValues(b);else for(let i=0;i<b.length;i++)b[i]=Math.floor(Math.random()*256);return Array.from(b,x=>x.toString(16).padStart(2,'0')).join('');}" +
            "window.onerror=function(m,u,l){fetch('/api/log',{method:'POST',body:m+' (line '+l+')'}).catch(()=>{});};" +
            "window.addEventListener('unhandledrejection',function(e){fetch('/api/log',{method:'POST',body:'Promise: '+(e.reason&&e.reason.message?e.reason.message:e.reason)}).catch(()=>{});});" +
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2600);}" +
            "function refreshUsr(){const u=localStorage.getItem('bg_u');const ub=document.getElementById('usrBadge');if(ub)ub.textContent=u?('@'+u):'Sign In';}" +
            "function fixBleIssue(){const s=window._lastSt||{};if(!s.permsOk&&window.BlueBridge){BlueBridge.requestPermissions();}else if(!s.locOk&&window.BlueBridge){BlueBridge.openLocationSettings();}else if(!s.btOn&&window.BlueBridge){BlueBridge.enableBluetooth();}else{fetch('/api/radio/restart',{method:'POST'});toast('Restarting BLE radio...');}}" +
            "function handleSyncTap(){const s=window._lastSt||{};if(!s.permsOk||!s.btOn||!s.locOk){fixBleIssue();return;}fetch('/api/sync',{method:'POST'});toast('Node #'+s.nodeId+' • Peers: '+s.peerCount+(s.psm?' • L2CAP':' • GATT'));}" +
            "async function pollStatus(){refreshUsr();try{const s=await(await fetch('/api/status')).json();window._lastSt=s;const b=document.getElementById('syncBadge');const videoActive=!!s.videoSyncActive,videoQueued=Number(s.videoQueueDepth||0)>0||Number(s.videoPendingAssets||0)>0;document.getElementById('syncTxt').textContent=videoActive?'Syncing video…':(videoQueued?'Video queued…':s.status);const hasErr=!!s.err;const busy=!!s.syncing||videoActive||videoQueued;const col=busy?'#f0883e':((s.permsOk&&s.btOn&&s.locOk&&s.bleActive&&!hasErr)?'#56d364':'#ff7b72');b.style.color=col;b.style.borderColor=col;const dialog=document.getElementById('meshSyncDialog');if(dialog){dialog.style.display=(videoActive||videoQueued)?'flex':'none';const done=Number(s.videoBytesDone||0),total=Number(s.videoBytesTotal||0);const pct=total>0?Math.max(2,Math.min(100,done/total*100)):6;document.getElementById('meshSyncBar').style.width=pct+'%';document.getElementById('meshSyncMeta').textContent=total>0?(Math.round(done/1048576*10)/10)+' / '+(Math.round(total/1048576*10)/10)+' MB':(videoQueued?(Number(s.videoPendingAssets||0)+' video item(s) waiting for a transfer slot'):'Preparing nearby video transfer');document.getElementById('meshSyncSub').textContent=videoActive?'Sending or receiving video in the background':('Video transfer queued ('+Number(s.videoPendingAssets||s.videoQueueDepth||0)+' item(s) waiting). Posts and likes take priority.');}const bn=document.getElementById('bleBanner');if(!s.permsOk){bn.style.display='flex';bleMsg.textContent='Nearby Devices permission required for offline BLE mesh.';bleFixBtn.textContent='Grant';}else if(!s.locOk){bn.style.display='flex';bleMsg.textContent='Location toggle must be ON for Android BLE scanning.';bleFixBtn.textContent='Location';}else if(!s.btOn){bn.style.display='flex';bleMsg.textContent='Bluetooth is OFF. Turn it on to sync with nearby phones.';bleFixBtn.textContent='Turn On';}else if(hasErr){bn.style.display='flex';bleMsg.textContent='Mesh Error: '+s.err;bleFixBtn.textContent='Restart';}else{bn.style.display='none';}}catch(e){}}" +
            "setInterval(pollStatus,1200);pollStatus();";

        // 1. BlueTube (index.html)
        String tubeHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".theater{background:linear-gradient(180deg,#0c1322,#070b13);border:1.5px solid #2d3d5c;border-radius:26px;padding:14px;margin-bottom:14px;box-shadow:0 16px 40px rgba(0,0,0,.75)}" +
            ".stage{position:relative;width:100%;aspect-ratio:16/9;background:#000;border-radius:18px;overflow:hidden;border:1px solid rgba(255,255,255,.12)}" +
            ".stage video{width:100%;height:100%;object-fit:contain;background:#000;display:block}" +
            ".vgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(285px,1fr));gap:14px;margin-top:14px}" +
            ".cap{background:linear-gradient(165deg,#151f33,#0b101b);border:1.5px solid #283650;border-radius:24px;padding:12px;box-shadow:0 10px 26px rgba(0,0,0,.52),inset 0 1px 0 rgba(255,255,255,.07);display:flex;flex-direction:column;justify-content:space-between}" +
            ".scr{position:relative;width:100%;aspect-ratio:16/9;border-radius:16px;background-color:#090e18;background-size:cover;background-position:center;border:1px solid rgba(255,255,255,.14);overflow:hidden;display:flex;flex-direction:column;justify-content:space-between;padding:10px}" +
            ".crt{position:absolute;inset:0;background:repeating-linear-gradient(0deg,rgba(0,0,0,.2) 0,rgba(0,0,0,.2) 2px,transparent 2px,transparent 5px),radial-gradient(circle,transparent 52%,rgba(0,0,0,.58) 100%);pointer-events:none}" +
            ".orb{width:48px;height:48px;border-radius:999px;background:rgba(248,81,73,.94);color:#fff;display:flex;align-items:center;justify-content:center;font-size:18px;margin:auto;box-shadow:0 0 22px rgba(248,81,73,.75);z-index:2;padding-left:3px}" +
            ".bdg{background:rgba(5,8,15,.82);backdrop-filter:blur(6px);border:1px solid rgba(255,255,255,.15);padding:3px 9px;border-radius:999px;font-size:10px;font-weight:700;color:#a5d6ff;font-family:monospace;z-index:2}" +
            ".vtitle{margin:10px 0 4px;font-size:15px;font-weight:700;line-height:1.3;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}" +
            ".vdesc{color:#8b949e;font-size:12.5px;line-height:1.4;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div id='th' class='theater' style='display:none'>" +
            "<div class='stage'><video id='pl' controls playsinline></video></div>" +
            "<div style='display:flex;justify-content:space-between;align-items:flex-start;gap:10px;margin-top:12px'>" +
            "<div><h3 id='nt' style='margin:0 0 4px;font-size:17px'></h3><div id='nm' style='color:#56d364;font-size:12px;font-family:monospace'></div></div>" +
            "<div style='display:flex;gap:6px'><div id='spdBtn' class='pill' style='padding:6px 11px;font-size:11px' onclick='cycleSpd()'>1x</div><div class='pill r' style='padding:6px 12px;font-size:11px' onclick=\"pl.pause();th.style.display='none'\">Close</div></div>" +
            "</div>" +
            "<p id='nd' style='color:#c9d1d9;font-size:13px;margin:8px 0 0;line-height:1.45;user-select:text'></p>" +
            "</div>" +
            "<div class='card' style='margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' onclick=\"upBox.style.display=upBox.style.display==='none'?'block':'none'\">" +
            "<b style='font-size:14px'>+ Upload Video to BlueTube</b><span class='pill r' style='padding:5px 12px;font-size:11px'>New Video</span></div>" +
            "<div id='upBox' style='display:none;margin-top:10px'>" +
            "<input id='vt' placeholder='Video Title' onkeydown=\"if(event.key==='Enter')vd.focus()\">" +
            "<input id='vd' placeholder='Description (Optional)'>" +
            "<input type='file' id='vf' accept='video/*'>" +
            "<div style='display:flex;align-items:center;gap:10px;margin-top:4px'><div class='pill r' onclick='up()'>Publish Video</div><span id='st' style='color:#56d364;font-size:12px'></span></div>" +
            "</div></div>" +
            "<div id='em' class='card' style='display:none;border-color:#58a6ff'>" +
            "<h4 style='margin:0 0 6px'>Edit Video Details</h4>" +
            "<input id='et' placeholder='Title'>" +
            "<textarea id='ed' rows='2' placeholder='Description'></textarea>" +
            "<div style='display:flex;gap:8px;margin-top:4px'><div class='pill g' onclick='saveEd()'>Save Changes</div><div class='pill' onclick=\"em.style.display='none'\">Cancel</div></div>" +
            "</div>" +
            "<input id='vSearch' placeholder='Search videos or @creators...' style='margin-top:12px' oninput='renderVids()'>" +
            "<div id='vl' class='vgrid'></div><div id='toast' class='toast'></div>" +
            "<script>t_tube.className='pill active-r';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',vids=[],readyMap={},thumbReadyMap={},eid='',lastJson='',spds=[1,1.5,2],si=0;" +
            "pl.onerror=function(){toast('Video playback error: unsupported codec or incomplete file');};" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function fmtSz(b){if(!b)return 'VIDEO';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function fmtDur(s){if(!s||isNaN(s))return '';const m=Math.floor(s/60),sec=Math.floor(s%60);return m+':'+(sec<10?'0':'')+sec;}" +
            "function cycleSpd(){si=(si+1)%spds.length;pl.playbackRate=spds[si];spdBtn.textContent=spds[si]+'x';}" +
            "function captureMeta(file){return new Promise(res=>{try{const v=document.createElement('video');const u=URL.createObjectURL(file);v.muted=true;v.playsInline=true;v.src=u;v.onloadeddata=()=>{v.currentTime=Math.min(0.6,(v.duration||1)/3);};v.onseeked=()=>{const dur=fmtDur(v.duration);const c=document.createElement('canvas');c.width=480;c.height=270;c.getContext('2d').drawImage(v,0,0,480,270);c.toBlob(blob=>{URL.revokeObjectURL(u);res({blob,dur});},'image/jpeg',0.72);};v.onerror=()=>{URL.revokeObjectURL(u);res({blob:null,dur:''});};setTimeout(()=>res({blob:null,dur:''}),3500);}catch(e){res({blob:null,dur:''});}});}" +
            "async function up(){cu=localStorage.getItem('bg_u')||'guest';const f=vf.files[0];if(!f){toast('Select a video file first');return;}st.textContent='Publishing...';try{const ts=Date.now();const meta=await captureMeta(f);let thumbName='';if(meta.blob){thumbName='th_'+meshId()+'.jpg';await fetch('/_upload?folder=media&name='+encodeURIComponent(thumbName),{method:'POST',body:meta.blob});}const fn=meshId()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');const upRes=await(await fetch('/_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f})).json();if(!upRes.ok)throw new Error('Upload failed');await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify({id:'v_'+meshId(),fileName:fn,thumbName:thumbName,owner:cu,title:vt.value.trim()||f.name,description:vd.value.trim()||'Shared on BlueTube',duration:meta.dur,sizeBytes:f.size,deleted:false,updatedAt:Date.now()})});vt.value='';vd.value='';vf.value='';st.textContent='';upBox.style.display='none';lastJson='';toast('Published to BlueTube');ld();}catch(e){st.textContent='';toast('Upload error: '+e.message);}}" +
            "async function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;const chk=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();if(!chk.ready){toast('Video is syncing from nearby devices.');return;}th.style.display='block';pl.src='/media/'+encodeURIComponent(v.fileName);pl.load();pl.playbackRate=spds[si];pl.play().catch(e=>toast('Tap play on video: '+e.message));nt.textContent=v.title;nm.textContent='@'+v.owner+(v.duration?' \u2022 '+v.duration:'')+' \u2022 '+fmtSz(v.sizeBytes);nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;v.deleted=true;v.updatedAt=Date.now();await fetch('/_delete_file',{method:'POST',body:'media|'+v.fileName});if(v.thumbName)await fetch('/_delete_file',{method:'POST',body:'media|'+v.thumbName});await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video deleted');ld();}" +
            "function renderVids(){cu=localStorage.getItem('bg_u')||'guest';const q=(vSearch.value||'').toLowerCase().trim();const list=vids.slice().reverse().filter(v=>!v.deleted&&(!q||(v.title+v.description+v.owner).toLowerCase().includes(q)));vl.innerHTML=list.map(v=>{const ok=readyMap[v.fileName];const thOk=v.thumbName&&thumbReadyMap[v.thumbName];return `<div class='cap'><div><div class='scr' style=\"${thOk?`background-image:url('/media/${encodeURIComponent(v.thumbName)}')`:'background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)'}\" onclick=\"playV('${v.id}')\"><div class='crt'></div><div style='display:flex;justify-content:space-between'><span class='bdg'>BLUETUBE</span><span class='bdg'>${v.duration?v.duration+' \u2022 ':''}${fmtSz(v.sizeBytes)}</span></div><div class='orb'>\u25B6</div><div style='display:flex;justify-content:space-between'><span class='bdg'>@${esc(v.owner)}</span><span class='bdg' style='color:${ok?'#56d364':'#f0883e'}'>${ok?'PLAY READY':'SYNCING VIDEO'}</span></div></div><div class='vtitle' onclick=\"playV('${v.id}')\">${esc(v.title)}</div><div class='vdesc'>${esc(v.description)}</div></div>${v.owner===cu?`<div style='margin-top:10px;display:flex;gap:8px'><div class='pill' style='padding:6px 14px;font-size:11px' onclick=\"openEd('${v.id}')\">Edit</div><div class='pill r' style='padding:6px 14px;font-size:11px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e;grid-column:1/-1\">No videos yet. Tap + Upload Video to publish!</div>';}" +
            "async function ld(){try{const raw=await(await fetch('/_bluedb/videos')).text();vids=JSON.parse(raw);let changed=(raw!==lastJson);lastJson=raw;for(const v of vids){if(v.deleted)continue;if(!readyMap[v.fileName]){const r=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();if(r.ready){readyMap[v.fileName]=true;changed=true;}}if(v.thumbName&&!thumbReadyMap[v.thumbName]){const tr=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.thumbName))).json();if(tr.ready){thumbReadyMap[v.thumbName]=true;changed=true;}}}if(changed)renderVids();}catch(e){}}" +
            "setInterval(ld,1200);ld();</script></body></html>";

        // 2. BlueGram Social (social.html)
        String socialHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".av{display:inline-flex;align-items:center;justify-content:center;width:40px;height:40px;border-radius:999px;font-weight:800;font-size:16px;color:#05080f;margin-right:10px;flex-shrink:0;box-shadow:0 4px 12px rgba(0,0,0,.4)}" +
            ".cmt{background:rgba(5,8,15,.45);border:1px solid rgba(255,255,255,.06);padding:8px 12px;border-radius:14px;margin-top:6px;font-size:13px;display:flex;justify-content:space-between;align-items:center}" +
            ".pimg{width:100%;max-height:340px;object-fit:cover;border-radius:18px;margin-top:10px;border:1px solid rgba(255,255,255,.1);display:block}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' id='lc' style='margin-top:0'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>BlueGram Account</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>Create once or sign in with your credentials from any device.</div>" +
            "<input id='u' placeholder='Username (e.g. sanchu)' onkeydown=\"if(event.key==='Enter')p.focus()\">" +
            "<input id='p' type='password' placeholder='Passcode (Press Enter)' onkeydown=\"if(event.key==='Enter')auth()\">" +
            "<div class='pill g' style='margin-top:4px' onclick='auth()'>Sign In / Create Account</div>" +
            "</div>" +
            "<div class='card' id='pc' style='display:none;margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;gap:8px'>" +
            "<div style='display:flex;align-items:center'><div id='pav' class='av'>U</div><div><b id='ptit'></b> <span id='pbdg' style='font-size:11px;padding:2px 8px;border-radius:999px;background:rgba(88,166,255,.18);color:#79c0ff'></span><div id='pbio' style='color:#8b949e;font-size:12px;margin-top:2px'></div></div></div>" +
            "<div style='display:flex;gap:6px'><div class='pill' style='padding:6px 12px' onclick=\"ep.style.display=ep.style.display==='none'?'block':'none'\">Edit</div><div class='pill r' style='padding:6px 12px' onclick='logout()'>Out</div></div>" +
            "</div>" +
            "<div id='ep' style='display:none;margin-top:12px;padding-top:12px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='dn' placeholder='Display Name'>" +
            "<input id='bg' placeholder='Status Badge'>" +
            "<input id='bi' placeholder='Bio'>" +
            "<select id='cl'><option value='#3fb950'>Emerald Green</option><option value='#58a6ff'>Cyber Blue</option><option value='#ff7b72'>Coral Red</option><option value='#d2a8ff'>Neon Purple</option><option value='#f0883e'>Retro Amber</option></select>" +
            "<div class='pill g' style='margin-top:4px' onclick='saveProf()'>Save Profile</div>" +
            "</div></div>" +
            "<div class='card'><textarea id='pt' rows='3' placeholder='Share a post with everyone...'></textarea>" +
            "<div style='display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:4px'>" +
            "<div class='pill g' onclick='pub()'>Publish Post</div>" +
            "<label class='pill' style='cursor:pointer'>+ Photo<input type='file' id='pimg' accept='image/*' style='display:none' onchange=\"imgLbl.textContent=this.files[0]?this.files[0].name:''\"></label>" +
            "<span id='imgLbl' style='font-size:12px;color:#8b949e'></span>" +
            "</div></div>" +
            "<div id='fd'></div><div id='toast' class='toast'></div>" +
            "<script>t_gram.className='pill active-g';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'',users=[],posts=[],imgReadyMap={},lastSnap='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function logout(){cu='';localStorage.removeItem('bg_u');refreshUsr();renderProf();renderFeed();toast('Signed out');}" +
            "function compressImgBlob(file){return new Promise(res=>{if(!file){res(null);return;}const u=URL.createObjectURL(file);const im=new Image();im.onload=()=>{const c=document.createElement('canvas');const max=720;const sc=Math.min(1,max/Math.max(im.width,im.height));c.width=Math.round(im.width*sc);c.height=Math.round(im.height*sc);c.getContext('2d').drawImage(im,0,0,c.width,c.height);URL.revokeObjectURL(u);c.toBlob(b=>res(b),'image/jpeg',0.72);};im.onerror=()=>{URL.revokeObjectURL(u);res(null);};im.src=u;});}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value;if(!uv||!pv){toast('Enter username & passcode');return;}try{const r=await fetch('/api/auth',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({u:uv,p:pv})});const a=await r.json();if(!a.ok){toast(a.error||'Could not sign in');return;}cu=uv;localStorage.setItem('bg_u',cu);p.value='';refreshUsr();lastSnap='';toast('Signed in as @'+cu);loadAll();}catch(e){toast('Authentication unavailable');}}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('/_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';lastSnap='';toast('Profile saved');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Member',bio:'',color:'#3fb950'};pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Member';pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}if(!pt.value.trim()&&!pimg.files[0]){toast('Write text or attach a photo');return;}const ts=Date.now();let imageName='';if(pimg.files[0]){const blob=await compressImgBlob(pimg.files[0]);if(blob){imageName='img_'+meshId()+'.jpg';await fetch('/_upload?folder=social&name='+encodeURIComponent(imageName),{method:'POST',body:blob});}}await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify({id:'p_'+meshId(),author:cu,text:pt.value.trim(),imageName:imageName,time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),likes:[],comments:[],deleted:false,updatedAt:Date.now()})});pt.value='';pimg.value='';imgLbl.textContent='';lastSnap='';toast('Published');loadAll();}" +
            "const likeBusy=new Set();async function likeP(id,el){if(!cu){toast('Sign in to like');return;}id=String(id||'');if(!id||likeBusy.has(id))return;const post=posts.find(x=>String(x.id||'')===id);if(!post){toast('Post not found. Refresh BlueGram and try again.');return;}const liked=!(Array.isArray(post.likes)&&post.likes.includes(cu));const oldLabel=el?el.textContent:'';likeBusy.add(id);if(el){el.style.pointerEvents='none';el.style.opacity='.55';el.textContent='Saving…';}try{let data=null,lastFailure=null;for(let attempt=0;attempt<2;attempt++){try{const response=await fetch('/api/post/like',{method:'POST',headers:{'Content-Type':'application/json; charset=UTF-8','Accept':'application/json'},cache:'no-store',body:JSON.stringify({postId:id,username:cu,liked:liked})});const raw=await response.text();try{data=JSON.parse(raw);}catch(parseError){throw new Error('BlueGram returned an invalid response. Please refresh and retry.');}if(!response.ok||!data.ok)throw new Error(data.error||('Like request failed ('+response.status+').'));lastFailure=null;break;}catch(e){lastFailure=e;if(attempt===0){await new Promise(resolve=>setTimeout(resolve,300));continue;}}}if(lastFailure)throw lastFailure;const current=posts.find(x=>String(x.id||'')===id);if(current)current.likes=Array.isArray(data.likes)?data.likes:current.likes;lastSnap='';renderFeed();loadAll();}catch(e){const message=e&&e.message?e.message:'Could not update the like. Please retry.';toast(message);fetch('/api/log',{method:'POST',body:'BlueGram like failed for '+id+': '+message}).catch(()=>{});}finally{likeBusy.delete(id);if(el){el.style.pointerEvents='';el.style.opacity='';el.textContent=oldLabel;}}}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;const p=posts.find(x=>x.id===id);p.comments=p.comments||[];p.comments.push({cid:'c_'+meshId(),updatedAt:Date.now(),author:cu,text:inp.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});p.updatedAt=Date.now();inp.value='';await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;const c=p.comments.find(x=>x.cid===cid&&x.author===cu);if(!c)return;c.deleted=true;c.updatedAt=Date.now();p.updatedAt=c.updatedAt;await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;p.deleted=true;p.updatedAt=Date.now();if(p.imageName)await fetch('/_delete_file',{method:'POST',body:'social|'+p.imageName});await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};const lk=(p.likes||[]).includes(cu);const imgOk=p.imageName&&imgReadyMap[p.imageName];return `<div class='card'><div style='display:flex;align-items:center'><div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div><div><b>${esc(um.displayName||p.author)}</b> ${um.badge?`<span style='font-size:10px;padding:2px 8px;border-radius:999px;background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:''}<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div>${p.text?`<p style='margin:10px 0;font-size:15px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(p.text)}</p>`:''}${p.imageName?(imgOk?`<img class='pimg' src='/social/${encodeURIComponent(p.imageName)}'>`:`<div style='margin-top:10px;padding:12px;border-radius:16px;background:rgba(255,255,255,.04);color:#f0883e;font-size:12px'>Syncing photo from mesh...</div>`):''}<div style='display:flex;gap:8px;margin-top:10px'><div class='pill ${lk?'liked':''}' data-post=\"${esc(p.id||'')}\" onclick=\"likeP(this.dataset.post,this)\">\u2665 ${(p.likes||[]).length}</div>${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>${(p.comments||[]).filter(c=>!c.deleted).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\u2715</span>`:''}</div>`).join('')}<div style='display:flex;gap:6px;margin-top:8px'><input id='ci_${p.id}' style='margin:0' placeholder='Write a comment...' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\"><div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts yet. Share the first post!</div>';}" +
            "async function loadAll(){try{const uRaw=await(await fetch('/_bluedb/users')).text();const pRaw=await(await fetch('/_bluedb/posts')).text();let changed=(uRaw+pRaw!==lastSnap);lastSnap=uRaw+pRaw;users=JSON.parse(uRaw);posts=JSON.parse(pRaw);for(const p of posts){if(!p.deleted&&p.imageName&&!imgReadyMap[p.imageName]){const r=await(await fetch('/api/ready?folder=social&name='+encodeURIComponent(p.imageName))).json();if(r.ready){imgReadyMap[p.imageName]=true;changed=true;}}}if(changed){renderProf();renderFeed();}}catch(e){}}" +
            "setInterval(loadAll,1200);loadAll();</script></body></html>";

        // 3. BlueVault - Files & Information Hub (vault.html)
        String vaultHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>Share Files & Information</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>Share any APK, PDF, ZIP, audio, document, or info note across every device automatically.</div>" +
            "<input id='ft' placeholder='Title / Topic'>" +
            "<textarea id='fn' rows='2' placeholder='Information, guide, credentials, or description...'></textarea>" +
            "<input type='file' id='ff'>" +
            "<div style='display:flex;align-items:center;gap:10px;margin-top:4px'><div class='pill' onclick='shareItem()'>Publish to Shared Vault</div><span id='vst' style='color:#56d364;font-size:12px'></span></div>" +
            "</div>" +
            "<input id='fSearch' placeholder='Search files or info notes...' style='margin-top:12px' oninput='renderVault()'>" +
            "<div id='fl'></div><div id='toast' class='toast'></div>" +
            "<script>t_vault.className='pill active-b';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',items=[],fileReadyMap={},lastV='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function fmtSz(b){if(!b)return 'NOTE';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function extTag(n){if(!n||!n.includes('.'))return 'INFO';return n.split('.').pop().toUpperCase().slice(0,5);}" +
            "async function shareItem(){cu=localStorage.getItem('bg_u')||'guest';const f=ff.files[0];if(!f&&!ft.value.trim()&&!fn.value.trim()){toast('Add a file or info note');return;}vst.textContent='Publishing...';try{let stored='',orig='',mime='',sz=0;if(f){stored=meshId()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');orig=f.name;mime=f.type||'application/octet-stream';sz=f.size;await fetch('/_upload?folder=vault&name='+encodeURIComponent(stored),{method:'POST',body:f});}await fetch('/_bluedb/files',{method:'POST',body:JSON.stringify({id:'f_'+meshId(),fileName:stored,displayName:orig,mimeType:mime,sizeBytes:sz,title:ft.value.trim()||orig||'Shared Info',note:fn.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});ft.value='';fn.value='';ff.value='';vst.textContent='';lastV='';toast('Published to all devices');ldV();}catch(e){vst.textContent='';toast('Share error: '+e.message);}}" +
            "function saveDl(id){const x=items.find(i=>i.id===id);if(!x||!x.fileName)return;if(!fileReadyMap[x.fileName]){toast('File still syncing from mesh...');return;}if(window.BlueBridge){toast(BlueBridge.saveToDownloads('vault',x.fileName,x.displayName||x.fileName,x.mimeType));}else{window.open('/vault/'+encodeURIComponent(x.fileName));}}" +
            "async function delF(id){const x=items.find(i=>i.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();if(x.fileName)await fetch('/_delete_file',{method:'POST',body:'vault|'+x.fileName});await fetch('/_bluedb/files',{method:'POST',body:JSON.stringify(x)});lastV='';toast('Deleted');ldV();}" +
            "function renderVault(){cu=localStorage.getItem('bg_u')||'guest';const q=(fSearch.value||'').toLowerCase().trim();const list=items.slice().reverse().filter(x=>!x.deleted&&(!q||((x.title||'')+(x.note||'')+(x.owner||'')+(x.displayName||'')).toLowerCase().includes(q)));fl.innerHTML=list.map(x=>{const has=!!x.fileName;const ok=has&&fileReadyMap[x.fileName];return `<div class='card'><div style='display:flex;justify-content:space-between;align-items:center;gap:8px'><b style='font-size:15px'>${esc(x.title)}</b><span style='font-family:monospace;font-size:10px;color:#a5d6ff;border:1px solid rgba(255,255,255,.15);border-radius:999px;padding:3px 9px'>${has?extTag(x.displayName||x.fileName):'INFO'} \u2022 ${fmtSz(x.sizeBytes)}</span></div>${x.note?`<div style='color:#c9d1d9;font-size:13px;margin-top:8px;white-space:pre-wrap;user-select:text'>${esc(x.note)}</div>`:''}<div style='color:#8b949e;font-size:11px;margin-top:8px'>@${esc(x.owner)}${has?(ok?` \u2022 <span style='color:#56d364'>READY</span>`:` \u2022 <span style='color:#f0883e'>SYNCING...</span>`):''}</div><div style='margin-top:10px;display:flex;gap:8px'>${has?`<div class='pill' data-i='${x.id}' style='padding:6px 14px;font-size:11px' onclick='saveDl(this.dataset.i)'>Save</div>`:''}${x.owner===cu?`<div class='pill r' data-i='${x.id}' style='padding:6px 14px;font-size:11px' onclick='delF(this.dataset.i)'>Delete</div>`:''}</div></div>`;}).join('')||`<div class='card' style='color:#8b949e'>Nothing shared yet. Publish a file or note above!</div>`;}" +
            "async function ldV(){try{const raw=await(await fetch('/_bluedb/files')).text();items=JSON.parse(raw);let changed=(raw!==lastV);lastV=raw;for(const x of items){if(x.deleted||!x.fileName||fileReadyMap[x.fileName])continue;const r=await(await fetch('/api/ready?folder=vault&name='+encodeURIComponent(x.fileName))).json();if(r.ready){fileReadyMap[x.fileName]=true;changed=true;}}if(changed)renderVault();}catch(e){}}" +
            "setInterval(ldV,1200);ldV();</script></body></html>";

        // 4. BlueTools - Bulletins & shared links (tools.html)
        String toolsHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>Bulletin Board</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>Short announcements that sync to every nearby device.</div>" +
            "<textarea id='bt' rows='2' placeholder='Write a bulletin...'></textarea>" +
            "<div class='pill' onclick='postB()'>Post Bulletin</div>" +
            "</div><div id='bl'></div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>Shared Tools & Links</h3>" +
            "<input id='tt' placeholder='Name'><input id='tu' placeholder='Link or short instructions'>" +
            "<div class='pill' onclick='postT()'>Add Tool</div>" +
            "</div><div id='tl'></div><div id='toast' class='toast'></div>" +
            "<script>t_tools.className='pill active-b';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',bls=[],tls=[],lastT='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/'/g,'&#39;');}" +
            "async function postB(){cu=localStorage.getItem('bg_u')||'guest';const v=bt.value.trim();if(!v){toast('Write something first');return;}await fetch('/_bluedb/bulletins',{method:'POST',body:JSON.stringify({id:'b_'+meshId(),text:v,owner:cu,deleted:false,updatedAt:Date.now()})});bt.value='';lastT='';toast('Bulletin posted');ldT();}" +
            "async function postT(){cu=localStorage.getItem('bg_u')||'guest';const n=tt.value.trim();if(!n){toast('Enter a name');return;}await fetch('/_bluedb/tools',{method:'POST',body:JSON.stringify({id:'t_'+meshId(),title:n,info:tu.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});tt.value='';tu.value='';lastT='';toast('Tool added');ldT();}" +
            "async function delItem(col,id){const arr=col==='bulletins'?bls:tls;const x=arr.find(i=>i.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();await fetch('/_bluedb/'+col,{method:'POST',body:JSON.stringify(x)});lastT='';ldT();}" +
            "function renderT(){cu=localStorage.getItem('bg_u')||'guest';bl.innerHTML=bls.slice().reverse().filter(x=>!x.deleted).map(x=>`<div class='card'><div style='white-space:pre-wrap;user-select:text'>${esc(x.text)}</div><div style='color:#8b949e;font-size:11px;margin-top:8px'>@${esc(x.owner)}</div>${x.owner===cu?`<div class='pill r' data-c='bulletins' data-i='${x.id}' style='margin-top:8px;padding:6px 14px;font-size:11px' onclick='delItem(this.dataset.c,this.dataset.i)'>Delete</div>`:''}</div>`).join('');tl.innerHTML=tls.slice().reverse().filter(x=>!x.deleted).map(x=>`<div class='card'><b>${esc(x.title)}</b><div style='color:#c9d1d9;font-size:13px;margin-top:6px;white-space:pre-wrap;user-select:text'>${esc(x.info)}</div><div style='color:#8b949e;font-size:11px;margin-top:8px'>@${esc(x.owner)}</div>${x.owner===cu?`<div class='pill r' data-c='tools' data-i='${x.id}' style='margin-top:8px;padding:6px 14px;font-size:11px' onclick='delItem(this.dataset.c,this.dataset.i)'>Delete</div>`:''}</div>`).join('');}" +
            "async function ldT(){try{const a=await(await fetch('/_bluedb/bulletins')).text();const b=await(await fetch('/_bluedb/tools')).text();if(a+b!==lastT){lastT=a+b;bls=JSON.parse(a);tls=JSON.parse(b);renderT();}}catch(e){}}" +
            "setInterval(ldT,1500);ldT();</script></body></html>";

        // 5. Debug (debug.html)
        String debugHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "pre{white-space:pre-wrap;word-break:break-word;font-size:11px;color:#a5d6ff;margin:0;user-select:text}</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'><h3 style='margin:0 0 8px;font-size:16px'>Mesh Diagnostics</h3><pre id='dsum'>Loading...</pre>" +
            "<div style='display:flex;gap:8px;flex-wrap:wrap;margin-top:10px'>" +
            "<div class='pill' onclick='copyRep()'>Copy Report</div>" +
            "<div class='pill' onclick='restartRadio()'>Restart Radio</div>" +
            "<div class='pill r' onclick='clearLogs()'>Clear Logs</div></div></div>" +
            "<div class='card'><h3 style='margin:0 0 8px;font-size:14px'>Peers</h3><pre id='dpeers'></pre></div>" +
            "<div class='card'><h3 style='margin:0 0 8px;font-size:14px'>Missing Assets</h3><pre id='dmiss'></pre></div>" +
            "<div class='card'><h3 style='margin:0 0 8px;font-size:14px'>Logs</h3><pre id='dlogs'></pre></div><div id='toast' class='toast'></div>" +
            "<script>t_dbg.className='pill active-b';" + statusJs +
            "let rep='';" +
            "function copyRep(){if(window.BlueBridge){BlueBridge.copyText(rep);toast('Report copied');}else if(navigator.clipboard){navigator.clipboard.writeText(rep);toast('Report copied');}}" +
            "async function restartRadio(){await fetch('/api/radio/restart',{method:'POST'});toast('Restarting BLE radio...');}" +
            "async function clearLogs(){await fetch('/api/logs/clear',{method:'POST'});toast('Logs cleared');ldD();}" +
            "async function ldD(){try{const d=await(await fetch('/api/debug')).json();const sum=['Node #'+d.nodeId,d.deviceModel+' (SDK '+d.sdkInt+')','Bluetooth: '+(d.btOn?'ON':'OFF')+' | Perms: '+(d.permsOk?'OK':'MISSING')+' | Location: '+(d.locOk?'OK':'OFF'),'Mesh: '+(d.meshRunning?'running':'stopped')+' | Adv: '+d.advState+' | Scan: '+d.scanState,'PSM: '+d.psm+' | State hash: '+d.stateHash,'Packets: '+d.packetsSeen+' | Beacons: '+d.beaconsSeen,'Sync OK: '+d.syncOkCount+' | Sync fail: '+d.syncFailCount,'Video: '+Number(d.videoPendingAssets||0)+' pending asset(s) | '+Number(d.videoSessionsActive||0)+' active session(s)','DB: '+JSON.stringify(d.dbCounts),'Last error: '+(d.lastError||'none')].join('\\n');dsum.textContent=sum;dpeers.textContent=d.peers.length?d.peers.map(p=>'#'+p.nodeId+' rssi '+p.rssi+' psm '+p.psm+' hash '+p.hash+' seen '+p.ageSec+'s ago - '+p.lastResult).join('\\n'):'No peers yet';dmiss.textContent=d.missingAssets.length?d.missingAssets.join('\\n'):'None';dlogs.textContent=d.logs.join('\\n');rep=sum+'\\n\\nPEERS\\n'+dpeers.textContent+'\\n\\nMISSING\\n'+dmiss.textContent+'\\n\\nLOGS\\n'+dlogs.textContent;}catch(e){dsum.textContent='Debug fetch failed: '+e.message;}}" +
            "setInterval(ldD,1500);ldD();</script></body></html>";

        String[][] pages = {
            {"index.html", tubeHtml},
            {"social.html", socialHtml},
            {"vault.html", vaultHtml},
            {"tools.html", toolsHtml},
            {"debug.html", debugHtml}
        };
        for (String[] pg : pages) {
            try (OutputStream fos = new FileOutputStream(new File(siteRoot, pg[0]))) {
                fos.write(pg[1].getBytes(StandardCharsets.UTF_8));
            } catch (Exception e) {
                recordError("SITE_WRITE", pg[0] + ": " + e.getMessage());
            }
        }
    }
}
