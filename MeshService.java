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
    // Standard 16-bit Bluetooth Base UUID (0xCAFE) -> uses compact 18-byte AD Type 0x16 (fits inside 31-byte legacy BLE limit)
    private static final UUID SERVICE_UUID = UUID.fromString("0000cafe-0000-1000-8000-00805f9b34fb");
    private static final UUID REQ_UUID     = UUID.fromString("0000caf1-0000-1000-8000-00805f9b34fb");
    private static final UUID RESP_UUID    = UUID.fromString("0000caf2-0000-1000-8000-00805f9b34fb");

    static class PeerNode {
        String nodeId;
        volatile BluetoothDevice device;
        volatile int stateHash;
        volatile int l2capPsm;
        volatile int rssi;
        volatile long lastSeenMs;
        volatile long lastAttemptMs;
        volatile long lastSuccessMs;
        volatile long retryAfterMs;
        volatile int consecutiveFailures;
        volatile String lastResult = "Discovered";
        volatile boolean incomingSyncInProgress;
    }

    static class Assembly {
        int total = -1;
        long updated = System.currentTimeMillis();
        long bytesReceived = 0L;
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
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

    private final ScheduledExecutorService socketWatchdog = Executors.newSingleThreadScheduledExecutor();
    private final ReentrantLock dbLock = new ReentrantLock();
    private final ReentrantLock syncLock = new ReentrantLock();
    private final ReentrantLock advLock = new ReentrantLock();
    private final ReentrantLock scanLock = new ReentrantLock();
    private final Semaphore notifyAck = new Semaphore(0);

    private final Map<String, PeerNode> peers = new ConcurrentHashMap<>();
    private final Map<Integer, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<String> debugLogs = new ConcurrentLinkedDeque<>();

    private final AtomicInteger totalBlePackets = new AtomicInteger(0);
    private final AtomicInteger blueNetBeacons = new AtomicInteger(0);
    private final AtomicInteger syncSuccessCount = new AtomicInteger(0);
    private final AtomicInteger syncFailCount = new AtomicInteger(0);

    private String nodeId;
    private int myL2capPsm = 0;
    private int lastAdvertisedHash = 0;
    private int lastAdvertisedPsm = -1;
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
            advState = "Broadcasting (21B)";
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
        int exponent = Math.max(0, Math.min(4, failures - 1));
        return Math.min(30000L, 2000L << exponent);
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
                        boolean expired = (now - e.getValue().lastSeenMs) > 35000;
                        if (expired) logEvent("MESH", "Peer #" + e.getKey() + " timed out");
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

                    boolean missingLocal = hasMissingLocalAssets();
                    boolean shouldInitiate = false;

                    for (PeerNode p : peers.values()) {
                        if (p.incomingSyncInProgress || now < p.retryAfterMs) continue;
                        boolean peerDiffers = (p.stateHash != myHash) || missingLocal;
                        if (!peerDiffers) continue;
                        // Ensure peer beacon is fresh so we never dial a rotated RPA or stale PSM.
                        if ((now - p.lastSeenMs) > 7000L) continue;

                        // Lower nodeId is Primary Initiator (800ms); higher nodeId waits 14s.
                        boolean iAmPrimaryInitiator = nodeId.compareTo(p.nodeId) < 0;
                        long waitMs = iAmPrimaryInitiator ? 800L : 14000L;
                        if ((now - p.lastAttemptMs) > waitMs) {
                            shouldInitiate = true;
                            break;
                        }
                    }

                    if (shouldInitiate && !syncingNow) {
                        triggerInstantSync(false);
                    } else if (!syncingNow) {
                        if (peers.isEmpty()) {
                            syncStatus = "Scanning Mesh...";
                        } else if (lastSyncCompletedMs > 0 && !missingLocal) {
                            syncStatus = "Synced (" + peers.size() + ")";
                        } else {
                            syncStatus = peers.size() + " Peer" + (peers.size() > 1 ? "s" : "") + " Found";
                        }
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
                String saved = new String(readBytes(new FileInputStream(idFile)), StandardCharsets.UTF_8).trim();
                if (saved.length() == 6) {
                    nodeId = saved;
                    return;
                }
            }
        } catch (Exception ignored) {}
        nodeId = String.format(Locale.US, "%06X", new Random().nextInt(0x1000000));
        try (FileOutputStream fos = new FileOutputStream(idFile)) {
            fos.write(nodeId.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    // Hashes BOTH JSON CRDT collections AND local binary file inventory so sync never stops until media files arrive
    private int computeStateFingerprint() {
        dbLock.lock();
        try {
            CRC32 crc = new CRC32();
            String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
            for (String c : cols) {
                String keyField = c.equals("users") ? "u" : "id";
                String canonical = mergeCollectionJson("[]", readDbRaw(c), keyField);
                crc.update(canonical.getBytes(StandardCharsets.UTF_8));
            }
            String[] folders = {"media", "social", "vault"};
            for (String folder : folders) {
                File dir = new File(siteRoot, folder);
                String[] names = dir.list();
                if (names != null) {
                    Arrays.sort(names);
                    for (String n : names) {
                        if (n.endsWith(".part")) continue;
                        File f = new File(dir, n);
                        if (f.isFile() && f.length() > 0) {
                            crc.update((folder + "/" + n + ":" + f.length()).getBytes(StandardCharsets.UTF_8));
                        }
                    }
                }
            }
            return (int) crc.getValue();
        } finally {
            dbLock.unlock();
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
                    notifyAck.release();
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
                    if (id <= 0 || idx < 0 || total <= 0 || total > MAX_GATT_REQUEST_PARTS || idx >= total) {
                        rxMap.remove(id);
                        return;
                    }
                    if (!rxMap.containsKey(id) && rxMap.size() >= MAX_GATT_INFLIGHT_REQUESTS) return;
                    Assembly a = rxMap.computeIfAbsent(id, k -> new Assembly());
                    if (a.total != -1 && a.total != total) {
                        rxMap.remove(id);
                        return;
                    }
                    a.total = total;
                    a.updated = System.currentTimeMillis();
                    byte[] chunk = Arrays.copyOfRange(val, 12, val.length);
                    byte[] previous = a.parts.put(idx, chunk);
                    if (previous != null) a.bytesReceived -= previous.length;
                    a.bytesReceived += chunk.length;
                    if (a.bytesReceived > MAX_GATT_REQUEST_BYTES) {
                        rxMap.remove(id);
                        return;
                    }
                    if (a.parts.size() == a.total) {
                        rxMap.remove(id);
                        ByteArrayOutputStream full = new ByteArrayOutputStream();
                        for (int i = 0; i < a.total; i++) {
                            byte[] part = a.parts.get(i);
                            if (part != null) full.write(part, 0, part.length);
                        }
                        new Thread(() -> handleGattRequest(dev, id, full.toByteArray())).start();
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

            // 3. BLE Scanner (unfiltered hardware scan + Java magic-byte filter for maximum OEM compatibility)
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

                    String originId = new String(d, 2, 6, StandardCharsets.UTF_8);
                    if (originId.equals(nodeId)) return;

                    ByteBuffer bb = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN);
                    int remoteHash = bb.getInt(8);
                    int remotePsm = bb.getShort(12) & 0xFFFF;

                    boolean isNew = !peers.containsKey(originId);
                    PeerNode p = peers.computeIfAbsent(originId, k -> new PeerNode());
                    int prevPsm = p.l2capPsm;
                    long seenAt = System.currentTimeMillis();
                    p.nodeId = originId;
                    p.device = res.getDevice();
                    p.stateHash = remoteHash;
                    p.l2capPsm = remotePsm;
                    p.rssi = res.getRssi();
                    p.lastSeenMs = seenAt;
                    // Start the role-election timer when this peer is first discovered.
                    // Without this, lastAttemptMs=0 makes the 14s secondary delay expire immediately.
                    if (isNew) p.lastAttemptMs = seenAt;

                    if (isNew) {
                        logEvent("MESH", "Discovered Peer #" + originId + " (RSSI " + p.rssi + "dBm, PSM=" + remotePsm + ", Hash=" + Integer.toHexString(remoteHash) + ")");
                    } else if (prevPsm != remotePsm) {
                        logEvent("MESH", "Peer #" + originId + " updated PSM " + prevPsm + " -> " + remotePsm);
                    }

                    int localHash = computeStateFingerprint();
                    boolean needsSync = (remoteHash != localHash) || hasMissingLocalAssets();
                    long now = System.currentTimeMillis();
                    if (needsSync && !syncingNow && !p.incomingSyncInProgress && now >= p.retryAfterMs) {
                        boolean iAmPrimaryInitiator = nodeId.compareTo(originId) < 0;
                        long roleDelay = iAmPrimaryInitiator ? 800L : 14000L;
                        if ((now - p.lastAttemptMs) > roleDelay) {
                            triggerInstantSync(false);
                        }
                    }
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
                    Thread session = new Thread(() -> handleL2capSession(client), "BlueNet-L2CAP-Session");
                    session.setDaemon(true);
                    session.start();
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

            // Compact 21-byte packet: 3B Flags + 18B ServiceData (0x16 + 2B 0xCAFE + 14B payload)
            AdvertiseData ad = new AdvertiseData.Builder()
                    .setIncludeDeviceName(false)
                    .setIncludeTxPowerLevel(false)
                    .addServiceData(new ParcelUuid(SERVICE_UUID), buf.array())
                    .build();

            lastAdvertisedHash = stateHash;
            lastAdvertisedPsm = myL2capPsm;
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
            scanner.startScan(null, ss, activeScanCallback);
            isScanning = true;
            scanState = "Scanning (Low-Latency)";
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

    private void triggerInstantSync(boolean manualOverride) {
        if (syncingNow) return;
        new Thread(() -> syncAllPeersNow(manualOverride)).start();
    }

    // --- Bidirectional L2CAP Session Server (DB Merge + Pull + Push in Single Connection) ---
    private void handleL2capSession(BluetoothSocket sock) {
        PeerNode sessionPeer = null;
        String remoteNodeId = null;
        boolean sawSyncCommand = false;
        boolean completed = false;
        try (BluetoothSocket s = sock; IdleSocketGuard guard = new IdleSocketGuard(s, 20000L, "L2CAP_SRV")) {
            DataInputStream dis = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));

            while (true) {
                int cmd;
                try {
                    cmd = dis.readByte();
                    guard.touch();
                } catch (EOFException eof) {
                    break;
                }

                if (cmd == 1) { // CMD_SYNC_DB
                    remoteNodeId = dis.readUTF();
                    sawSyncCommand = true;
                    sessionPeer = peers.computeIfAbsent(remoteNodeId, k -> new PeerNode());
                    sessionPeer.nodeId = remoteNodeId;
                    try { sessionPeer.device = s.getRemoteDevice(); } catch (Exception ignored) {}
                    sessionPeer.lastSeenMs = System.currentTimeMillis();
                    sessionPeer.lastAttemptMs = sessionPeer.lastSeenMs;
                    sessionPeer.incomingSyncInProgress = true;
                    sessionPeer.lastResult = "Syncing (Server)";
                    int len = dis.readInt();
                    if (len < 0 || len > 15_000_000) break;
                    byte[] inBytes = new byte[len];
                    dis.readFully(inBytes);
                    guard.touch();

                    mergeMeshBundle(new String(inBytes, StandardCharsets.UTF_8));
                    byte[] outBytes = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
                    dos.writeInt(outBytes.length);
                    dos.write(outBytes);

                    List<String> needed = getMissingAssetPaths();
                    dos.writeInt(needed.size());
                    for (String relPath : needed) {
                        dos.writeUTF(relPath);
                    }
                    dos.flush();
                    guard.touch();
                    logEvent("L2CAP_SRV", "Merged DB with Peer #" + remoteNodeId + " (" + len + "B rx, " + outBytes.length + "B tx)");

                    // Final hash/success is recorded only after CMD_END (9), after all asset
                    // pulls and pushes have completed. Do not mark a partial session as synced.
                } else if (cmd == 2) { // CMD_GET_FILE
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = safeAssetName(dis.readUTF());
                    guard.touch();
                    if (!isAllowedAssetFolder(folder) || name == null) {
                        dos.writeLong(-1L);
                        dos.flush();
                        continue;
                    }
                    File f = new File(new File(siteRoot, folder), name);
                    if (f.exists() && f.isFile() && f.length() > 0) {
                        dos.writeLong(f.length());
                        try (InputStream fis = new BufferedInputStream(new FileInputStream(f))) {
                            byte[] buf = new byte[32768];
                            int n;
                            while ((n = fis.read(buf)) != -1) {
                                dos.write(buf, 0, n);
                                guard.touch();
                            }
                        }
                        logEvent("L2CAP_SRV", "Sent file " + folder + "/" + name + " (" + f.length() + "B)");
                    } else {
                        dos.writeLong(-1L);
                    }
                    dos.flush();
                    guard.touch();
                } else if (cmd == 3) { // CMD_PUT_FILE
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = safeAssetName(dis.readUTF());
                    long totalLen = dis.readLong();
                    guard.touch();
                    if (!isAllowedAssetFolder(folder) || name == null || totalLen <= 0 || totalLen > MAX_HTTP_UPLOAD_BYTES) break;

                    File dir = new File(siteRoot, folder);
                    dir.mkdirs();
                    File dest = new File(dir, name);
                    File tmp = new File(dir, name + ".part");
                    try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(tmp))) {
                        byte[] buf = new byte[32768];
                        long rem = totalLen;
                        while (rem > 0) {
                            int r = dis.read(buf, 0, (int) Math.min(buf.length, rem));
                            if (r <= 0) break;
                            fos.write(buf, 0, r);
                            rem -= r;
                            guard.touch();
                        }
                    }
                    boolean saved = tmp.length() == totalLen && replaceFileAtomically(tmp, dest);
                    if (saved) {
                        dos.writeBoolean(true);
                        logEvent("L2CAP_SRV", "Received file " + folder + "/" + name + " (" + totalLen + "B)");
                    } else {
                        tmp.delete();
                        dos.writeBoolean(false);
                    }
                    dos.flush();
                    guard.touch();
                } else if (cmd == 9) {
                    completed = sawSyncCommand;
                    break;
                } else {
                    break;
                }
            }
        } catch (Exception e) {
            logEvent("L2CAP_SRV", "Session ended: " + e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
        } finally {
            if (sessionPeer != null) {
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
                    markPeerSyncFailure(sessionPeer, "inbound L2CAP interrupted");
                    logEvent("L2CAP_SRV", "Incomplete sync with Peer #" + remoteNodeId);
                }
            }
        }
    }

    // --- Bidirectional Client Sync Engine ---
    private void syncAllPeersNow(boolean manualOverride) {
        if (peers.isEmpty() || !hasBlePermissions()) return;
        if (!syncLock.tryLock()) return;
        syncingNow = true;
        boolean anySynced = false;

        pauseBleScan();
        try { Thread.sleep(120); } catch (InterruptedException ignored) {}

        try {
            for (PeerNode p : new ArrayList<>(peers.values())) {
                long now = System.currentTimeMillis();
                if (p.incomingSyncInProgress) continue;
                if (!manualOverride && now < p.retryAfterMs) continue;
                if (!manualOverride && (now - p.lastSeenMs) > 7000L) continue;
                if (!manualOverride && p.stateHash == computeStateFingerprint() && !hasMissingLocalAssets()) {
                    p.lastResult = "Synced";
                    continue;
                }
                p.lastAttemptMs = now;
                long successAtStart = p.lastSuccessMs;
                int targetPsm = p.l2capPsm;
                BluetoothDevice targetDev = p.device;

                syncStatus = "Syncing #" + p.nodeId + "...";
                logEvent("SYNC", "Connecting to Peer #" + p.nodeId + " (PSM=" + targetPsm + ")...");

                boolean ok = false;
                if (Build.VERSION.SDK_INT >= 29 && targetPsm > 0) {
                    ok = syncPeerViaL2cap(p, targetDev, targetPsm);
                }
                if (!ok && !p.incomingSyncInProgress) {
                    logEvent("SYNC", "Falling back to GATT for Peer #" + p.nodeId);
                    ok = syncPeerViaGatt(targetDev);
                } else if (!ok) {
                    logEvent("SYNC", "GATT fallback skipped; inbound L2CAP session is active for Peer #" + p.nodeId);
                }

                if (ok) {
                    anySynced = true;
                    syncSuccessCount.incrementAndGet();
                    int newHash = computeStateFingerprint();
                    p.stateHash = newHash;
                    long successAt = System.currentTimeMillis();
                    p.lastSuccessMs = successAt;
                    p.lastAttemptMs = successAt;
                    p.consecutiveFailures = 0;
                    p.retryAfterMs = 0L;
                    p.lastResult = "Synced OK";
                    if (lastError.startsWith("L2CAP:") || lastError.startsWith("GATT:")) lastError = "";
                    logEvent("SYNC", "Completed sync with Peer #" + p.nodeId + " • NewHash=" + Integer.toHexString(newHash));
                } else if (p.lastSuccessMs > successAtStart) {
                    // An inbound session from this peer completed while our outbound attempt failed.
                    anySynced = true;
                    logEvent("SYNC", "Inbound sync completed with Peer #" + p.nodeId + "; ignoring duplicate outbound failure");
                } else if (p.incomingSyncInProgress) {
                    logEvent("SYNC", "Inbound sync still active for Peer #" + p.nodeId + "; retry suppressed");
                } else {
                    syncFailCount.incrementAndGet();
                    String failure = lastError.isEmpty() ? "transport error" : lastError;
                    markPeerSyncFailure(p, failure);
                    logEvent("SYNC", "Retry for Peer #" + p.nodeId + " deferred for " + peerRetryDelayMs(p.consecutiveFailures) + "ms");
                }
            }

            int finalHash = computeStateFingerprint();
            updateBeaconAdvertisement(finalHash, false);

            if (anySynced) {
                lastSyncCompletedMs = System.currentTimeMillis();
                syncStatus = "Synced (" + peers.size() + ")";
                promoteToForeground("Synced with " + peers.size() + " nearby device(s)");
            } else {
                syncStatus = peers.isEmpty() ? "Scanning Mesh..." : "Retrying Sync...";
            }
        } catch (Exception e) {
            recordError("SYNC", String.valueOf(e.getMessage()));
            syncStatus = "Sync Error";
        } finally {
            syncingNow = false;
            if (meshRunning) startBleScan();
            syncLock.unlock();
        }
    }

    private boolean syncPeerViaL2cap(PeerNode p, BluetoothDevice dev, int psm) {
        if (Build.VERSION.SDK_INT < 29 || psm <= 0) return false;
        try (BluetoothSocket sock = dev.createInsecureL2capChannel(psm);
             IdleSocketGuard guard = new IdleSocketGuard(sock, 6500L, "L2CAP")) {
            sock.connect();
            // Connection established: expand idle timeout to 20s per chunk for large binary transfers
            guard.setTimeout(20000L);

            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()));
            DataInputStream dis = new DataInputStream(new BufferedInputStream(sock.getInputStream()));

            // Step 1: Bidirectional CRDT DB Exchange
            byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
            dos.writeByte(1);
            dos.writeUTF(nodeId);
            dos.writeInt(myBundle.length);
            dos.write(myBundle);
            dos.flush();
            guard.touch();

            int respLen = dis.readInt();
            if (respLen <= 0 || respLen > 15_000_000) return false;
            byte[] resp = new byte[respLen];
            dis.readFully(resp);
            guard.touch();
            mergeMeshBundle(new String(resp, StandardCharsets.UTF_8));

            int serverNeededCount = dis.readInt();
            List<String> serverNeededFiles = new ArrayList<>();
            for (int i = 0; i < serverNeededCount; i++) {
                serverNeededFiles.add(dis.readUTF());
            }
            guard.touch();

            // Step 2: Pull missing binary assets from Server
            List<String> localNeeded = getMissingAssetPaths();
            for (String relPath : localNeeded) {
                String[] parts = relPath.split("/", 2);
                if (parts.length != 2) continue;
                syncStatus = "Pulling " + parts[1];
                dos.writeByte(2);
                dos.writeUTF(parts[0]);
                dos.writeUTF(parts[1]);
                dos.flush();
                guard.touch();

                long totalLen = dis.readLong();
                guard.touch();
                if (totalLen > 0 && totalLen <= 300_000_000L) {
                    File dir = new File(siteRoot, parts[0]);
                    dir.mkdirs();
                    File dest = new File(dir, parts[1]);
                    File tmp = new File(dir, parts[1] + ".part");
                    try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(tmp))) {
                        byte[] buf = new byte[32768];
                        long rem = totalLen;
                        while (rem > 0) {
                            int r = dis.read(buf, 0, (int) Math.min(buf.length, rem));
                            if (r <= 0) break;
                            fos.write(buf, 0, r);
                            rem -= r;
                            guard.touch();
                        }
                    }
                    if (tmp.length() == totalLen && replaceFileAtomically(tmp, dest)) {
                        logEvent("L2CAP_CLI", "Pulled " + relPath + " (" + totalLen + "B)");
                    } else {
                        tmp.delete();
                        recordError("L2CAP_CLI", "Could not save received file " + relPath);
                    }
                }
            }

            // Step 3: Push binary assets Server needs over the same socket
            for (String relPath : serverNeededFiles) {
                String[] parts = relPath.split("/", 2);
                if (parts.length != 2) continue;
                File src = new File(new File(siteRoot, parts[0]), parts[1]);
                if (!src.exists() || !src.isFile() || src.length() == 0) continue;

                syncStatus = "Sending " + parts[1];
                dos.writeByte(3);
                dos.writeUTF(parts[0]);
                dos.writeUTF(parts[1]);
                dos.writeLong(src.length());
                try (InputStream fis = new BufferedInputStream(new FileInputStream(src))) {
                    byte[] buf = new byte[32768];
                    int n;
                    while ((n = fis.read(buf)) != -1) {
                        dos.write(buf, 0, n);
                        guard.touch();
                    }
                }
                dos.flush();
                guard.touch();
                if (dis.readBoolean()) {
                    logEvent("L2CAP_CLI", "Pushed " + relPath + " (" + src.length() + "B)");
                }
                guard.touch();
            }

            dos.writeByte(9);
            dos.flush();
            return true;
        } catch (Exception e) {
            recordError("L2CAP", e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()));
            return false;
        }
    }

    private boolean syncPeerViaGatt(BluetoothDevice dev) {
        try {
            byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
            byte[] resp = callPeerGatt(dev, "POST", "/_mesh/sync", myBundle);
            if (resp == null || resp.length == 0) return false;
            String remoteJson = new String(resp, StandardCharsets.UTF_8);
            if (!remoteJson.startsWith("{")) return false;

            mergeMeshBundle(remoteJson);

            for (String relPath : getMissingAssetPaths()) {
                String[] parts = relPath.split("/", 2);
                if (parts.length != 2) continue;
                syncStatus = "Syncing " + parts[1];
                byte[] data = callPeerGatt(dev, "GET",
                        "/_mesh/file?folder=" + parts[0] + "&name=" + Uri.encode(parts[1]), new byte[0]);
                if (data != null && data.length > 0) {
                    File dir = new File(siteRoot, parts[0]);
                    dir.mkdirs();
                    File dest = new File(dir, parts[1]);
                    File tmp = new File(dir, parts[1] + ".part");
                    try (FileOutputStream fos = new FileOutputStream(tmp)) { fos.write(data); }
                    if (tmp.length() == data.length && replaceFileAtomically(tmp, dest)) {
                        logEvent("GATT_CLI", "Pulled " + relPath + " (" + data.length + "B)");
                    } else {
                        tmp.delete();
                        recordError("GATT_CLI", "Could not save received file " + relPath);
                    }
                }
            }
            return true;
        } catch (Exception e) {
            recordError("GATT", String.valueOf(e.getMessage()));
            return false;
        }
    }

    private List<String> getMissingAssetPaths() {
        List<String> missing = new ArrayList<>();
        dbLock.lock();
        try {
            collectMissingFromCol("videos", "thumbName", "media", missing);
            collectMissingFromCol("posts", "imageName", "social", missing);
            collectMissingFromCol("videos", "fileName", "media", missing);
            collectMissingFromCol("files", "fileName", "vault", missing);
        } finally {
            dbLock.unlock();
        }
        return missing;
    }

    private void collectMissingFromCol(String col, String keyField, String folder, List<String> out) {
        File dir = new File(siteRoot, folder);
        try {
            JSONArray arr = new JSONArray(readDbRaw(col));
            for (int i = 0; i < arr.length(); i++) {
                JSONObject o = arr.optJSONObject(i);
                if (o == null || o.optBoolean("deleted", false)) continue;
                String fn = o.optString(keyField, "");
                if (fn.isEmpty()) continue;
                String safeName = new File(fn).getName();
                File f = new File(dir, safeName);
                if (!f.exists() || f.length() == 0) {
                    String path = folder + "/" + safeName;
                    if (!out.contains(path)) out.add(path);
                }
            }
        } catch (JSONException ignored) {}
    }

    private boolean hasMissingLocalAssets() {
        return !getMissingAssetPaths().isEmpty();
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
            if ("POST".equals(method) && body != null && body.length > 0) {
                mergeMeshBundle(new String(body, StandardCharsets.UTF_8));
                updateBeaconAdvertisement(computeStateFingerprint(), false);
            }
            return buildMeshBundle().getBytes(StandardCharsets.UTF_8);
        }
        if (path.equals("/_mesh/file")) {
            String name = "", folder = "media";
            for (String kv : query.split("&")) {
                if (kv.startsWith("name=")) name = safeAssetName(Uri.decode(kv.substring(5)));
                if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
            }
            if (!isAllowedAssetFolder(folder) || !isSafeAssetName(name)) return new byte[0];
            File f = new File(new File(siteRoot, folder), name);
            if (f.exists() && f.isFile()) {
                try { return readBytes(new FileInputStream(f)); } catch (Exception ignored) {}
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
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        int reqId = 100000 + new Random().nextInt(99999999);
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
                            recordError("GATT", "Connection ended status=" + status + " (" + explainGattDisconnectStatus(status) + "), state=" + newState + ", after=" + elapsed + "ms");
                        } else {
                            logEvent("GATT", "Disconnected during setup (state=" + newState + ", after=" + elapsed + "ms)");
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
                new Thread(() -> {
                    try {
                        BluetoothGattCharacteristic cReq = g.getService(SERVICE_UUID).getCharacteristic(REQ_UUID);
                        byte[] hdr = (method + "\n" + path + "\n").getBytes(StandardCharsets.UTF_8);
                        byte[] full = new byte[hdr.length + body.length];
                        System.arraycopy(hdr, 0, full, 0, hdr.length);
                        System.arraycopy(body, 0, full, hdr.length, body.length);

                        int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                        for (int i = 0; i < tot; i++) {
                            int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                            ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                            pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                            byte[] packetBytes = pkt.array();
                            writeAck.drainPermits();
                            boolean ok;
                            if (Build.VERSION.SDK_INT >= 33) {
                                ok = (g.writeCharacteristic(cReq, packetBytes, BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT) == BluetoothStatusCodes.SUCCESS);
                            } else {
                                cReq.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT);
                                cReq.setValue(packetBytes);
                                ok = g.writeCharacteristic(cReq);
                            }
                            if (!ok) break;
                            if (!writeAck.tryAcquire(3, TimeUnit.SECONDS)) break;
                        }
                    } catch (Exception ignored) {}
                }).start();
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
            if (gatt != null) {
                try { gatt.disconnect(); gatt.close(); } catch (SecurityException ignored) {}
            }
            return new byte[0];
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
                String k = o.optString(keyField, String.valueOf(i));
                JSONObject existing = map.get(k);
                map.put(k, existing == null ? normalizeRecord(o) : mergeRecord(existing, o));
            }

            for (int i = 0; i < incArr.length(); i++) {
                JSONObject inc = incArr.optJSONObject(i);
                if (inc == null) continue;
                String k = inc.optString(keyField, "inc_" + i);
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

    private JSONObject mergeRecord(JSONObject a, JSONObject b) {
        long ta = a.optLong("updatedAt", 0L);
        long tb = b.optLong("updatedAt", 0L);
        boolean bWins = tb > ta || (tb == ta && b.toString().compareTo(a.toString()) >= 0);
        JSONObject winner = bWins ? b : a;
        JSONObject loser  = bWins ? a : b;

        try {
            if (winner.has("likes") || loser.has("likes")) {
                TreeSet<String> likes = new TreeSet<>();
                JSONArray la = loser.optJSONArray("likes");
                JSONArray wa = winner.optJSONArray("likes");
                if (la != null) for (int i = 0; i < la.length(); i++) likes.add(la.optString(i));
                if (wa != null) for (int i = 0; i < wa.length(); i++) likes.add(wa.optString(i));
                JSONArray mergedLikes = new JSONArray();
                for (String u : likes) mergedLikes.put(u);
                winner.put("likes", mergedLikes);
            }

            if (winner.has("comments") || loser.has("comments")) {
                Map<String, JSONObject> cMap = new TreeMap<>();
                JSONArray ca = loser.optJSONArray("comments");
                JSONArray cb = winner.optJSONArray("comments");
                if (ca != null) {
                    for (int i = 0; i < ca.length(); i++) {
                        JSONObject c = ca.optJSONObject(i);
                        if (c != null) cMap.put(c.optString("cid", "c_" + i), c);
                    }
                }
                if (cb != null) {
                    for (int i = 0; i < cb.length(); i++) {
                        JSONObject c = cb.optJSONObject(i);
                        if (c != null) cMap.put(c.optString("cid", "c_" + i), c);
                    }
                }
                JSONArray mergedCmts = new JSONArray();
                for (JSONObject c : cMap.values()) mergedCmts.put(c);
                winner.put("comments", mergedCmts);
            }
        } catch (JSONException ignored) {}
        return normalizeRecord(winner);
    }

    private JSONObject normalizeRecord(JSONObject source) {
        try {
            JSONObject out = new JSONObject(source.toString());
            JSONArray likesIn = out.optJSONArray("likes");
            if (likesIn != null) {
                TreeSet<String> likes = new TreeSet<>();
                for (int i = 0; i < likesIn.length(); i++) likes.add(likesIn.optString(i));
                JSONArray likesOut = new JSONArray();
                for (String like : likes) likesOut.put(like);
                out.put("likes", likesOut);
            }

            JSONArray commentsIn = out.optJSONArray("comments");
            if (commentsIn != null) {
                Map<String, JSONObject> comments = new TreeMap<>();
                for (int i = 0; i < commentsIn.length(); i++) {
                    JSONObject comment = commentsIn.optJSONObject(i);
                    if (comment != null) comments.put(comment.optString("cid", "c_" + i), comment);
                }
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

    private void writeDbRaw(String col, String json) {
        dbLock.lock();
        try {
            File db = new File(new File(siteRoot, "_db"), col + ".json");
            File tmp = new File(new File(siteRoot, "_db"), col + ".tmp");
            try (FileOutputStream fos = new FileOutputStream(tmp)) {
                fos.write(json.getBytes(StandardCharsets.UTF_8));
            }
            if (!replaceFileAtomically(tmp, db)) {
                tmp.delete();
                recordError("DB_WRITE", "Could not atomically replace " + db.getName());
            }
        } catch (IOException e) {
            recordError("DB_WRITE", e.getMessage());
        } finally {
            dbLock.unlock();
        }
    }

    private String buildMeshBundle() {
        dbLock.lock();
        try {
            JSONObject root = new JSONObject();
            root.put("users", new JSONArray(readDbRaw("users")));
            root.put("posts", new JSONArray(readDbRaw("posts")));
            root.put("videos", new JSONArray(readDbRaw("videos")));
            root.put("files", new JSONArray(readDbRaw("files")));
            root.put("tools", new JSONArray(readDbRaw("tools")));
            root.put("bulletins", new JSONArray(readDbRaw("bulletins")));
            return root.toString();
        } catch (JSONException e) {
            return "{\"users\":[],\"posts\":[],\"videos\":[],\"files\":[],\"tools\":[],\"bulletins\":[]}";
        } finally {
            dbLock.unlock();
        }
    }

    private void mergeMeshBundle(String bundle) {
        if (bundle == null || !bundle.startsWith("{")) return;
        dbLock.lock();
        try {
            JSONObject root = new JSONObject(bundle);
            String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
            for (String col : cols) {
                JSONArray inc = root.optJSONArray(col);
                if (inc != null) {
                    String key = col.equals("users") ? "u" : "id";
                    writeDbRaw(col, mergeCollectionJson(readDbRaw(col), inc.toString(), key));
                }
            }
        } catch (JSONException e) {
            recordError("BUNDLE_MERGE", e.getMessage());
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
                    Thread handler = new Thread(() -> handleHttpSocket(client), "BlueNet-HTTP-Client");
                    handler.setDaemon(true);
                    handler.start();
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
                File tmp = new File(dir, name + ".part");
                int remaining = cLen;
                try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(tmp))) {
                    byte[] buf = new byte[32768];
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
                if (col.isEmpty()) col = "default";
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
                sendJson(out, readDbRaw(col));
                return;
            }

            if (rel.equals("_delete_file") && "POST".equals(method)) {
                String raw = new String(body, StandardCharsets.UTF_8).trim();
                String[] parts = raw.split("\\|", 2);
                String folder = parts.length == 2 ? parts[0].replaceAll("[^a-zA-Z0-9_-]", "") : "media";
                String fname = safeAssetName(parts.length == 2 ? parts[1] : parts[0]);
                if (isAllowedAssetFolder(folder) && fname != null) {
                    File f = new File(new File(siteRoot, folder), fname);
                    if (f.exists()) f.delete();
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
            ".toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:#131c2e;border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;font-weight:600;z-index:999;display:none;box-shadow:0 10px 28px rgba(0,0,0,0.7);max-width:90vw;text-align:center}";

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
            "<div id='bleBanner' class='alert-bar'><span id='bleMsg' style='user-select:text'>Checking mesh radio...</span><div style='display:flex;gap:6px'><div id='bleFixBtn' class='pill r' style='padding:6px 11px;font-size:11px' onclick='fixBleIssue()'>Fix</div><a class='pill' style='padding:6px 10px;font-size:11px' href='/debug.html'>Logs</a></div></div>";

        String statusJs =
            "window._lastSt={};" +
            "window.onerror=function(m,u,l){fetch('/api/log',{method:'POST',body:m+' (line '+l+')'}).catch(()=>{});};" +
            "window.addEventListener('unhandledrejection',function(e){fetch('/api/log',{method:'POST',body:'Promise: '+(e.reason&&e.reason.message?e.reason.message:e.reason)}).catch(()=>{});});" +
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2600);}" +
            "function refreshUsr(){const u=localStorage.getItem('bg_u');const ub=document.getElementById('usrBadge');if(ub)ub.textContent=u?('@'+u):'Sign In';}" +
            "function fixBleIssue(){const s=window._lastSt||{};if(!s.permsOk&&window.BlueBridge){BlueBridge.requestPermissions();}else if(!s.locOk&&window.BlueBridge){BlueBridge.openLocationSettings();}else if(!s.btOn&&window.BlueBridge){BlueBridge.enableBluetooth();}else{fetch('/api/radio/restart',{method:'POST'});toast('Restarting BLE radio...');}}" +
            "function handleSyncTap(){const s=window._lastSt||{};if(!s.permsOk||!s.btOn||!s.locOk){fixBleIssue();return;}fetch('/api/sync',{method:'POST'});toast('Node #'+s.nodeId+' • Peers: '+s.peerCount+(s.psm?' • L2CAP':' • GATT'));}" +
            "async function pollStatus(){refreshUsr();try{const s=await(await fetch('/api/status')).json();window._lastSt=s;const b=document.getElementById('syncBadge');document.getElementById('syncTxt').textContent=s.status;const hasErr=!!s.err;const col=s.syncing?'#f0883e':((s.permsOk&&s.btOn&&s.locOk&&s.bleActive&&!hasErr)?'#56d364':'#ff7b72');b.style.color=col;b.style.borderColor=col;const bn=document.getElementById('bleBanner');if(!s.permsOk){bn.style.display='flex';bleMsg.textContent='Nearby Devices permission required for offline BLE mesh.';bleFixBtn.textContent='Grant';}else if(!s.locOk){bn.style.display='flex';bleMsg.textContent='Location toggle must be ON for Android BLE scanning.';bleFixBtn.textContent='Location';}else if(!s.btOn){bn.style.display='flex';bleMsg.textContent='Bluetooth is OFF. Turn it on to sync with nearby phones.';bleFixBtn.textContent='Turn On';}else if(hasErr){bn.style.display='flex';bleMsg.textContent='Mesh Error: '+s.err;bleFixBtn.textContent='Restart';}else{bn.style.display='none';}}catch(e){}}" +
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
            "async function up(){cu=localStorage.getItem('bg_u')||'guest';const f=vf.files[0];if(!f){toast('Select a video file first');return;}st.textContent='Publishing...';try{const ts=Date.now();const meta=await captureMeta(f);let thumbName='';if(meta.blob){thumbName='th_'+ts+'.jpg';await fetch('/_upload?folder=media&name='+encodeURIComponent(thumbName),{method:'POST',body:meta.blob});}const fn=ts+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');const upRes=await(await fetch('/_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f})).json();if(!upRes.ok)throw new Error('Upload failed');await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify({id:'v_'+ts+'_'+Math.floor(Math.random()*9999),fileName:fn,thumbName:thumbName,owner:cu,title:vt.value.trim()||f.name,description:vd.value.trim()||'Shared on BlueTube',duration:meta.dur,sizeBytes:f.size,deleted:false,updatedAt:Date.now()})});vt.value='';vd.value='';vf.value='';st.textContent='';upBox.style.display='none';lastJson='';toast('Published to BlueTube');ld();}catch(e){st.textContent='';toast('Upload error: '+e.message);}}" +
            "async function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;const chk=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();if(!chk.ready){toast('Video is still syncing from nearby peer...');return;}th.style.display='block';pl.src='/media/'+encodeURIComponent(v.fileName);pl.load();pl.playbackRate=spds[si];pl.play().catch(e=>toast('Tap play on video: '+e.message));nt.textContent=v.title;nm.textContent='@'+v.owner+(v.duration?' \u2022 '+v.duration:'')+' \u2022 '+fmtSz(v.sizeBytes);nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;v.deleted=true;v.updatedAt=Date.now();await fetch('/_delete_file',{method:'POST',body:'media|'+v.fileName});if(v.thumbName)await fetch('/_delete_file',{method:'POST',body:'media|'+v.thumbName});await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video deleted');ld();}" +
            "function renderVids(){cu=localStorage.getItem('bg_u')||'guest';const q=(vSearch.value||'').toLowerCase().trim();const list=vids.slice().reverse().filter(v=>!v.deleted&&(!q||(v.title+v.description+v.owner).toLowerCase().includes(q)));vl.innerHTML=list.map(v=>{const ok=readyMap[v.fileName];const thOk=v.thumbName&&thumbReadyMap[v.thumbName];return `<div class='cap'><div><div class='scr' style=\"${thOk?`background-image:url('/media/${encodeURIComponent(v.thumbName)}')`:'background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)'}\" onclick=\"playV('${v.id}')\"><div class='crt'></div><div style='display:flex;justify-content:space-between'><span class='bdg'>BLUETUBE</span><span class='bdg'>${v.duration?v.duration+' \u2022 ':''}${fmtSz(v.sizeBytes)}</span></div><div class='orb'>\u25B6</div><div style='display:flex;justify-content:space-between'><span class='bdg'>@${esc(v.owner)}</span><span class='bdg' style='color:${ok?'#56d364':'#f0883e'}'>${ok?'PLAY READY':'SYNCING...'}</span></div></div><div class='vtitle' onclick=\"playV('${v.id}')\">${esc(v.title)}</div><div class='vdesc'>${esc(v.description)}</div></div>${v.owner===cu?`<div style='margin-top:10px;display:flex;gap:8px'><div class='pill' style='padding:6px 14px;font-size:11px' onclick=\"openEd('${v.id}')\">Edit</div><div class='pill r' style='padding:6px 14px;font-size:11px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e;grid-column:1/-1\">No videos yet. Tap + Upload Video to publish!</div>';}" +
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
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();if(!uv||!pv){toast('Enter username & passcode');return;}users=await(await fetch('/_bluedb/users')).json();const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}if(!f)await fetch('/_bluedb/users',{method:'POST',body:JSON.stringify({u:uv,p:pv,displayName:uv,badge:'Member',bio:'BlueNet Member',color:'#3fb950',updatedAt:Date.now()})});cu=uv;localStorage.setItem('bg_u',cu);refreshUsr();lastSnap='';toast('Signed in as @'+cu);loadAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('/_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';lastSnap='';toast('Profile saved');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Member',bio:'',color:'#3fb950'};pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Member';pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}if(!pt.value.trim()&&!pimg.files[0]){toast('Write text or attach a photo');return;}const ts=Date.now();let imageName='';if(pimg.files[0]){const blob=await compressImgBlob(pimg.files[0]);if(blob){imageName='img_'+ts+'.jpg';await fetch('/_upload?folder=social&name='+encodeURIComponent(imageName),{method:'POST',body:blob});}}await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify({id:'p_'+ts+'_'+Math.floor(Math.random()*9999),author:cu,text:pt.value.trim(),imageName:imageName,time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),likes:[],comments:[],deleted:false,updatedAt:Date.now()})});pt.value='';pimg.value='';imgLbl.textContent='';lastSnap='';toast('Published');loadAll();}" +
            "async function likeP(id){if(!cu){toast('Sign in to like');return;}const p=posts.find(x=>x.id===id);if(!p)return;p.likes=p.likes||[];const i=p.likes.indexOf(cu);i>=0?p.likes.splice(i,1):p.likes.push(cu);p.updatedAt=Date.now();await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;const p=posts.find(x=>x.id===id);p.comments=p.comments||[];p.comments.push({cid:'c_'+Date.now()+'_'+Math.floor(Math.random()*999),author:cu,text:inp.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});p.updatedAt=Date.now();inp.value='';await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;p.comments=p.comments.filter(c=>!(c.cid===cid&&c.author===cu));p.updatedAt=Date.now();await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;p.deleted=true;p.updatedAt=Date.now();if(p.imageName)await fetch('/_delete_file',{method:'POST',body:'social|'+p.imageName});await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};const lk=(p.likes||[]).includes(cu);const imgOk=p.imageName&&imgReadyMap[p.imageName];return `<div class='card'><div style='display:flex;align-items:center'><div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div><div><b>${esc(um.displayName||p.author)}</b> ${um.badge?`<span style='font-size:10px;padding:2px 8px;border-radius:999px;background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:''}<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div>${p.text?`<p style='margin:10px 0;font-size:15px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(p.text)}</p>`:''}${p.imageName?(imgOk?`<img class='pimg' src='/social/${encodeURIComponent(p.imageName)}'>`:`<div style='margin-top:10px;padding:12px;border-radius:16px;background:rgba(255,255,255,.04);color:#f0883e;font-size:12px'>Syncing photo from mesh...</div>`):''}<div style='display:flex;gap:8px;margin-top:10px'><div class='pill ${lk?'liked':''}' onclick=\"likeP('${p.id}')\">\u2665 ${(p.likes||[]).length}</div>${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>${(p.comments||[]).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\u2715</span>`:''}</div>`).join('')}<div style='display:flex;gap:6px;margin-top:8px'><input id='ci_${p.id}' style='margin:0' placeholder='Write a comment...' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\"><div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts yet. Share the first post!</div>';}" +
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
            "async function shareItem(){cu=localStorage.getItem('bg_u')||'guest';const f=ff.files[0];if(!f&&!ft.value.trim()&&!fn.value.trim()){toast('Add a file or info note');return;}vst.textContent='Publishing...';try{let stored='',orig='',mime='',sz=0;if(f){stored=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');orig=f.name;mime=f.type||'application/octet-stream';sz=f.size;await fetch('/_upload?folder=vault&name='+encodeURIComponent(stored),{method:'POST',body:f});}await fetch('/_bluedb/files',{method:'POST',body:JSON.stringify({id:'f_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:stored,displayName:orig,mimeType:mime,sizeBytes:sz,title:ft.value.trim()||orig||'Shared Info',note:fn.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});ft.value='';fn.value='';ff.value='';vst.textContent='';lastV='';toast('Published to all devices');ldV();}catch(e){vst.textContent='';toast('Share error: '+e.message);}}" +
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
            "async function postB(){cu=localStorage.getItem('bg_u')||'guest';const v=bt.value.trim();if(!v){toast('Write something first');return;}await fetch('/_bluedb/bulletins',{method:'POST',body:JSON.stringify({id:'b_'+Date.now()+'_'+Math.floor(Math.random()*9999),text:v,owner:cu,deleted:false,updatedAt:Date.now()})});bt.value='';lastT='';toast('Bulletin posted');ldT();}" +
            "async function postT(){cu=localStorage.getItem('bg_u')||'guest';const n=tt.value.trim();if(!n){toast('Enter a name');return;}await fetch('/_bluedb/tools',{method:'POST',body:JSON.stringify({id:'t_'+Date.now()+'_'+Math.floor(Math.random()*9999),title:n,info:tu.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});tt.value='';tu.value='';lastT='';toast('Tool added');ldT();}" +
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
            "async function ldD(){try{const d=await(await fetch('/api/debug')).json();const sum=['Node #'+d.nodeId,d.deviceModel+' (SDK '+d.sdkInt+')','Bluetooth: '+(d.btOn?'ON':'OFF')+' | Perms: '+(d.permsOk?'OK':'MISSING')+' | Location: '+(d.locOk?'OK':'OFF'),'Mesh: '+(d.meshRunning?'running':'stopped')+' | Adv: '+d.advState+' | Scan: '+d.scanState,'PSM: '+d.psm+' | State hash: '+d.stateHash,'Packets: '+d.packetsSeen+' | Beacons: '+d.beaconsSeen,'Sync OK: '+d.syncOkCount+' | Sync fail: '+d.syncFailCount,'DB: '+JSON.stringify(d.dbCounts),'Last error: '+(d.lastError||'none')].join('\\n');dsum.textContent=sum;dpeers.textContent=d.peers.length?d.peers.map(p=>'#'+p.nodeId+' rssi '+p.rssi+' psm '+p.psm+' hash '+p.hash+' seen '+p.ageSec+'s ago - '+p.lastResult).join('\\n'):'No peers yet';dmiss.textContent=d.missingAssets.length?d.missingAssets.join('\\n'):'None';dlogs.textContent=d.logs.join('\\n');rep=sum+'\\n\\nPEERS\\n'+dpeers.textContent+'\\n\\nMISSING\\n'+dmiss.textContent+'\\n\\nLOGS\\n'+dlogs.textContent;}catch(e){dsum.textContent='Debug fetch failed: '+e.message;}}" +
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
