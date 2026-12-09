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
import java.lang.reflect.Method;
import java.net.*;
import java.nio.*;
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
    // Standard 16-bit Bluetooth Base UUID (0xCAFE) -> compact 18-byte AD Type 0x16 (fits 31-byte legacy BLE limit)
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
        volatile long lastAttemptMs = System.currentTimeMillis();
        volatile long lastSuccessMs;
        volatile String lastResult = "Discovered";
    }

    static class Assembly {
        int total = -1;
        long updated = System.currentTimeMillis();
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    private final class IdleSocketGuard implements Closeable {
        private final BluetoothSocket sock;
        private final long idleMs;
        private final String tag;
        private final boolean logTimeout;
        private volatile long lastActivityMs = System.currentTimeMillis();
        private final ScheduledFuture<?> task;

        IdleSocketGuard(BluetoothSocket sock, long idleMs, String tag, boolean logTimeout) {
            this.sock = sock;
            this.idleMs = idleMs;
            this.tag = tag;
            this.logTimeout = logTimeout;
            long period = Math.max(500L, idleMs / 3L);
            this.task = socketWatchdog.scheduleAtFixedRate(() -> {
                if ((System.currentTimeMillis() - lastActivityMs) > this.idleMs) {
                    if (this.logTimeout) {
                        recordError(this.tag, "Socket idle timeout (" + this.idleMs + "ms)");
                    } else {
                        logEvent(this.tag, "Handshake timeout (" + this.idleMs + "ms), switching to GATT");
                    }
                    try { this.sock.close(); } catch (Exception ignored) {}
                }
            }, idleMs, period, TimeUnit.MILLISECONDS);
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
    private Object activeAdvSet;
    private Object activeAdvSetCallback;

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
    private volatile boolean httpRunning = false;
    private volatile boolean meshRunning = false;
    private volatile boolean syncingNow = false;
    private volatile String syncStatus = "Starting...";
    private volatile String advState = "Idle";
    private volatile String scanState = "Idle";
    private volatile String lastError = "";
    private volatile long lastSyncCompletedMs = 0L;

    private static String formatEx(Throwable t) {
        if (t == null) return "Unknown error";
        String m = t.getMessage();
        return (m == null || m.trim().isEmpty())
                ? t.getClass().getSimpleName() + " (link closed)"
                : t.getClass().getSimpleName() + ": " + m;
    }

    private static void refreshGattCache(BluetoothGatt gatt) {
        if (gatt == null) return;
        try {
            Method refresh = gatt.getClass().getMethod("refresh");
            refresh.invoke(gatt);
        } catch (Exception ignored) {}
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

    private final AdvertiseCallback legacyAdvCallback = new AdvertiseCallback() {
        @Override
        public void onStartSuccess(AdvertiseSettings settingsInEffect) {
            isAdvertising = true;
            advState = "Broadcasting (21B)";
            if (lastError.startsWith("BLE_ADV:")) lastError = "";
            logEvent("BLE_ADV", "Beacon active - Hash=" + Integer.toHexString(lastAdvertisedHash) + " PSM=" + myL2capPsm);
        }

        @Override
        public void onStartFailure(int errorCode) {
            isAdvertising = false;
            if (errorCode == AdvertiseCallback.ADVERTISE_FAILED_ALREADY_STARTED) {
                isAdvertising = true;
                advState = "Broadcasting (21B)";
                return;
            }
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
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        new File(siteRoot, "media").mkdirs();
        new File(siteRoot, "social").mkdirs();
        new File(siteRoot, "vault").mkdirs();
        new File(siteRoot, "_db").mkdirs();

        initIdentity();
        ensureDefaultSites();
        startLocalHttpServer();
        logEvent("SYS", "Service created - Node #" + nodeId + " - Android SDK " + Build.VERSION.SDK_INT);

        try {
            registerReceiver(btStateReceiver, new IntentFilter(BluetoothAdapter.ACTION_STATE_CHANGED));
        } catch (Exception ignored) {}

        startBluetoothMesh();

        new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(1500);
                    long now = System.currentTimeMillis();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 25000);
                    peers.entrySet().removeIf(e -> {
                        boolean expired = (now - e.getValue().lastSeenMs) > 25000;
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
                        updateBeaconAdvertisement(myHash);
                    }
                    if (!isScanning) {
                        startBleScan();
                    }

                    boolean missingLocal = hasMissingLocalAssets();
                    boolean shouldInitiate = false;

                    for (PeerNode p : peers.values()) {
                        if ((now - p.lastSeenMs) > 6000L) continue;
                        boolean peerDiffers = (p.stateHash != myHash) || missingLocal;
                        if (!peerDiffers) continue;

                        boolean iAmInitiator = nodeId.compareTo(p.nodeId) < 0;
                        long waitMs = iAmInitiator ? 600L : 12000L;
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
                    recordError("WATCHDOG", formatEx(e));
                }
            }
        }).start();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (!httpRunning) startLocalHttpServer();
        if (!meshRunning) startBluetoothMesh();
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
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
            return lm.isProviderEnabled(LocationManager.GPS_PROVIDER)
                || lm.isProviderEnabled(LocationManager.NETWORK_PROVIDER);
        } catch (Exception e) {
            return true;
        }
    }

    private void promoteToForeground(String text) {
        if (!hasBlePermissions()) return;
        try {
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (Build.VERSION.SDK_INT >= 26 && nm != null) {
                NotificationChannel ch = new NotificationChannel(
                        CHANNEL_ID, "BlueNet Offline Mesh", NotificationManager.IMPORTANCE_LOW);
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
            recordError("FGS", formatEx(e));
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

    private int computeStateFingerprint() {
        dbLock.lock();
        try {
            CRC32 crc = new CRC32();
            String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
            for (String c : cols) {
                crc.update(readDbRaw(c).getBytes(StandardCharsets.UTF_8));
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
        stopBleScan();
        scanState = "Stopped";
        try {
            if (advertiser != null && hasBlePermissions()) {
                if (Build.VERSION.SDK_INT >= 26 && activeAdvSetCallback != null) {
                    advertiser.stopAdvertisingSet((AdvertisingSetCallback) activeAdvSetCallback);
                } else {
                    advertiser.stopAdvertising(legacyAdvCallback);
                }
            }
        } catch (Exception ignored) {}
        activeAdvSet = null;
        activeAdvSetCallback = null;
        try {
            if (l2capServer != null) {
                l2capServer.close();
                l2capServer = null;
            }
        } catch (Exception ignored) {}
        try {
            if (gattServer != null && hasBlePermissions()) {
                gattServer.close();
                gattServer = null;
            }
        } catch (Exception ignored) {}
        myL2capPsm = 0;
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

        promoteToForeground("Offline BLE mesh active - Node #" + nodeId);

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();
        if (scanner == null) recordError("BLE_SCAN", "BluetoothLeScanner is null on this device");
        if (advertiser == null) recordError("BLE_ADV", "BluetoothLeAdvertiser is null (peripheral mode unsupported)");

        try {
            myL2capPsm = 0;
            if (Build.VERSION.SDK_INT >= 29) {
                try {
                    l2capServer = adapter.listenUsingInsecureL2capChannel();
                    myL2capPsm = l2capServer.getPsm();
                    logEvent("L2CAP", "Server listening on PSM " + myL2capPsm);
                    new Thread(() -> {
                        while (meshRunning && l2capServer != null) {
                            try {
                                BluetoothSocket client = l2capServer.accept();
                                logEvent("L2CAP", "Incoming peer socket accepted");
                                new Thread(() -> handleL2capSession(client)).start();
                            } catch (Exception e) {
                                if (!meshRunning) break;
                                try { Thread.sleep(250); } catch (InterruptedException ignored) {}
                            }
                        }
                    }).start();
                } catch (Throwable t) {
                    myL2capPsm = 0;
                    logEvent("L2CAP", "Unavailable (" + formatEx(t) + "), using GATT mode");
                }
            }

            final CountDownLatch serviceAddedLatch = new CountDownLatch(1);
            gattServer = bm.openGattServer(this, new BluetoothGattServerCallback() {
                @Override
                public void onServiceAdded(int status, BluetoothGattService service) {
                    if (service != null && SERVICE_UUID.equals(service.getUuid())) {
                        logEvent("GATT", "Service 0xCAFE ready (status=" + status + ")");
                        serviceAddedLatch.countDown();
                    }
                }

                @Override
                public void onConnectionStateChange(BluetoothDevice device, int status, int newState) {
                    if (device == null) return;
                    if (newState == BluetoothProfile.STATE_CONNECTED) {
                        logEvent("GATT_SRV", "Incoming GATT client connected (" + device.getAddress() + ")");
                    } else if (newState == BluetoothProfile.STATE_DISCONNECTED) {
                        peerMtu.remove(device.getAddress());
                    }
                }

                @Override
                public void onMtuChanged(BluetoothDevice d, int mtu) {
                    if (d != null) peerMtu.put(d.getAddress(), mtu);
                }

                @Override
                public void onNotificationSent(BluetoothDevice device, int status) {
                    notifyAck.release();
                }

                @Override
                public void onCharacteristicWriteRequest(BluetoothDevice dev, int reqId, BluetoothGattCharacteristic ch,
                                                         boolean prep, boolean respNeeded, int off, byte[] val) {
                    try {
                        if (respNeeded) gattServer.sendResponse(dev, reqId, BluetoothGatt.GATT_SUCCESS, 0, null);
                    } catch (SecurityException ignored) {}
                    if (val == null || val.length < 12) return;
                    ByteBuffer b = ByteBuffer.wrap(val).order(ByteOrder.LITTLE_ENDIAN);
                    int id = b.getInt(0), idx = b.getInt(4), total = b.getInt(8);
                    Assembly a = rxMap.computeIfAbsent(id, k -> new Assembly());
                    a.total = total;
                    a.updated = System.currentTimeMillis();
                    a.parts.put(idx, Arrays.copyOfRange(val, 12, val.length));
                    if (a.total > 0 && a.parts.size() >= a.total) {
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
            respChar.addDescriptor(new BluetoothGattDescriptor(
                    UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"),
                    BluetoothGattDescriptor.PERMISSION_WRITE | BluetoothGattDescriptor.PERMISSION_READ));
            svc.addCharacteristic(reqCh);
            svc.addCharacteristic(respChar);
            if (gattServer != null) {
                gattServer.addService(svc);
                try { serviceAddedLatch.await(2, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
                logEvent("GATT", "GATT fallback server registered");
            }

            activeScanCallback = new ScanCallback() {
                @Override
                public void onScanResult(int cbType, ScanResult res) {
                    totalBlePackets.incrementAndGet();
                    ScanRecord rec = res.getScanRecord();
                    if (rec == null) return;
                    byte[] d = rec.getServiceData(new ParcelUuid(SERVICE_UUID));
                    if (d == null || d.length < 14 || d[0] != 0x42 || d[1] != 0x4E) return;
                    blueNetBeacons.incrementAndGet();

                    String originId = new String(d, 2, 6, StandardCharsets.UTF_8);
                    if (originId.equals(nodeId)) return;

                    ByteBuffer bb = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN);
                    int remoteHash = bb.getInt(8);
                    int remotePsm = bb.getShort(12) & 0xFFFF;

                    PeerNode existing = peers.get(originId);
                    boolean isNew = (existing == null);
                    boolean psmChanged = (!isNew && existing.l2capPsm != remotePsm);

                    PeerNode p = peers.computeIfAbsent(originId, k -> new PeerNode());
                    p.nodeId = originId;
                    p.device = res.getDevice();
                    p.stateHash = remoteHash;
                    p.l2capPsm = remotePsm;
                    p.rssi = res.getRssi();
                    p.lastSeenMs = System.currentTimeMillis();

                    if (isNew || psmChanged) {
                        logEvent("MESH", (isNew ? "Discovered" : "Updated") + " Peer #" + originId
                                + " (RSSI " + p.rssi + "dBm, PSM=" + remotePsm
                                + ", Hash=" + Integer.toHexString(remoteHash) + ")");
                    }

                    int localHash = computeStateFingerprint();
                    boolean needsSync = (remoteHash != localHash) || hasMissingLocalAssets();
                    if (needsSync && !syncingNow) {
                        boolean iAmInitiator = nodeId.compareTo(originId) < 0;
                        long cooldown = iAmInitiator ? 600L : 12000L;
                        if ((System.currentTimeMillis() - p.lastAttemptMs) > cooldown) {
                            triggerInstantSync(false);
                        }
                    }
                }

                @Override
                public void onScanFailed(int errorCode) {
                    if (errorCode == ScanCallback.SCAN_FAILED_ALREADY_STARTED) {
                        isScanning = true;
                        scanState = "Scanning (Low-Latency)";
                        if (lastError.startsWith("BLE_SCAN:")) lastError = "";
                        return;
                    }
                    isScanning = false;
                    String reason = explainScanError(errorCode);
                    scanState = "Failed (" + reason + ")";
                    recordError("BLE_SCAN", reason + " (code " + errorCode + ")");
                }
            };

            meshRunning = true;
            updateBeaconAdvertisement(computeStateFingerprint());
            startBleScan();
            syncStatus = "Scanning Mesh...";
        } catch (SecurityException se) {
            recordError("PERM", formatEx(se));
            syncStatus = "Grant BLE Access";
        }
    }

    private void updateBeaconAdvertisement(int stateHash) {
        if (advertiser == null || !hasBlePermissions()) return;
        advLock.lock();
        try {
            byte[] idBytes = nodeId.getBytes(StandardCharsets.UTF_8);
            if (idBytes.length < 6) return;

            ByteBuffer buf = ByteBuffer.allocate(14).order(ByteOrder.LITTLE_ENDIAN);
            buf.put((byte) 0x42)
               .put((byte) 0x4E)
               .put(idBytes, 0, 6)
               .putInt(stateHash)
               .putShort((short) myL2capPsm);

            AdvertiseData ad = new AdvertiseData.Builder()
                    .setIncludeDeviceName(false)
                    .setIncludeTxPowerLevel(false)
                    .addServiceData(new ParcelUuid(SERVICE_UUID), buf.array())
                    .build();

            lastAdvertisedHash = stateHash;
            lastAdvertisedPsm = myL2capPsm;

            if (Build.VERSION.SDK_INT >= 26) {
                if (isAdvertising && activeAdvSet != null) {
                    ((AdvertisingSet) activeAdvSet).setAdvertisingData(ad);
                    logEvent("BLE_ADV", "Beacon updated - Hash=" + Integer.toHexString(stateHash) + " PSM=" + myL2capPsm);
                    return;
                }

                AdvertisingSetParameters params = new AdvertisingSetParameters.Builder()
                        .setLegacyMode(true)
                        .setConnectable(true)
                        .setScannable(true)
                        .setInterval(AdvertisingSetParameters.INTERVAL_LOW)
                        .setTxPowerLevel(AdvertisingSetParameters.TX_POWER_HIGH)
                        .build();

                AdvertisingSetCallback setCb = new AdvertisingSetCallback() {
                    @Override
                    public void onAdvertisingSetStarted(AdvertisingSet advertisingSet, int txPower, int status) {
                        if (status == AdvertisingSetCallback.ADVERTISE_SUCCESS) {
                            activeAdvSet = advertisingSet;
                            isAdvertising = true;
                            advState = "Broadcasting (21B)";
                            if (lastError.startsWith("BLE_ADV:")) lastError = "";
                            logEvent("BLE_ADV", "Beacon active - Hash=" + Integer.toHexString(lastAdvertisedHash) + " PSM=" + myL2capPsm);
                        } else {
                            isAdvertising = false;
                            activeAdvSet = null;
                            String reason = explainAdvError(status);
                            advState = "Failed (" + reason + ")";
                            recordError("BLE_ADV", reason + " (code " + status + ")");
                        }
                    }

                    @Override
                    public void onAdvertisingSetStopped(AdvertisingSet advertisingSet) {
                        isAdvertising = false;
                        activeAdvSet = null;
                    }
                };
                activeAdvSetCallback = setCb;
                advertiser.startAdvertisingSet(params, ad, null, null, null, setCb);
                return;
            }

            try {
                advertiser.stopAdvertising(legacyAdvCallback);
                Thread.sleep(60);
            } catch (Exception ignored) {}

            AdvertiseSettings as = new AdvertiseSettings.Builder()
                    .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                    .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                    .setConnectable(true)
                    .build();

            advertiser.startAdvertising(as, ad, legacyAdvCallback);
        } catch (Exception e) {
            recordError("BLE_ADV", formatEx(e));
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
            recordError("BLE_SCAN", formatEx(e));
        } finally {
            scanLock.unlock();
        }
    }

    private void stopBleScan() {
        if (scanner == null || activeScanCallback == null || !hasBlePermissions()) return;
        scanLock.lock();
        try {
            if (!isScanning) return;
            scanner.stopScan(activeScanCallback);
            isScanning = false;
        } catch (Exception ignored) {
            isScanning = false;
        } finally {
            scanLock.unlock();
        }
    }

    private void triggerInstantSync(boolean forceAllRoles) {
        if (syncingNow) return;
        new Thread(() -> syncAllPeersNow(forceAllRoles)).start();
    }

    private void handleL2capSession(BluetoothSocket sock) {
        try (BluetoothSocket s = sock;
             IdleSocketGuard guard = new IdleSocketGuard(s, 15000L, "L2CAP_SRV", true)) {
            DataInputStream dis = new DataInputStream(new BufferedInputStream(s.getInputStream()));
            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));

            // Immediate 0xAA ready byte so the client knows L2CAP CoC is live
            dos.writeByte(0xAA);
            dos.flush();
            guard.touch();

            while (true) {
                int cmd;
                try {
                    cmd = dis.readByte();
                    guard.touch();
                } catch (EOFException eof) {
                    break;
                }

                if (cmd == 1) {
                    String remoteNodeId = dis.readUTF();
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
                    logEvent("L2CAP_SRV", "Merged DB with Peer #" + remoteNodeId
                            + " (" + len + "B rx, " + outBytes.length + "B tx)");

                    PeerNode p = peers.get(remoteNodeId);
                    if (p != null) {
                        p.lastSeenMs = System.currentTimeMillis();
                        p.stateHash = computeStateFingerprint();
                        p.lastResult = "Synced (Server)";
                    }
                } else if (cmd == 2) {
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = new File(dis.readUTF()).getName();
                    guard.touch();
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
                } else if (cmd == 3) {
                    String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                    String name = new File(dis.readUTF()).getName();
                    long totalLen = dis.readLong();
                    guard.touch();
                    if (totalLen <= 0 || totalLen > 300_000_000L) break;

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
                    if (tmp.length() == totalLen) {
                        if (dest.exists()) dest.delete();
                        tmp.renameTo(dest);
                        dos.writeBoolean(true);
                        logEvent("L2CAP_SRV", "Received file " + folder + "/" + name + " (" + totalLen + "B)");
                    } else {
                        tmp.delete();
                        dos.writeBoolean(false);
                    }
                    dos.flush();
                    guard.touch();
                } else if (cmd == 9) {
                    break;
                } else {
                    break;
                }
            }
            lastSyncCompletedMs = System.currentTimeMillis();
            syncSuccessCount.incrementAndGet();
            if (lastError.startsWith("L2CAP:") || lastError.startsWith("GATT:")) lastError = "";
            updateBeaconAdvertisement(computeStateFingerprint());
        } catch (Exception e) {
            logEvent("L2CAP_SRV", "Session ended: " + formatEx(e));
        }
    }

    private void syncAllPeersNow(boolean forceAllRoles) {
        if (peers.isEmpty() || !hasBlePermissions()) return;
        if (!syncLock.tryLock()) return;
        syncingNow = true;
        boolean anySynced = false;

        try {
            long now = System.currentTimeMillis();
            int myHash = computeStateFingerprint();
            boolean missingLocal = hasMissingLocalAssets();

            for (PeerNode p : new ArrayList<>(peers.values())) {
                if ((now - p.lastSeenMs) > 6000L) {
                    logEvent("SYNC", "Skipping Peer #" + p.nodeId + " until fresh beacon");
                    continue;
                }
                if (!forceAllRoles) {
                    boolean iAmInitiator = nodeId.compareTo(p.nodeId) < 0;
                    long minWait = iAmInitiator ? 600L : 12000L;
                    if ((now - p.lastAttemptMs) < minWait) continue;
                    if (p.stateHash == myHash && !missingLocal) continue;
                }

                p.lastAttemptMs = System.currentTimeMillis();
                syncStatus = "Syncing #" + p.nodeId + "...";
                logEvent("SYNC", "Connecting to Peer #" + p.nodeId + " (PSM=" + p.l2capPsm + ")...");

                boolean ok = false;
                boolean triedL2cap = false;
                if (Build.VERSION.SDK_INT >= 29 && p.l2capPsm > 0) {
                    triedL2cap = true;
                    ok = syncPeerViaL2cap(p);
                }
                if (!ok) {
                    if (triedL2cap) {
                        try { Thread.sleep(350); } catch (InterruptedException ignored) {}
                    }
                    logEvent("SYNC", "Falling back to GATT for Peer #" + p.nodeId);
                    ok = syncPeerViaGatt(p);
                }

                if (ok) {
                    anySynced = true;
                    syncSuccessCount.incrementAndGet();
                    int newHash = computeStateFingerprint();
                    p.stateHash = newHash;
                    p.lastSuccessMs = System.currentTimeMillis();
                    p.lastResult = "Synced OK";
                    if (lastError.startsWith("L2CAP:") || lastError.startsWith("GATT:")) lastError = "";
                    logEvent("SYNC", "Completed sync with Peer #" + p.nodeId + " - NewHash=" + Integer.toHexString(newHash));
                } else {
                    syncFailCount.incrementAndGet();
                    p.lastResult = "Retry queued (" + (lastError.isEmpty() ? "peer busy" : lastError) + ")";
                }
            }

            int finalHash = computeStateFingerprint();
            updateBeaconAdvertisement(finalHash);

            if (anySynced) {
                lastSyncCompletedMs = System.currentTimeMillis();
                syncStatus = "Synced (" + peers.size() + ")";
                promoteToForeground("Synced with " + peers.size() + " nearby device(s)");
            } else {
                syncStatus = peers.isEmpty() ? "Scanning Mesh..." : "Retrying Sync...";
            }
        } catch (Exception e) {
            recordError("SYNC", formatEx(e));
            syncStatus = "Sync Error";
        } finally {
            syncingNow = false;
            syncLock.unlock();
        }
    }

    private boolean syncPeerViaL2cap(PeerNode p) {
        if (Build.VERSION.SDK_INT < 29 || p.l2capPsm <= 0) return false;
        try (BluetoothSocket sock = p.device.createInsecureL2capChannel(p.l2capPsm)) {
            DataOutputStream dos;
            DataInputStream dis;

            try (IdleSocketGuard handshakeGuard = new IdleSocketGuard(sock, 3000L, "L2CAP_CONN", false)) {
                sock.connect();
                handshakeGuard.touch();
                dos = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()));
                dis = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
                int ack = dis.readUnsignedByte();
                if (ack != 0xAA) return false;
            }

            try (IdleSocketGuard ioGuard = new IdleSocketGuard(sock, 15000L, "L2CAP", true)) {
                byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
                dos.writeByte(1);
                dos.writeUTF(nodeId);
                dos.writeInt(myBundle.length);
                dos.write(myBundle);
                dos.flush();
                ioGuard.touch();

                int respLen = dis.readInt();
                if (respLen <= 0 || respLen > 15_000_000) return false;
                byte[] resp = new byte[respLen];
                dis.readFully(resp);
                ioGuard.touch();
                mergeMeshBundle(new String(resp, StandardCharsets.UTF_8));

                int serverNeededCount = dis.readInt();
                List<String> serverNeededFiles = new ArrayList<>();
                for (int i = 0; i < serverNeededCount; i++) {
                    serverNeededFiles.add(dis.readUTF());
                }
                ioGuard.touch();

                List<String> localNeeded = getMissingAssetPaths();
                for (String relPath : localNeeded) {
                    String[] parts = relPath.split("/", 2);
                    if (parts.length != 2) continue;
                    syncStatus = "Pulling " + parts[1];
                    dos.writeByte(2);
                    dos.writeUTF(parts[0]);
                    dos.writeUTF(parts[1]);
                    dos.flush();
                    ioGuard.touch();

                    long totalLen = dis.readLong();
                    ioGuard.touch();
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
                                ioGuard.touch();
                            }
                        }
                        if (tmp.length() == totalLen) {
                            if (dest.exists()) dest.delete();
                            tmp.renameTo(dest);
                            logEvent("L2CAP_CLI", "Pulled " + relPath + " (" + totalLen + "B)");
                        } else {
                            tmp.delete();
                        }
                    }
                }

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
                            ioGuard.touch();
                        }
                    }
                    dos.flush();
                    ioGuard.touch();
                    if (dis.readBoolean()) {
                        logEvent("L2CAP_CLI", "Pushed " + relPath + " (" + src.length() + "B)");
                    }
                    ioGuard.touch();
                }

                dos.writeByte(9);
                dos.flush();
                return true;
            }
        } catch (Exception e) {
            logEvent("L2CAP", "PSM " + p.l2capPsm + " skipped: " + formatEx(e));
            return false;
        }
    }

    private boolean syncPeerViaGatt(PeerNode p) {
        try {
            byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
            byte[] resp = callPeerGattWithRetry(p, "POST", "/_mesh/sync", myBundle);
            if (resp == null || resp.length == 0) return false;
            String remoteJson = new String(resp, StandardCharsets.UTF_8);
            if (!remoteJson.startsWith("{")) return false;

            mergeMeshBundle(remoteJson);

            for (String relPath : getMissingAssetPaths()) {
                String[] parts = relPath.split("/", 2);
                if (parts.length != 2) continue;
                syncStatus = "Syncing " + parts[1];
                byte[] data = callPeerGattWithRetry(p, "GET",
                        "/_mesh/file?folder=" + parts[0] + "&name=" + Uri.encode(parts[1]), new byte[0]);
                if (data != null && data.length > 0) {
                    File dir = new File(siteRoot, parts[0]);
                    dir.mkdirs();
                    File dest = new File(dir, parts[1]);
                    File tmp = new File(dir, parts[1] + ".part");
                    try (FileOutputStream fos = new FileOutputStream(tmp)) { fos.write(data); }
                    if (tmp.length() == data.length) {
                        if (dest.exists()) dest.delete();
                        tmp.renameTo(dest);
                        logEvent("GATT_CLI", "Pulled " + relPath + " (" + data.length + "B)");
                    } else {
                        tmp.delete();
                    }
                }
            }
            return true;
        } catch (Exception e) {
            recordError("GATT", formatEx(e));
            return false;
        }
    }

    private byte[] callPeerGattWithRetry(PeerNode p, String method, String path, byte[] body) {
        byte[] res = callPeerGatt(p.device, method, path, body);
        if (res != null && res.length > 0) return res;
        try { Thread.sleep(500); } catch (InterruptedException ignored) {}
        return callPeerGatt(p.device, method, path, body);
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
                    queued = (gattServer.notifyCharacteristicChanged(
                            caller, respChar, false, packetBytes) == BluetoothStatusCodes.SUCCESS);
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
                updateBeaconAdvertisement(computeStateFingerprint());
                logEvent("GATT_SRV", "Merged DB via GATT (" + body.length + "B rx)");
            }
            return buildMeshBundle().getBytes(StandardCharsets.UTF_8);
        }
        if (path.equals("/_mesh/file")) {
            String name = "", folder = "media";
            for (String kv : query.split("&")) {
                if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
            }
            File f = new File(new File(siteRoot, folder), name);
            if (f.exists() && f.isFile() && f.length() > 0 && f.length() <= 250_000L) {
                try { return readBytes(new FileInputStream(f)); } catch (Exception ignored) {}
            }
            return new byte[0];
        }
        return new byte[0];
    }

    private void onGattPacket(BluetoothGatt g, int reqId, int[] expected, Map<Integer, byte[]> parts,
                              CompletableFuture<byte[]> future, byte[] v) {
        if (v == null || v.length < 12) return;
        ByteBuffer b = ByteBuffer.wrap(v).order(ByteOrder.LITTLE_ENDIAN);
        if (b.getInt(0) != reqId) return;
        int idx = b.getInt(4);
        expected[0] = b.getInt(8);
        parts.put(idx, Arrays.copyOfRange(v, 12, v.length));
        if (expected[0] > 0 && parts.size() >= expected[0]) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (int i = 0; i < expected[0]; i++) {
                byte[] p = parts.get(i);
                if (p != null) out.write(p, 0, p.length);
            }
            if (!future.isDone()) future.complete(out.toByteArray());
            try { g.disconnect(); } catch (SecurityException ignored) {}
        }
    }

    private byte[] callPeerGatt(BluetoothDevice dev, String method, String path, byte[] body) {
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        int reqId = 100000 + new Random().nextInt(99999999);
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
        final int[] expected = new int[]{-1};
        final int[] chunkSz = new int[]{18};
        final Semaphore writeAck = new Semaphore(0);

        BluetoothGattCallback cb = new BluetoothGattCallback() {
            @Override
            public void onConnectionStateChange(BluetoothGatt g, int status, int newState) {
                try {
                    if (newState == BluetoothProfile.STATE_CONNECTED && status == BluetoothGatt.GATT_SUCCESS) {
                        g.requestMtu(512);
                    } else {
                        if (status != BluetoothGatt.GATT_SUCCESS) {
                            recordError("GATT", "Connect status=" + status);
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
                chunkSz[0] = (status == BluetoothGatt.GATT_SUCCESS) ? Math.max(8, Math.min(480, mtu - 16)) : 18;
                try {
                    g.requestConnectionPriority(BluetoothGatt.CONNECTION_PRIORITY_HIGH);
                    g.discoverServices();
                } catch (SecurityException ignored) {}
            }

            @Override
            public void onServicesDiscovered(BluetoothGatt g, int status) {
                BluetoothGattService svc = (status == BluetoothGatt.GATT_SUCCESS) ? g.getService(SERVICE_UUID) : null;
                if (svc == null) {
                    refreshGattCache(g);
                    recordError("GATT", "Service 0xCAFE not found (status=" + status + ")");
                    if (!future.isDone()) future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                try {
                    g.setCharacteristicNotification(cResp, true);
                    BluetoothGattDescriptor d = cResp.getDescriptor(
                            UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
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
                                ok = (g.writeCharacteristic(cReq, packetBytes,
                                        BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT) == BluetoothStatusCodes.SUCCESS);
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
                onGattPacket(g, reqId, expected, parts, future, c.getValue());
            }

            @Override
            public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c, byte[] value) {
                onGattPacket(g, reqId, expected, parts, future, value);
            }
        };

        BluetoothGatt gatt = null;
        try {
            if (Build.VERSION.SDK_INT >= 23) {
                gatt = dev.connectGatt(this, false, cb, BluetoothDevice.TRANSPORT_LE);
            } else {
                gatt = dev.connectGatt(this, false, cb);
            }
            return future.get(14, TimeUnit.SECONDS);
        } catch (Exception e) {
            return new byte[0];
        } finally {
            if (gatt != null) {
                try { gatt.disconnect(); gatt.close(); } catch (SecurityException ignored) {}
            }
        }
    }

    private String mergeCollectionJson(String localJson, String incJson, String keyField) {
        try {
            JSONArray locArr = new JSONArray(localJson);
            JSONArray incArr = new JSONArray(incJson);
            Map<String, JSONObject> map = new LinkedHashMap<>();

            for (int i = 0; i < locArr.length(); i++) {
                JSONObject o = locArr.optJSONObject(i);
                if (o == null) continue;
                String k = o.optString(keyField, String.valueOf(i));
                map.put(k, o);
            }

            for (int i = 0; i < incArr.length(); i++) {
                JSONObject inc = incArr.optJSONObject(i);
                if (inc == null) continue;
                String k = inc.optString(keyField, "inc_" + i);
                JSONObject existing = map.get(k);
                if (existing == null) {
                    map.put(k, inc);
                } else {
                    map.put(k, mergeRecord(existing, inc));
                }
            }

            JSONArray out = new JSONArray();
            for (JSONObject obj : map.values()) out.put(obj);
            return out.toString();
        } catch (JSONException e) {
            recordError("JSON_MERGE", formatEx(e));
            return localJson;
        }
    }

    private JSONObject mergeRecord(JSONObject a, JSONObject b) {
        long ta = a.optLong("updatedAt", 0L);
        long tb = b.optLong("updatedAt", 0L);
        JSONObject winner = (tb >= ta) ? b : a;
        JSONObject loser  = (tb >= ta) ? a : b;

        try {
            if (winner.has("likes") || loser.has("likes")) {
                LinkedHashSet<String> likes = new LinkedHashSet<>();
                JSONArray la = loser.optJSONArray("likes");
                JSONArray wa = winner.optJSONArray("likes");
                if (la != null) for (int i = 0; i < la.length(); i++) likes.add(la.optString(i));
                if (wa != null) for (int i = 0; i < wa.length(); i++) likes.add(wa.optString(i));
                JSONArray mergedLikes = new JSONArray();
                for (String u : likes) mergedLikes.put(u);
                winner.put("likes", mergedLikes);
            }

            if (winner.has("comments") || loser.has("comments")) {
                Map<String, JSONObject> cMap = new LinkedHashMap<>();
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
        return winner;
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
            if (db.exists()) db.delete();
            tmp.renameTo(db);
        } catch (IOException e) {
            recordError("DB_WRITE", formatEx(e));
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
            recordError("BUNDLE_MERGE", formatEx(e));
        } finally {
            dbLock.unlock();
        }
    }

    private void startLocalHttpServer() {
        if (httpRunning) return;
        httpRunning = true;
        new Thread(() -> {
            try (ServerSocket ss = new ServerSocket(8848, 64, InetAddress.getByName("127.0.0.1"))) {
                logEvent("HTTP", "Local server bound to http://127.0.0.1:8848");
                while (httpRunning) {
                    Socket s = ss.accept();
                    new Thread(() -> handleHttpSocket(s)).start();
                }
            } catch (Exception e) {
                httpRunning = false;
                recordError("HTTP_SRV", formatEx(e));
            }
        }).start();
    }

    private void handleHttpSocket(Socket s) {
        try (InputStream in = s.getInputStream(); OutputStream out = s.getOutputStream()) {
            ByteArrayOutputStream hdrBuf = new ByteArrayOutputStream();
            int b, prev = 0, cLen = 0;
            while ((b = in.read()) != -1) {
                hdrBuf.write(b);
                if (prev == '\r' && b == '\n' && hdrBuf.toString("UTF-8").endsWith("\r\n\r\n")) break;
                prev = b;
            }
            String[] lines = hdrBuf.toString("UTF-8").split("\r\n");
            if (lines.length == 0 || lines[0].isEmpty()) return;
            String[] reqLine = lines[0].split(" ");
            if (reqLine.length < 2) return;
            String method = reqLine[0], rawUrl = reqLine[1];
            String rangeHdr = null;
            for (String h : lines) {
                String low = h.toLowerCase(Locale.US);
                if (low.startsWith("content-length:")) cLen = Integer.parseInt(h.split(":")[1].trim());
                if (low.startsWith("range:")) rangeHdr = h.substring(6).trim();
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
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                }
                File dir = new File(siteRoot, folder);
                dir.mkdirs();
                File dest = new File(dir, name);
                try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(dest))) {
                    byte[] buf = new byte[32768];
                    int rem = cLen;
                    while (rem > 0) {
                        int r = in.read(buf, 0, Math.min(buf.length, rem));
                        if (r <= 0) break;
                        fos.write(buf, 0, r);
                        rem -= r;
                    }
                }
                logEvent("HTTP_UP", "Saved " + folder + "/" + name + " (" + dest.length() + "B)");
                sendJson(out, "{\"ok\":true,\"bytes\":" + dest.length() + "}");
                return;
            }

            byte[] body = new byte[Math.max(0, cLen)];
            int read = 0;
            while (read < cLen) {
                int r = in.read(body, read, cLen - read);
                if (r <= 0) break;
                read += r;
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
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                }
                File f = new File(new File(siteRoot, folder), name);
                boolean ok = !name.isEmpty() && f.exists() && f.isFile() && f.length() > 0;
                sendJson(out, "{\"ready\":" + ok + "}");
                return;
            }

            if (rel.equals("api/sync") && "POST".equals(method)) {
                logEvent("SYS", "Manual Force Sync tapped");
                if (!hasBlePermissions()) {
                    syncStatus = "Grant BLE Access";
                } else {
                    startBluetoothMesh();
                    updateBeaconAdvertisement(computeStateFingerprint());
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
                        if (payload.startsWith("[")) {
                            writeDbRaw(col, mergeCollectionJson(readDbRaw(col), payload, keyField));
                        } else if (payload.startsWith("{")) {
                            writeDbRaw(col, mergeCollectionJson(readDbRaw(col), "[" + payload + "]", keyField));
                        }
                    } finally {
                        dbLock.unlock();
                    }
                    logEvent("DB_WRITE", "Updated collection '" + col + "'");
                    updateBeaconAdvertisement(computeStateFingerprint());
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
                String fname = new File(parts.length == 2 ? parts[1] : parts[0]).getName();
                File f = new File(new File(siteRoot, folder), fname);
                if (f.exists()) f.delete();
                sendJson(out, "{\"ok\":true}");
                return;
            }

            File target = new File(siteRoot, rel.replace("..", ""));
            if (target.exists() && target.isFile()) {
                String mime = rel.endsWith(".mp4") ? "video/mp4"
                            : rel.endsWith(".webm") ? "video/webm"
                            : rel.endsWith(".png") ? "image/png"
                            : (rel.endsWith(".jpg") || rel.endsWith(".jpeg")) ? "image/jpeg"
                            : rel.endsWith(".pdf") ? "application/pdf"
                            : rel.endsWith(".json") ? "application/json"
                            : "text/html; charset=utf-8";

                long fileLen = target.length();
                if (rangeHdr != null && rangeHdr.startsWith("bytes=") && fileLen > 0) {
                    String[] parts = rangeHdr.substring(6).split("-");
                    long start = Long.parseLong(parts[0]);
                    long end = (parts.length > 1 && !parts[1].isEmpty()) ? Long.parseLong(parts[1]) : fileLen - 1;
                    if (end >= fileLen) end = fileLen - 1;
                    long len = Math.max(0L, end - start + 1L);

                    String httpHdr = "HTTP/1.1 206 Partial Content\r\n"
                            + "Content-Type: " + mime + "\r\n"
                            + "Accept-Ranges: bytes\r\n"
                            + "Content-Range: bytes " + start + "-" + end + "/" + fileLen + "\r\n"
                            + "Content-Length: " + len + "\r\nConnection: close\r\n\r\n";
                    out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                    streamFileSlice(target, start, len, out);
                } else {
                    String httpHdr = "HTTP/1.1 200 OK\r\n"
                            + "Content-Type: " + mime + "\r\n"
                            + "Accept-Ranges: bytes\r\n"
                            + "Cache-Control: no-store\r\n"
                            + "Content-Length: " + fileLen + "\r\nConnection: close\r\n\r\n";
                    out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                    streamFileSlice(target, 0L, fileLen, out);
                }
                return;
            }

            byte[] nf = "<h2>Not found</h2>".getBytes(StandardCharsets.UTF_8);
            String nfHdr = "HTTP/1.1 404 Not Found\r\nContent-Type: text/html; charset=utf-8\r\n"
                    + "Content-Length: " + nf.length + "\r\nConnection: close\r\n\r\n";
            out.write(nfHdr.getBytes(StandardCharsets.UTF_8));
            out.write(nf);
        } catch (Exception ignored) {}
    }

    private static void sendJson(OutputStream out, String json) throws IOException {
        byte[] b = json.getBytes(StandardCharsets.UTF_8);
        String hdr = "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\n"
                + "Cache-Control: no-store\r\nContent-Length: " + b.length + "\r\nConnection: close\r\n\r\n";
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

    private void ensureDefaultSites() {
        String sharedCss =
            "*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}" +
            "body{margin:0;min-height:100dvh;font-family:system-ui,-apple-system,sans-serif;" +
            "background:radial-gradient(circle at 12% 0%,#142342 0%,#070b14 50%,#05080f 100%);" +
            "color:#edf2f7;padding:0 14px 36px;user-select:none}" +
            ".hdr{position:sticky;top:0;z-index:50;display:flex;justify-content:space-between;" +
            "align-items:center;gap:6px;padding:11px 0;background:rgba(5,8,15,0.9);" +
            "backdrop-filter:blur(14px);border-bottom:1px solid rgba(255,255,255,0.06);margin-bottom:12px}" +
            ".tabs{display:flex;gap:5px;overflow-x:auto;scrollbar-width:none}" +
            ".tabs::-webkit-scrollbar{display:none}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;gap:5px;padding:7px 11px;" +
            "border-radius:999px;background:rgba(56,139,253,0.12);border:1px solid rgba(88,166,255,0.34);" +
            "color:#79c0ff;font-weight:700;font-size:11.5px;text-decoration:none;white-space:nowrap;" +
            "box-shadow:inset 0 1px 0 rgba(255,255,255,0.1);transition:transform .12s ease}" +
            ".pill:active{transform:scale(0.95)}" +
            ".pill.active-r{background:linear-gradient(135deg,#ff5f56,#e03e36);border-color:#ff7b72;" +
            "color:#fff;box-shadow:0 4px 16px rgba(248,81,73,0.38)}" +
            ".pill.active-g{background:linear-gradient(135deg,#3fb950,#2ea043);border-color:#56d364;" +
            "color:#05080f;box-shadow:0 4px 16px rgba(63,185,80,0.35)}" +
            ".pill.active-b{background:linear-gradient(135deg,#58a6ff,#388bfd);border-color:#79c0ff;" +
            "color:#05080f;box-shadow:0 4px 16px rgba(88,166,255,0.35)}" +
            ".pill.active-p{background:linear-gradient(135deg,#d2a8ff,#a371f7);border-color:#e2c5ff;" +
            "color:#05080f;box-shadow:0 4px 16px rgba(210,168,255,0.35)}" +
            ".pill.active-y{background:linear-gradient(135deg,#f0883e,#d97706);border-color:#ffa657;" +
            "color:#05080f;box-shadow:0 4px 16px rgba(240,136,62,0.35)}" +
            ".pill.g{background:rgba(63,185,80,0.15);border-color:rgba(63,185,80,0.45);color:#56d364}" +
            ".pill.r{background:rgba(248,81,73,0.15);border-color:rgba(248,81,73,0.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,0.15);border-color:rgba(210,168,255,0.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#05080f;border-color:#56d364}" +
            ".sync-pill{display:inline-flex;align-items:center;gap:5px;font-size:11px;font-weight:700;" +
            "padding:6px 10px;border-radius:999px;background:rgba(63,185,80,0.14);" +
            "border:1px solid rgba(63,185,80,0.4);color:#56d364;white-space:nowrap}" +
            ".dot{width:7px;height:7px;border-radius:999px;background:currentColor}" +
            ".card{background:rgba(17,24,39,0.78);backdrop-filter:blur(12px);" +
            "border:1px solid rgba(255,255,255,0.09);border-radius:24px;padding:16px;margin-top:12px;" +
            "box-shadow:0 12px 30px rgba(0,0,0,0.45),inset 0 1px 0 rgba(255,255,255,0.06)}" +
            ".alert-bar{display:none;justify-content:space-between;align-items:center;gap:10px;" +
            "background:rgba(248,81,73,0.16);border:1px solid rgba(248,81,73,0.5);border-radius:18px;" +
            "padding:10px 14px;margin-bottom:12px;font-size:12px;color:#ffb4ae}" +
            "input,textarea,select{width:100%;background:#090e19;border:1px solid #28344b;color:#f0f6fc;" +
            "padding:11px 14px;border-radius:16px;margin:6px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff;box-shadow:0 0 0 3px rgba(88,166,255,0.15)}" +
            ".toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:#131c2e;" +
            "border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;" +
            "font-weight:600;z-index:999;display:none;box-shadow:0 10px 28px rgba(0,0,0,0.7);" +
            "max-width:90vw;text-align:center}";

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
            "<div id='syncBadge' class='sync-pill' onclick='handleSyncTap()'>" +
            "<span class='dot'></span><span id='syncTxt'>Scanning...</span></div>" +
            "</div></div>" +
            "<div id='bleBanner' class='alert-bar'>" +
            "<span id='bleMsg' style='user-select:text'>Checking mesh radio...</span>" +
            "<div style='display:flex;gap:6px'>" +
            "<div id='bleFixBtn' class='pill r' style='padding:6px 11px;font-size:11px' onclick='fixBleIssue()'>Fix</div>" +
            "<a class='pill' style='padding:6px 10px;font-size:11px' href='/debug.html'>Logs</a>" +
            "</div></div>";

        String statusJs =
            "window._lastSt={};" +
            "window.onerror=function(m,u,l){fetch('/api/log',{method:'POST',body:m+' (line '+l+')'}).catch(()=>{});};" +
            "window.addEventListener('unhandledrejection',function(e){" +
            "fetch('/api/log',{method:'POST',body:'Promise: '+(e.reason&&e.reason.message?e.reason.message:e.reason)}).catch(()=>{});});" +
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';" +
            "clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2600);}" +
            "function refreshUsr(){const u=localStorage.getItem('bg_u');const ub=document.getElementById('usrBadge');" +
            "if(ub)ub.textContent=u?('@'+u):'Sign In';}" +
            "function fixBleIssue(){const s=window._lastSt||{};" +
            "if(!s.permsOk&&window.BlueBridge){BlueBridge.requestPermissions();}" +
            "else if(!s.locOk&&window.BlueBridge){BlueBridge.openLocationSettings();}" +
            "else if(!s.btOn&&window.BlueBridge){BlueBridge.enableBluetooth();}" +
            "else{fetch('/api/radio/restart',{method:'POST'});toast('Restarting BLE radio...');}}" +
            "function handleSyncTap(){const s=window._lastSt||{};" +
            "if(!s.permsOk||!s.btOn||!s.locOk){fixBleIssue();return;}" +
            "fetch('/api/sync',{method:'POST'});" +
            "toast('Node #'+s.nodeId+' \\u2022 Peers: '+s.peerCount+(s.psm?' \\u2022 L2CAP':' \\u2022 GATT'));}" +
            "async function pollStatus(){refreshUsr();try{const s=await(await fetch('/api/status')).json();" +
            "window._lastSt=s;const b=document.getElementById('syncBadge');" +
            "document.getElementById('syncTxt').textContent=s.status;const hasErr=!!s.err;" +
            "const col=s.syncing?'#f0883e':((s.permsOk&&s.btOn&&s.locOk&&s.bleActive&&!hasErr)?'#56d364':'#ff7b72');" +
            "b.style.color=col;b.style.borderColor=col;const bn=document.getElementById('bleBanner');" +
            "if(!s.permsOk){bn.style.display='flex';bleMsg.textContent='Nearby Devices permission required for offline BLE mesh.';bleFixBtn.textContent='Grant';}" +
            "else if(!s.locOk){bn.style.display='flex';bleMsg.textContent='Location toggle must be ON for Android BLE scanning.';bleFixBtn.textContent='Location';}" +
            "else if(!s.btOn){bn.style.display='flex';bleMsg.textContent='Bluetooth is OFF. Turn it on to sync with nearby phones.';bleFixBtn.textContent='Turn On';}" +
            "else if(hasErr){bn.style.display='flex';bleMsg.textContent='Mesh Error: '+s.err;bleFixBtn.textContent='Restart';}" +
            "else{bn.style.display='none';}}catch(e){}}" +
            "setInterval(pollStatus,1200);pollStatus();";

        String tubeHtml =
            "<!DOCTYPE html><html><head><meta charset='utf-8'>" +
            "<meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".theater{background:linear-gradient(180deg,#0c1322,#070b13);border:1.5px solid #2d3d5c;" +
            "border-radius:26px;padding:14px;margin-bottom:14px;box-shadow:0 16px 40px rgba(0,0,0,.75)}" +
            ".stage{position:relative;width:100%;aspect-ratio:16/9;background:#000;border-radius:18px;" +
            "overflow:hidden;border:1px solid rgba(255,255,255,.12)}" +
            ".stage video{width:100%;height:100%;object-fit:contain;background:#000;display:block}" +
            ".vgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(285px,1fr));gap:14px;margin-top:14px}" +
            ".cap{background:linear-gradient(165deg,#151f33,#0b101b);border:1.5px solid #283650;" +
            "border-radius:24px;padding:12px;box-shadow:0 10px 26px rgba(0,0,0,.52),inset 0 1px 0 rgba(255,255,255,.07);" +
            "display:flex;flex-direction:column;justify-content:space-between}" +
            ".scr{position:relative;width:100%;aspect-ratio:16/9;border-radius:16px;background-color:#090e18;" +
            "background-size:cover;background-position:center;border:1px solid rgba(255,255,255,.14);" +
            "overflow:hidden;display:flex;flex-direction:column;justify-content:space-between;padding:10px}" +
            ".crt{position:absolute;inset:0;background:repeating-linear-gradient(0deg,rgba(0,0,0,.2) 0," +
            "rgba(0,0,0,.2) 2px,transparent 2px,transparent 5px),radial-gradient(circle,transparent 52%,rgba(0,0,0,.58) 100%);" +
            "pointer-events:none}" +
            ".orb{width:48px;height:48px;border-radius:999px;background:rgba(248,81,73,.94);color:#fff;" +
            "display:flex;align-items:center;justify-content:center;font-size:18px;margin:auto;" +
            "box-shadow:0 0 22px rgba(248,81,73,.75);z-index:2;padding-left:3px}" +
            ".bdg{background:rgba(5,8,15,.82);backdrop-filter:blur(6px);border:1px solid rgba(255,255,255,.15);" +
            "padding:3px 9px;border-radius:999px;font-size:10px;font-weight:700;color:#a5d6ff;font-family:monospace;z-index:2}" +
            ".vtitle{margin:10px 0 4px;font-size:15px;font-weight:700;line-height:1.3;" +
            "display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}" +
            ".vdesc{color:#8b949e;font-size:12.5px;line-height:1.4;" +
            "display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div id='th' class='theater' style='display:none'>" +
            "<div class='stage'><video id='pl' controls playsinline></video></div>" +
            "<div style='display:flex;justify-content:space-between;align-items:flex-start;gap:10px;margin-top:12px'>" +
            "<div><h3 id='nt' style='margin:0 0 4px;font-size:17px'></h3>" +
            "<div id='nm' style='color:#56d364;font-size:12px;font-family:monospace'></div></div>" +
            "<div style='display:flex;gap:6px'>" +
            "<div id='spdBtn' class='pill' style='padding:6px 11px;font-size:11px' onclick='cycleSpd()'>1x</div>" +
            "<div class='pill r' style='padding:6px 12px;font-size:11px' onclick=\"pl.pause();th.style.display='none'\">Close</div>" +
            "</div></div>" +
            "<p id='nd' style='color:#c9d1d9;font-size:13px;margin:8px 0 0;line-height:1.45;user-select:text'></p>" +
            "</div>" +
            "<div class='card' style='margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' " +
            "onclick=\"upBox.style.display=upBox.style.display==='none'?'block':'none'\">" +
            "<b style='font-size:14px'>+ Upload Video to BlueTube</b>" +
            "<span class='pill r' style='padding:5px 12px;font-size:11px'>New Video</span></div>" +
            "<div id='upBox' style='display:none;margin-top:10px'>" +
            "<input id='vt' placeholder='Video Title' onkeydown=\"if(event.key==='Enter')vd.focus()\">" +
            "<input id='vd' placeholder='Description (Optional)'>" +
            "<input type='file' id='vf' accept='video/*'>" +
            "<div style='display:flex;align-items:center;gap:10px;margin-top:4px'>" +
            "<div class='pill r' onclick='up()'>Publish Video</div>" +
            "<span id='st' style='color:#56d364;font-size:12px'></span></div>" +
            "</div></div>" +
            "<div id='em' class='card' style='display:none;border-color:#58a6ff'>" +
            "<h4 style='margin:0 0 6px'>Edit Video Details</h4>" +
            "<input id='et' placeholder='Title'>" +
            "<textarea id='ed' rows='2' placeholder='Description'></textarea>" +
            "<div style='display:flex;gap:8px;margin-top:4px'>" +
            "<div class='pill g' onclick='saveEd()'>Save Changes</div>" +
            "<div class='pill' onclick=\"em.style.display='none'\">Cancel</div></div>" +
            "</div>" +
            "<input id='vSearch' placeholder='Search videos or @creators...' style='margin-top:12px' oninput='renderVids()'>" +
            "<div id='vl' class='vgrid'></div><div id='toast' class='toast'></div>" +
            "<script>t_tube.className='pill active-r';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',vids=[],readyMap={},thumbReadyMap={},eid='',lastJson='',spds=[1,1.5,2],si=0;" +
            "pl.onerror=function(){toast('Video playback error: unsupported codec or incomplete file');};" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;')" +
            ".replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function fmtSz(b){if(!b)return 'VIDEO';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function fmtDur(s){if(!s||isNaN(s))return '';const m=Math.floor(s/60),sec=Math.floor(s%60);return m+':'+(sec<10?'0':'')+sec;}" +
            "function cycleSpd(){si=(si+1)%spds.length;pl.playbackRate=spds[si];spdBtn.textContent=spds[si]+'x';}" +
            "function captureMeta(file){return new Promise(res=>{try{const v=document.createElement('video');" +
            "const u=URL.createObjectURL(file);v.muted=true;v.playsInline=true;v.src=u;" +
            "v.onloadeddata=()=>{v.currentTime=Math.min(0.6,(v.duration||1)/3);};" +
            "v.onseeked=()=>{const dur=fmtDur(v.duration);const c=document.createElement('canvas');c.width=480;c.height=270;" +
            "c.getContext('2d').drawImage(v,0,0,480,270);c.toBlob(blob=>{URL.revokeObjectURL(u);res({blob,dur});},'image/jpeg',0.72);};" +
            "v.onerror=()=>{URL.revokeObjectURL(u);res({blob:null,dur:''});};" +
            "setTimeout(()=>res({blob:null,dur:''}),3500);}catch(e){res({blob:null,dur:''});}});}" +
            "async function up(){cu=localStorage.getItem('bg_u')||'guest';const f=vf.files[0];" +
            "if(!f){toast('Select a video file first');return;}st.textContent='Publishing...';" +
            "try{const ts=Date.now();const meta=await captureMeta(f);let thumbName='';" +
            "if(meta.blob){thumbName='th_'+ts+'.jpg';await fetch('/_upload?folder=media&name='+encodeURIComponent(thumbName),{method:'POST',body:meta.blob});}" +
            "const fn=ts+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');" +
            "const upRes=await(await fetch('/_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f})).json();" +
            "if(!upRes.ok)throw new Error('Upload failed');" +
            "await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify({" +
            "id:'v_'+ts+'_'+Math.floor(Math.random()*9999),fileName:fn,thumbName:thumbName,owner:cu," +
            "title:vt.value.trim()||f.name,description:vd.value.trim()||'Shared on BlueTube'," +
            "duration:meta.dur,sizeBytes:f.size,deleted:false,updatedAt:Date.now()})});" +
            "vt.value='';vd.value='';vf.value='';st.textContent='';upBox.style.display='none';lastJson='';" +
            "toast('Published to BlueTube');ld();}catch(e){st.textContent='';toast('Upload error: '+e.message);}}" +
            "async function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;" +
            "const chk=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();" +
            "if(!chk.ready){toast('Video is still syncing from nearby peer...');return;}" +
            "th.style.display='block';pl.src='/media/'+encodeURIComponent(v.fileName);pl.load();pl.playbackRate=spds[si];" +
            "pl.play().catch(e=>toast('Tap play on video: '+e.message));nt.textContent=v.title;" +
            "nm.textContent='@'+v.owner+(v.duration?' \\u2022 '+v.duration:'')+' \\u2022 '+fmtSz(v.sizeBytes);" +
            "nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;" +
            "eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;" +
            "v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';" +
            "await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;" +
            "v.deleted=true;v.updatedAt=Date.now();" +
            "await fetch('/_delete_file',{method:'POST',body:'media|'+v.fileName});" +
            "if(v.thumbName)await fetch('/_delete_file',{method:'POST',body:'media|'+v.thumbName});" +
            "await fetch('/_bluedb/videos',{method:'POST',body:JSON.stringify(v)});lastJson='';toast('Video deleted');ld();}" +
            "function renderVids(){cu=localStorage.getItem('bg_u')||'guest';" +
            "const q=(vSearch.value||'').toLowerCase().trim();" +
            "const list=vids.slice().reverse().filter(v=>!v.deleted&&(!q||(v.title+v.description+v.owner).toLowerCase().includes(q)));" +
            "vl.innerHTML=list.map(v=>{const ok=readyMap[v.fileName];const thOk=v.thumbName&&thumbReadyMap[v.thumbName];" +
            "const bgStyle=thOk?\"background-image:url('/media/\"+encodeURIComponent(v.thumbName)+\"')\"" +
            ":\"background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)\";" +
            "return `<div class='cap'><div><div class='scr' style=\"${bgStyle}\" onclick=\"playV('${v.id}')\">" +
            "<div class='crt'></div><div style='display:flex;justify-content:space-between'>" +
            "<span class='bdg'>BLUETUBE</span><span class='bdg'>${v.duration?v.duration+' \\u2022 ':''}${fmtSz(v.sizeBytes)}</span></div>" +
            "<div class='orb'>\\u25B6</div><div style='display:flex;justify-content:space-between'>" +
            "<span class='bdg'>@${esc(v.owner)}</span>" +
            "<span class='bdg' style='color:${ok?'#56d364':'#f0883e'}'>${ok?'PLAY READY':'SYNCING...'}</span></div></div>" +
            "<div class='vtitle' onclick=\"playV('${v.id}')\">${esc(v.title)}</div>" +
            "<div class='vdesc'>${esc(v.description)}</div></div>" +
            "${v.owner===cu?`<div style='margin-top:10px;display:flex;gap:8px'>" +
            "<div class='pill' style='padding:6px 14px;font-size:11px' onclick=\"openEd('${v.id}')\">Edit</div>" +
            "<div class='pill r' style='padding:6px 14px;font-size:11px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`;})" +
            ".join('')||'<div class=\"card\" style=\"color:#8b949e;grid-column:1/-1\">No videos yet. Tap + Upload Video to publish!</div>';}" +
            "async function ld(){try{const raw=await(await fetch('/_bluedb/videos')).text();" +
            "vids=JSON.parse(raw);let changed=(raw!==lastJson);lastJson=raw;" +
            "for(const v of vids){if(v.deleted)continue;" +
            "if(!readyMap[v.fileName]){const r=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();" +
            "if(r.ready){readyMap[v.fileName]=true;changed=true;}}" +
            "if(v.thumbName&&!thumbReadyMap[v.thumbName]){const tr=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.thumbName))).json();" +
            "if(tr.ready){thumbReadyMap[v.thumbName]=true;changed=true;}}}" +
            "if(changed)renderVids();}catch(e){}}" +
            "setInterval(ld,1200);ld();</script></body></html>";

        String socialHtml =
            "<!DOCTYPE html><html><head><meta charset='utf-8'>" +
            "<meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".av{display:inline-flex;align-items:center;justify-content:center;width:40px;height:40px;" +
            "border-radius:999px;font-weight:800;font-size:16px;color:#05080f;margin-right:10px;" +
            "flex-shrink:0;box-shadow:0 4px 12px rgba(0,0,0,.4)}" +
            ".cmt{background:rgba(5,8,15,.45);border:1px solid rgba(255,255,255,.06);padding:8px 12px;" +
            "border-radius:14px;margin-top:6px;font-size:13px;display:flex;justify-content:space-between;align-items:center}" +
            ".pimg{width:100%;max-height:340px;object-fit:cover;border-radius:18px;margin-top:10px;" +
            "border:1px solid rgba(255,255,255,.1);display:block}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' id='lc' style='margin-top:0'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>BlueGram Account</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>" +
            "Create once or sign in with your credentials from any device.</div>" +
            "<input id='u' placeholder='Username (e.g. sanchu)' onkeydown=\"if(event.key==='Enter')p.focus()\">" +
            "<input id='p' type='password' placeholder='Passcode (Press Enter)' onkeydown=\"if(event.key==='Enter')auth()\">" +
            "<div class='pill g' style='margin-top:4px' onclick='auth()'>Sign In / Create Account</div>" +
            "</div>" +
            "<div class='card' id='pc' style='display:none;margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;gap:8px'>" +
            "<div style='display:flex;align-items:center'><div id='pav' class='av'>U</div>" +
            "<div><b id='ptit'></b> <span id='pbdg' style='font-size:11px;padding:2px 8px;border-radius:999px;" +
            "background:rgba(88,166,255,.18);color:#79c0ff'></span>" +
            "<div id='pbio' style='color:#8b949e;font-size:12px;margin-top:2px'></div></div></div>" +
            "<div style='display:flex;gap:6px'>" +
            "<div class='pill' style='padding:6px 12px' onclick=\"ep.style.display=ep.style.display==='none'?'block':'none'\">Edit</div>" +
            "<div class='pill r' style='padding:6px 12px' onclick='logout()'>Out</div></div>" +
            "</div>" +
            "<div id='ep' style='display:none;margin-top:12px;padding-top:12px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='dn' placeholder='Display Name'>" +
            "<input id='bg' placeholder='Status Badge'>" +
            "<input id='bi' placeholder='Bio'>" +
            "<select id='cl'><option value='#3fb950'>Emerald Green</option><option value='#58a6ff'>Cyber Blue</option>" +
            "<option value='#ff7b72'>Coral Red</option><option value='#d2a8ff'>Neon Purple</option>" +
            "<option value='#f0883e'>Retro Amber</option></select>" +
            "<div class='pill g' style='margin-top:4px' onclick='saveProf()'>Save Profile</div>" +
            "</div></div>" +
            "<div class='card'><textarea id='pt' rows='3' placeholder='Share a post with everyone...'></textarea>" +
            "<div style='display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:4px'>" +
            "<div class='pill g' onclick='pub()'>Publish Post</div>" +
            "<label class='pill' style='cursor:pointer'>+ Photo" +
            "<input type='file' id='pimg' accept='image/*' style='display:none' " +
            "onchange=\"imgLbl.textContent=this.files[0]?this.files[0].name:''\"></label>" +
            "<span id='imgLbl' style='font-size:12px;color:#8b949e'></span>" +
            "</div></div>" +
            "<div id='fd'></div><div id='toast' class='toast'></div>" +
            "<script>t_gram.className='pill active-g';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'',users=[],posts=[],imgReadyMap={},lastSnap='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;')" +
            ".replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function logout(){cu='';localStorage.removeItem('bg_u');refreshUsr();renderProf();renderFeed();toast('Signed out');}" +
            "function compressImgBlob(file){return new Promise(res=>{if(!file){res(null);return;}" +
            "const u=URL.createObjectURL(file);const im=new Image();" +
            "im.onload=()=>{const c=document.createElement('canvas');const max=720;" +
            "const sc=Math.min(1,max/Math.max(im.width,im.height));c.width=Math.round(im.width*sc);" +
            "c.height=Math.round(im.height*sc);c.getContext('2d').drawImage(im,0,0,c.width,c.height);" +
            "URL.revokeObjectURL(u);c.toBlob(b=>res(b),'image/jpeg',0.72);};" +
            "im.onerror=()=>{URL.revokeObjectURL(u);res(null);};im.src=u;});}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();" +
            "if(!uv||!pv){toast('Enter username & passcode');return;}" +
            "users=await(await fetch('/_bluedb/users')).json();" +
            "const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}" +
            "if(!f)await fetch('/_bluedb/users',{method:'POST',body:JSON.stringify({" +
            "u:uv,p:pv,displayName:uv,badge:'Member',bio:'BlueNet Member',color:'#3fb950',updatedAt:Date.now()})});" +
            "cu=uv;localStorage.setItem('bg_u',cu);refreshUsr();lastSnap='';toast('Signed in as @'+cu);loadAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;" +
            "f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';" +
            "f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();" +
            "await fetch('/_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';" +
            "lastSnap='';toast('Profile saved');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;" +
            "const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Member',bio:'',color:'#3fb950'};" +
            "pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();" +
            "ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Member';" +
            "pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}" +
            "if(!pt.value.trim()&&!pimg.files[0]){toast('Write text or attach a photo');return;}" +
            "const ts=Date.now();let imageName='';" +
            "if(pimg.files[0]){const blob=await compressImgBlob(pimg.files[0]);" +
            "if(blob){imageName='img_'+ts+'.jpg';" +
            "await fetch('/_upload?folder=social&name='+encodeURIComponent(imageName),{method:'POST',body:blob});}}" +
            "await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify({" +
            "id:'p_'+ts+'_'+Math.floor(Math.random()*9999),author:cu,text:pt.value.trim(),imageName:imageName," +
            "time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})," +
            "likes:[],comments:[],deleted:false,updatedAt:Date.now()})});" +
            "pt.value='';pimg.value='';imgLbl.textContent='';lastSnap='';toast('Published');loadAll();}" +
            "async function likeP(id){if(!cu){toast('Sign in to like');return;}" +
            "const p=posts.find(x=>x.id===id);if(!p)return;p.likes=p.likes||[];" +
            "const i=p.likes.indexOf(cu);i>=0?p.likes.splice(i,1):p.likes.push(cu);p.updatedAt=Date.now();" +
            "await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}" +
            "const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;" +
            "const p=posts.find(x=>x.id===id);p.comments=p.comments||[];" +
            "p.comments.push({cid:'c_'+Date.now()+'_'+Math.floor(Math.random()*999),author:cu,text:inp.value.trim()," +
            "time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});" +
            "p.updatedAt=Date.now();inp.value='';" +
            "await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;" +
            "p.comments=p.comments.filter(c=>!(c.cid===cid&&c.author===cu));p.updatedAt=Date.now();" +
            "await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;" +
            "p.deleted=true;p.updatedAt=Date.now();" +
            "if(p.imageName)await fetch('/_delete_file',{method:'POST',body:'social|'+p.imageName});" +
            "await fetch('/_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{" +
            "const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};" +
            "const lk=(p.likes||[]).includes(cu);const imgOk=p.imageName&&imgReadyMap[p.imageName];" +
            "const bdgHtml=um.badge?`<span style='font-size:10px;padding:2px 8px;border-radius:999px;" +
            "background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:'';" +
            "const txtHtml=p.text?`<p style='margin:10px 0;font-size:15px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(p.text)}</p>`:'';" +
            "const imgHtml=p.imageName?(imgOk?`<img class='pimg' src='/social/${encodeURIComponent(p.imageName)}'>`" +
            ":`<div style='margin-top:10px;padding:12px;border-radius:16px;background:rgba(255,255,255,.04);color:#f0883e;font-size:12px'>Syncing photo from mesh...</div>`):'';" +
            "const cmtHtml=(p.comments||[]).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>" +
            "${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\\u2715</span>`:''}</div>`).join('');" +
            "return `<div class='card'><div style='display:flex;align-items:center'>" +
            "<div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div>" +
            "<div><b>${esc(um.displayName||p.author)}</b> ${bdgHtml}" +
            "<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div>" +
            "${txtHtml}${imgHtml}<div style='display:flex;gap:8px;margin-top:10px'>" +
            "<div class='pill ${lk?'liked':''}' onclick=\"likeP('${p.id}')\">\\u2665 ${(p.likes||[]).length}</div>" +
            "${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>" +
            "${cmtHtml}<div style='display:flex;gap:6px;margin-top:8px'>" +
            "<input id='ci_${p.id}' style='margin:0' placeholder='Write a comment...' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\">" +
            "<div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;})" +
            ".join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts yet. Share the first post!</div>';}" +
            "async function loadAll(){try{const uRaw=await(await fetch('/_bluedb/users')).text();" +
            "const pRaw=await(await fetch('/_bluedb/posts')).text();" +
            "let changed=(uRaw+pRaw!==lastSnap);lastSnap=uRaw+pRaw;users=JSON.parse(uRaw);posts=JSON.parse(pRaw);" +
            "for(const p of posts){if(!p.deleted&&p.imageName&&!imgReadyMap[p.imageName]){" +
            "const r=await(await fetch('/api/ready?folder=social&name='+encodeURIComponent(p.imageName))).json();" +
            "if(r.ready){imgReadyMap[p.imageName]=true;changed=true;}}}" +
            "if(changed){renderProf();renderFeed();}}catch(e){}}" +
            "setInterval(loadAll,1200);loadAll();</script></body></html>";

        String vaultHtml =
            "<!DOCTYPE html><html><head><meta charset='utf-8'>" +
            "<meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 4px;font-size:16px'>Share Files & Information</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>" +
            "Share any APK, PDF, ZIP, audio, document, or info note across every device automatically.</div>" +
            "<input id='ft' placeholder='Title / Topic'>" +
            "<textarea id='fn' rows='2' placeholder='Information, guide, credentials, or description...'></textarea>" +
            "<input type='file' id='ff'>" +
            "<div style='display:flex;align-items:center;gap:10px;margin-top:4px'>" +
            "<div class='pill' onclick='shareItem()'>Publish to Shared Vault</div>" +
            "<span id='vst' style='color:#56d364;font-size:12px'></span></div>" +
            "</div>" +
            "<input id='fSearch' placeholder='Search files or info notes...' style='margin-top:12px' oninput='renderVault()'>" +
            "<div id='fl'></div><div id='toast' class='toast'></div>" +
            "<script>t_vault.className='pill active-b';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',items=[],fileReadyMap={},lastV='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;')" +
            ".replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function fmtSz(b){if(!b)return 'NOTE';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function extTag(n){if(!n||!n.includes('.'))return 'INFO';return n.split('.').pop().toUpperCase().slice(0,5);}" +
            "async function shareItem(){cu=localStorage.getItem('bg_u')||'guest';const f=ff.files[0];" +
            "if(!f&&!ft.value.trim()&&!fn.value.trim()){toast('Add a file or info note');return;}" +
            "vst.textContent='Publishing...';try{let stored='',orig='',mime='',sz=0;" +
            "if(f){stored=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');orig=f.name;" +
            "mime=f.type||'application/octet-stream';sz=f.size;" +
            "await fetch('/_upload?folder=vault&name='+encodeURIComponent(stored),{method:'POST',body:f});}" +
            "await fetch('/_bluedb/files',{method:'POST',body:JSON.stringify({" +
            "id:'f_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:stored,displayName:orig," +
            "mimeType:mime,sizeBytes:sz,title:ft.value.trim()||orig||'Shared Info',note:fn.value.trim()," +
            "owner:cu,deleted:false,updatedAt:Date.now()})});" +
            "ft.value='';fn.value='';ff.value='';vst.textContent='';lastV='';toast('Published to all devices');ldV();}" +
            "catch(e){vst.textContent='';toast('Share error: '+e.message);}}" +
            "function saveDl(id){const x=items.find(i=>i.id===id);if(!x||!x.fileName)return;" +
            "if(!fileReadyMap[x.fileName]){toast('File still syncing from mesh...');return;}" +
            "if(window.BlueBridge){toast(BlueBridge.saveToDownloads('vault',x.fileName,x.displayName||x.fileName,x.mimeType));}" +
            "else{window.open('/vault/'+encodeURIComponent(x.fileName));}}" +
            "async function delF(id){const x=items.find(i=>i.id===id);if(!x||x.owner!==cu)return;" +
            "x.deleted=true;x.updatedAt=Date.now();" +
            "if(x.fileName)await fetch('/_delete_file',{method:'POST',body:'vault|'+x.fileName});" +
            "await fetch('/_bluedb/files',{method:'POST',body:JSON.stringify(x)});lastV='';toast('Deleted');ldV();}" +
            "function renderVault(){cu=localStorage.getItem('bg_u')||'guest';" +
            "const q=(fSearch.value||'').toLowerCase().trim();" +
            "const list=items.slice().reverse().filter(x=>!x.deleted&&(!q||(x.title+x.note+x.displayName+x.owner).toLowerCase().includes(q)));" +
            "fl.innerHTML=list.map(x=>{const ok=!x.fileName||fileReadyMap[x.fileName];" +
            "const noteHtml=x.note?`<p style='margin:10px 0;font-size:14px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(x.note)}</p>`:'';" +
            "const dlBtn=x.fileName?`<div class='pill ${ok?'g':'r'}' onclick=\"saveDl('${x.id}')\">" +
            "${ok?('Save File ('+esc(x.displayName||x.fileName)+')'):'Syncing File...'}</div>`:'';" +
            "const delBtn=x.owner===cu?`<div class='pill r' onclick=\"delF('${x.id}')\">Delete</div>`:'';" +
            "return `<div class='card'><div style='display:flex;justify-content:space-between;align-items:center;gap:8px'>" +
            "<b style='font-size:15px'>${esc(x.title)}</b>" +
            "<span style='font-size:11px;font-weight:700;padding:3px 10px;border-radius:999px;" +
            "background:rgba(88,166,255,.15);color:#79c0ff;font-family:monospace'>" +
            "${extTag(x.displayName)} &bull; ${fmtSz(x.sizeBytes)}</span></div>" +
            "<div style='color:#8b949e;font-size:12px;margin-top:3px'>Shared by @${esc(x.owner)}</div>" +
            "${noteHtml}<div style='display:flex;gap:8px;margin-top:10px;flex-wrap:wrap'>${dlBtn}${delBtn}</div></div>`;})" +
            ".join('')||'<div class=\"card\" style=\"color:#8b949e\">No files or info shared yet.</div>';}" +
            "async function ldV(){try{const raw=await(await fetch('/_bluedb/files')).text();" +
            "let changed=(raw!==lastV);lastV=raw;items=JSON.parse(raw);" +
            "for(const x of items){if(!x.deleted&&x.fileName&&!fileReadyMap[x.fileName]){" +
            "const r=await(await fetch('/api/ready?folder=vault&name='+encodeURIComponent(x.fileName))).json();" +
            "if(r.ready){fileReadyMap[x.fileName]=true;changed=true;}}}" +
            "if(changed)renderVault();}catch(e){}}" +
            "setInterval(ldV,1200);ldV();</script></body></html>";

        String toolsHtml =
            "<!DOCTYPE html><html><head><meta charset='utf-8'>" +
            "<meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            "textarea.code{font-family:monospace;font-size:12px}" +
            "iframe{width:100%;height:340px;border:1px solid rgba(255,255,255,.12);border-radius:18px;background:#05080f;margin-top:10px}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Live Mesh Bulletin</h3>" +
            "<div style='display:flex;gap:8px'>" +
            "<input id='bm' style='margin:0' placeholder='Broadcast live message to everyone...' onkeydown=\"if(event.key==='Enter')sendB()\">" +
            "<div class='pill p' onclick='sendB()'>Post</div></div>" +
            "<div id='bl' style='margin-top:8px;max-height:170px;overflow-y:auto;font-size:13px;user-select:text'></div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Offline Unit & Storage Calculator</h3>" +
            "<div style='display:flex;gap:8px'>" +
            "<input id='cv' type='number' style='margin:0' placeholder='Enter value' oninput='calc()'>" +
            "<select id='cuSel' style='margin:0' onchange='calc()'>" +
            "<option value='mb_kb'>MB to KB</option><option value='gb_mb'>GB to MB</option>" +
            "<option value='km_mi'>KM to Miles</option><option value='c_f'>Celsius to Fahrenheit</option></select></div>" +
            "<div id='cr' style='margin-top:8px;color:#56d364;font-weight:700;font-size:14px'>Result: \\u2014</div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Offline Text & Base64 Encoder</h3>" +
            "<textarea id='encIn' rows='2' placeholder='Enter text to encode/decode...' oninput='runEnc()'></textarea>" +
            "<div style='display:flex;gap:6px;flex-wrap:wrap'>" +
            "<div class='pill' onclick=\"encMode='b64e';runEnc()\">Base64 Encode</div>" +
            "<div class='pill' onclick=\"encMode='b64d';runEnc()\">Base64 Decode</div>" +
            "<div class='pill' onclick=\"encMode='hex';runEnc()\">Hex</div></div>" +
            "<div id='encOut' style='margin-top:8px;padding:10px;border-radius:14px;background:#090e19;" +
            "border:1px solid #28344b;font-family:monospace;font-size:12px;word-break:break-all;user-select:text;color:#a5d6ff'>Ready</div>" +
            "</div>" +
            "<div class='card'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' " +
            "onclick=\"tb.style.display=tb.style.display==='none'?'block':'none'\">" +
            "<b style='font-size:14px'>+ Publish Custom Tool to All Phones</b>" +
            "<span class='pill p' style='padding:5px 12px;font-size:11px'>Build Tool</span></div>" +
            "<div id='tb' style='display:none;margin-top:10px'>" +
            "<input id='tn' placeholder='Tool Name (e.g. Offline Counter)'>" +
            "<input id='td' placeholder='Short Description'>" +
            "<textarea id='tc' class='code' rows='6' placeholder='HTML/JS code...'></textarea>" +
            "<div class='pill p' style='margin-top:4px' onclick='pubTool()'>Sync Tool to Everyone</div>" +
            "</div></div>" +
            "<div id='tl'></div><div id='toast' class='toast'></div>" +
            "<script>t_tools.className='pill active-p';" + statusJs +
            "tc.value='<!DOCTYPE html><html><body style=\"background:#05080f;color:#fff;font-family:sans-serif;padding:14px\">" +
            "<h3>Tap Counter</h3><button onclick=\"n.textContent=+n.textContent+1\" " +
            "style=\"padding:12px 24px;border-radius:99px;background:#58a6ff;border:0;font-weight:700\">" +
            "Count: <span id=\"n\">0</span></button></body></html>';" +
            "let cu=localStorage.getItem('bg_u')||'guest',tools=[],lastB='',lastT='',encMode='b64e';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;')" +
            ".replace(/>/g,'&gt;').replace(/\"/g,'&quot;').replace(/'/g,'&#39;');}" +
            "function calc(){const v=parseFloat(cv.value);if(isNaN(v)){cr.textContent='Result: \\u2014';return;}" +
            "const m=cuSel.value;cr.textContent='Result: '+(m==='mb_kb'?(v*1024).toFixed(0)+' KB'" +
            ":m==='gb_mb'?(v*1024).toFixed(0)+' MB':m==='km_mi'?(v*0.621371).toFixed(2)+' mi':((v*9/5)+32).toFixed(1)+' \\u00B0F');}" +
            "function runEnc(){const v=encIn.value;if(!v){encOut.textContent='Ready';return;}" +
            "try{if(encMode==='b64e')encOut.textContent=btoa(unescape(encodeURIComponent(v)));" +
            "else if(encMode==='b64d')encOut.textContent=decodeURIComponent(escape(atob(v.trim())));" +
            "else encOut.textContent=Array.from(new TextEncoder().encode(v)).map(b=>b.toString(16).padStart(2,'0')).join(' ');}" +
            "catch(e){encOut.textContent='Invalid input';}}" +
            "async function sendB(){cu=localStorage.getItem('bg_u')||'guest';if(!bm.value.trim())return;" +
            "await fetch('/_bluedb/bulletins',{method:'POST',body:JSON.stringify({" +
            "id:'b_'+Date.now()+'_'+Math.floor(Math.random()*9999),author:cu,text:bm.value.trim()," +
            "time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),updatedAt:Date.now()})});" +
            "bm.value='';lastB='';toast('Bulletin synced');ldT();}" +
            "async function pubTool(){cu=localStorage.getItem('bg_u')||'guest';" +
            "if(!tn.value.trim()||!tc.value.trim()){toast('Enter name & code');return;}" +
            "await fetch('/_bluedb/tools',{method:'POST',body:JSON.stringify({" +
            "id:'t_'+Date.now()+'_'+Math.floor(Math.random()*9999),name:tn.value.trim()," +
            "desc:td.value.trim()||'Shared Offline Tool',code:tc.value,owner:cu,deleted:false,updatedAt:Date.now()})});" +
            "tn.value='';td.value='';tb.style.display='none';lastT='';toast('Tool published to mesh');ldT();}" +
            "async function delTool(id){const x=tools.find(t=>t.id===id);if(!x||x.owner!==cu)return;" +
            "x.deleted=true;x.updatedAt=Date.now();" +
            "await fetch('/_bluedb/tools',{method:'POST',body:JSON.stringify(x)});lastT='';toast('Tool removed');ldT();}" +
            "async function ldT(){try{cu=localStorage.getItem('bg_u')||'guest';" +
            "const bRaw=await(await fetch('/_bluedb/bulletins')).text();" +
            "if(bRaw!==lastB){lastB=bRaw;const bs=JSON.parse(bRaw);" +
            "bl.innerHTML=bs.slice().reverse().map(x=>`<div style='padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06)'>" +
            "<b>@${esc(x.author)}</b> <small style='color:#8b949e'>${esc(x.time)}</small>: ${esc(x.text)}</div>`)" +
            ".join('')||'<div style=\"color:#8b949e\">No bulletins yet.</div>';}" +
            "const tRaw=await(await fetch('/_bluedb/tools')).text();" +
            "if(tRaw!==lastT){lastT=tRaw;tools=JSON.parse(tRaw);" +
            "tl.innerHTML=tools.slice().reverse().filter(x=>!x.deleted).map(x=>" +
            "`<div class='card'><div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div><b>${esc(x.name)}</b><div style='color:#8b949e;font-size:12px'>${esc(x.desc)} &bull; by @${esc(x.owner)}</div></div>" +
            "${x.owner===cu?`<div class='pill r' style='padding:5px 12px;font-size:11px' onclick=\"delTool('${x.id}')\">Delete</div>`:''}</div>" +
            "<iframe sandbox='allow-scripts' srcdoc=\"${esc(x.code)}\"></iframe></div>`).join('');}}catch(e){}}" +
            "setInterval(ldT,1200);ldT();</script></body></html>";

        String debugHtml =
            "<!DOCTYPE html><html><head><meta charset='utf-8'>" +
            "<meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".kv{display:flex;justify-content:space-between;padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06);font-size:12.5px}" +
            ".kv span:last-child{font-family:monospace;font-weight:700;color:#a5d6ff;text-align:right}" +
            ".logbox{background:#060911;border:1px solid #22304a;border-radius:16px;padding:10px;max-height:290px;" +
            "overflow-y:auto;font-family:monospace;font-size:11.5px;line-height:1.45;user-select:text;color:#c9d1d9}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px'>" +
            "<h3 style='margin:0;font-size:16px'>Developer Mesh Diagnostics</h3>" +
            "<div style='display:flex;gap:6px;flex-wrap:wrap'>" +
            "<div class='pill g' style='padding:6px 11px;font-size:11px' onclick=\"fetch('/api/sync',{method:'POST'});toast('Force sync triggered')\">Force Sync</div>" +
            "<div class='pill' style='padding:6px 11px;font-size:11px' onclick=\"fetch('/api/radio/restart',{method:'POST'});toast('Restarting BLE radio')\">Restart Radio</div>" +
            "<div class='pill p' style='padding:6px 11px;font-size:11px' onclick='copyReport()'>Copy Report</div>" +
            "</div></div>" +
            "<div id='sysGrid'></div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 8px;font-size:15px'>Discovered Mesh Peers</h3>" +
            "<div id='peerBox' style='font-size:12.5px;color:#8b949e'>Scanning for nearby BlueNet devices...</div>" +
            "</div>" +
            "<div class='card'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:8px'>" +
            "<h3 style='margin:0;font-size:15px'>Live Radio & Sync Event Log</h3>" +
            "<div class='pill r' style='padding:4px 10px;font-size:11px' onclick=\"fetch('/api/logs/clear',{method:'POST'});ldDbg()\">Clear</div>" +
            "</div>" +
            "<div id='logBox' class='logbox'>Loading logs...</div>" +
            "</div><div id='toast' class='toast'></div>" +
            "<script>t_dbg.className='pill active-y';" + statusJs +
            "let lastDbgJson='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function copyReport(){if(!lastDbgJson)return;if(window.BlueBridge){BlueBridge.copyText(lastDbgJson);" +
            "toast('Debug report copied to clipboard');}else{navigator.clipboard&&navigator.clipboard.writeText(lastDbgJson);toast('Copied');}}" +
            "async function ldDbg(){try{const raw=await(await fetch('/api/debug')).text();lastDbgJson=raw;const d=JSON.parse(raw);" +
            "const ok=(b)=>b?'<span style=\"color:#56d364\">OK</span>':'<span style=\"color:#ff7b72\">OFF / MISSING</span>';" +
            "sysGrid.innerHTML=`" +
            "<div class='kv'><span>Node ID / State Hash</span><span>#${esc(d.nodeId)} \\u2022 ${esc(d.stateHash)}</span></div>" +
            "<div class='kv'><span>Device / Android SDK</span><span>${esc(d.deviceModel)} (API ${d.sdkInt})</span></div>" +
            "<div class='kv'><span>Bluetooth / Perms / Loc</span><span>${ok(d.btOn)} / ${ok(d.permsOk)} / ${ok(d.locOk)}</span></div>" +
            "<div class='kv'><span>BLE Advertiser</span><span>${esc(d.advState)}</span></div>" +
            "<div class='kv'><span>BLE Scanner</span><span>${esc(d.scanState)}</span></div>" +
            "<div class='kv'><span>Transport Server</span><span>${d.psm>0?('L2CAP PSM '+d.psm+' + GATT'):'GATT Only (PSM 0)'}</span></div>" +
            "<div class='kv'><span>BLE Packets / BlueNet Beacons</span><span>${d.packetsSeen} / ${d.beaconsSeen}</span></div>" +
            "<div class='kv'><span>Sync Success / Fail</span><span>${d.syncOkCount} OK / ${d.syncFailCount} Fail</span></div>" +
            "<div class='kv'><span>DB Records (U/P/V/F/B/T)</span><span>${d.dbCounts.users}/${d.dbCounts.posts}/${d.dbCounts.videos}/${d.dbCounts.files}/${d.dbCounts.bulletins}/${d.dbCounts.tools}</span></div>" +
            "<div class='kv'><span>Queued Missing Files</span><span>${d.missingAssets.length?esc(d.missingAssets.join(', ')):'None (0)'}</span></div>" +
            "${d.lastError?`<div class='kv'><span>Last Error</span><span style='color:#ff7b72'>${esc(d.lastError)}</span></div>`:''}`;" +
            "peerBox.innerHTML=d.peers.length?d.peers.map(p=>`<div style='padding:8px 0;border-bottom:1px solid rgba(255,255,255,.06);user-select:text'>" +
            "<b>Peer #${esc(p.nodeId)}</b> &bull; RSSI ${p.rssi}dBm &bull; ${p.psm>0?'L2CAP PSM '+p.psm:'GATT'}<br>" +
            "<span style='font-family:monospace;font-size:11px;color:#a5d6ff'>Hash=${esc(p.hash)} (Local=${esc(d.stateHash)}) &bull; Seen ${p.ageSec}s ago &bull; ${esc(p.lastResult)}</span></div>`).join('')" +
            ":'No BlueNet peers detected yet. Make sure both phones have Bluetooth ON and are within range.';" +
            "logBox.innerHTML=d.logs.map(l=>`<div style='padding:2px 0;border-bottom:1px solid rgba(255,255,255,.03)'>${esc(l)}</div>`).join('')||'No log events yet.';" +
            "}catch(e){}}" +
            "setInterval(ldDbg,1000);ldDbg();</script></body></html>";

        writeTextFile(new File(siteRoot, "index.html"), tubeHtml);
        writeTextFile(new File(siteRoot, "social.html"), socialHtml);
        writeTextFile(new File(siteRoot, "vault.html"), vaultHtml);
        writeTextFile(new File(siteRoot, "tools.html"), toolsHtml);
        writeTextFile(new File(siteRoot, "debug.html"), debugHtml);
    }

    private static void writeTextFile(File f, String content) {
        try (FileOutputStream fos = new FileOutputStream(f)) {
            fos.write(content.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private static byte[] readBytes(InputStream is) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int n;
        while ((n = is.read(buf)) != -1) b.write(buf, 0, n);
        is.close();
        return b.toByteArray();
    }
}