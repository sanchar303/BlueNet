package com.bluenet.mesh;

import android.Manifest;
import android.app.*;
import android.bluetooth.*;
import android.bluetooth.le.*;
import android.content.Context;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.content.pm.ServiceInfo;
import android.net.Uri;
import android.os.Build;
import android.os.IBinder;
import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.*;
import java.util.zip.CRC32;

public class MeshService extends Service {
    private static final String CHANNEL_ID = "bluenet_mesh_channel";
    private static final int NOTIF_ID = 8848;
    private static final int COMPANY_ID = 0xFFFF;
    private static final UUID SERVICE_UUID = UUID.fromString("0000cafe-0000-1000-8000-00805f9b34fb");
    private static final UUID REQ_UUID     = UUID.fromString("0000caf1-0000-1000-8000-00805f9b34fb");
    private static final UUID RESP_UUID    = UUID.fromString("0000caf2-0000-1000-8000-00805f9b34fb");

    static class PeerNode {
        String nodeId;
        BluetoothDevice device;
        int stateHash;
        int l2capPsm;
        long lastSeen;
        int lastSyncedHash;
        long lastAttemptMs;
    }

    static class Assembly {
        int total = -1;
        long updated = System.currentTimeMillis();
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    private BluetoothAdapter adapter;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private BluetoothServerSocket l2capServer;
    private BluetoothGattServer gattServer;
    private BluetoothGattCharacteristic respChar;
    private ScanCallback activeScanCallback;
    private final AdvertiseCallback advCallback = new AdvertiseCallback() {};
    private final ReentrantLock syncLock = new ReentrantLock();
    private final Semaphore notifyAck = new Semaphore(0);

    private final Set<Integer> seenBeacons = Collections.synchronizedSet(new HashSet<>());
    private final Map<String, PeerNode> peers = new ConcurrentHashMap<>();
    private final Map<Integer, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();

    private String nodeId;
    private int myL2capPsm = 0;
    private File siteRoot;
    private volatile boolean httpRunning = false;
    private volatile boolean meshRunning = false;
    private volatile boolean syncingNow = false;
    private volatile String syncStatus = "Mesh Ready";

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
        startBluetoothMesh();

        // Watchdog: auto-starts mesh when Bluetooth is turned ON, and triggers sync if peers differ
        new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(3000);
                    if (!canUseBle()) continue;
                    BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
                    BluetoothAdapter ad = (bm != null) ? bm.getAdapter() : null;
                    if (ad == null || !ad.isEnabled()) {
                        meshRunning = false;
                        syncStatus = "Bluetooth Off";
                        continue;
                    }
                    if (!meshRunning) {
                        startBluetoothMesh();
                        continue;
                    }
                    long now = System.currentTimeMillis();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 25000);
                    peers.entrySet().removeIf(e -> (now - e.getValue().lastSeen) > 40000);

                    int myHash = computeDbFingerprint();
                    boolean needSync = hasMissingLocalAssets();
                    if (!needSync) {
                        for (PeerNode p : peers.values()) {
                            if (p.stateHash != myHash) {
                                needSync = true;
                                break;
                            }
                        }
                    }
                    if (needSync && !peers.isEmpty()) {
                        triggerInstantSync();
                    }
                } catch (Exception ignored) {}
            }
        }).start();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (!meshRunning) {
            startBluetoothMesh();
        }
        return START_STICKY;
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private boolean canUseBle() {
        if (Build.VERSION.SDK_INT >= 31) {
            return checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_SCAN) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_ADVERTISE) == PackageManager.PERMISSION_GRANTED;
        }
        return checkSelfPermission(Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED;
    }

    private void updateNotification(String text) {
        try {
            if (!canUseBle()) return;
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (Build.VERSION.SDK_INT >= 26 && nm != null) {
                NotificationChannel ch = new NotificationChannel(CHANNEL_ID, "BlueNet Auto-Sync", NotificationManager.IMPORTANCE_LOW);
                ch.setShowBadge(false);
                nm.createNotificationChannel(ch);
            }
            Intent openIntent = new Intent(this, MainActivity.class);
            PendingIntent pi = PendingIntent.getActivity(this, 0, openIntent,
                    Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0);

            Notification.Builder nb = (Build.VERSION.SDK_INT >= 26)
                    ? new Notification.Builder(this, CHANNEL_ID)
                    : new Notification.Builder(this);

            Notification notif = nb.setContentTitle("BlueNet")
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
        } catch (Exception ignored) {}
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

    private int computeDbFingerprint() {
        CRC32 crc = new CRC32();
        String[] cols = {"users", "posts", "videos", "files", "tools", "bulletins"};
        for (String c : cols) {
            crc.update(readDbRaw(c).getBytes(StandardCharsets.UTF_8));
        }
        return (int) crc.getValue();
    }

    private synchronized void startBluetoothMesh() {
        if (meshRunning || !canUseBle()) return;
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) return;
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            syncStatus = "Bluetooth Off";
            return;
        }

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();

        try {
            // 1. Primary High-Speed BLE L2CAP Credit-Based Channel Server (Android 10+ / API 29+)
            myL2capPsm = 0;
            if (Build.VERSION.SDK_INT >= 29) {
                try {
                    l2capServer = adapter.listenUsingInsecureL2capChannel();
                    myL2capPsm = l2capServer.getPsm();
                    new Thread(() -> {
                        while (meshRunning && l2capServer != null) {
                            try {
                                BluetoothSocket client = l2capServer.accept();
                                new Thread(() -> handleL2capServerClient(client)).start();
                            } catch (Exception e) {
                                if (!meshRunning) break;
                                try { Thread.sleep(300); } catch (InterruptedException ignored) {}
                            }
                        }
                    }).start();
                } catch (Exception ignored) {
                    myL2capPsm = 0;
                }
            }

            // 2. Universal BLE GATT Server Fallback (Android 8/9 & devices with L2CAP disabled)
            gattServer = bm.openGattServer(this, new BluetoothGattServerCallback() {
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
            respChar.addDescriptor(new BluetoothGattDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"),
                    BluetoothGattDescriptor.PERMISSION_WRITE | BluetoothGattDescriptor.PERMISSION_READ));
            svc.addCharacteristic(reqCh);
            svc.addCharacteristic(respChar);
            if (gattServer != null) gattServer.addService(svc);

            // 3. BLE Beacon Scanner
            activeScanCallback = new ScanCallback() {
                @Override
                public void onScanResult(int cbType, ScanResult res) {
                    ScanRecord rec = res.getScanRecord();
                    if (rec == null) return;
                    byte[] d = rec.getManufacturerSpecificData(COMPANY_ID);
                    // Magic 'B','N'(2) + beaconId(4) + ttl(1) + stateHash(4) + l2capPsm(2) + originId(6) = 19 bytes
                    if (d == null || d.length < 19 || d[0] != 0x42 || d[1] != 0x4E) return;
                    ByteBuffer bb = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN);
                    int beaconId = bb.getInt(2);
                    int remoteHash = bb.getInt(7);
                    int remotePsm = bb.getShort(11) & 0xFFFF;
                    String originId = new String(d, 13, 6, StandardCharsets.UTF_8);

                    if (seenBeacons.add(beaconId) && !originId.equals(nodeId)) {
                        PeerNode p = peers.computeIfAbsent(originId, k -> new PeerNode());
                        p.nodeId = originId;
                        p.device = res.getDevice();
                        p.stateHash = remoteHash;
                        p.l2capPsm = remotePsm;
                        p.lastSeen = System.currentTimeMillis();

                        int localHash = computeDbFingerprint();
                        if ((remoteHash != localHash || hasMissingLocalAssets())
                                && (System.currentTimeMillis() - p.lastAttemptMs) > 1500) {
                            triggerInstantSync();
                        }
                    }
                }
            };

            resumeScan();
            meshRunning = true;
            syncStatus = "Mesh Live";
            updateNotification("Auto-sync active");
        } catch (SecurityException e) {
            return;
        }

        // Fast 1.5s state beacon pulse
        new Thread(() -> {
            Random rng = new Random();
            while (meshRunning) {
                emitMyBeacon(rng);
                try { Thread.sleep(1500); } catch (InterruptedException ignored) {}
            }
        }).start();
    }

    private void handleL2capServerClient(BluetoothSocket sock) {
        try (BluetoothSocket s = sock;
             DataInputStream dis = new DataInputStream(new BufferedInputStream(s.getInputStream()));
             DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()))) {
            byte cmd = dis.readByte();
            if (cmd == 1) {
                int len = dis.readInt();
                if (len < 0 || len > 10_000_000) return;
                byte[] inBytes = new byte[len];
                dis.readFully(inBytes);
                mergeMeshBundle(new String(inBytes, StandardCharsets.UTF_8));
                byte[] outBytes = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
                dos.writeInt(outBytes.length);
                dos.write(outBytes);
                dos.flush();
            } else if (cmd == 2) {
                String folder = dis.readUTF().replaceAll("[^a-zA-Z0-9_-]", "");
                String name = new File(dis.readUTF()).getName();
                File f = new File(new File(siteRoot, folder), name);
                if (f.exists() && f.isFile()) {
                    dos.writeLong(f.length());
                    try (InputStream fis = new BufferedInputStream(new FileInputStream(f))) {
                        byte[] buf = new byte[16384];
                        int n;
                        while ((n = fis.read(buf)) != -1) dos.write(buf, 0, n);
                    }
                } else {
                    dos.writeLong(-1L);
                }
                dos.flush();
            }
        } catch (Exception ignored) {}
    }

    private void emitMyBeacon(Random rng) {
        if (advertiser == null || !canUseBle()) return;
        int beaconId = 100000 + rng.nextInt(99999999);
        seenBeacons.add(beaconId);
        byte[] idBytes = nodeId.getBytes(StandardCharsets.UTF_8);
        if (idBytes.length < 6) return;

        ByteBuffer buf = ByteBuffer.allocate(19).order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 0x42)
           .put((byte) 0x4E)
           .putInt(beaconId)
           .put((byte) 7)
           .putInt(computeDbFingerprint())
           .putShort((short) myL2capPsm)
           .put(idBytes, 0, 6);

        AdvertiseSettings as = new AdvertiseSettings.Builder()
                .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                .setConnectable(true).build();
        AdvertiseData ad = new AdvertiseData.Builder().addManufacturerData(COMPANY_ID, buf.array()).build();
        try { advertiser.stopAdvertising(advCallback); } catch (Exception ignored) {}
        try { advertiser.startAdvertising(as, ad, advCallback); } catch (Exception ignored) {}
    }

    private void resumeScan() {
        if (scanner != null && activeScanCallback != null && canUseBle()) {
            try {
                ScanSettings ss = new ScanSettings.Builder().setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY).build();
                ScanFilter sf = new ScanFilter.Builder()
                        .setManufacturerData(COMPANY_ID, new byte[]{0x42, 0x4E}, new byte[]{(byte) 0xFF, (byte) 0xFF})
                        .build();
                scanner.startScan(Collections.singletonList(sf), ss, activeScanCallback);
            } catch (Exception ignored) {}
        }
    }

    private void triggerInstantSync() {
        if (syncingNow) return;
        new Thread(this::syncAllPeersNow).start();
    }

    private void syncAllPeersNow() {
        if (peers.isEmpty() || !canUseBle()) return;
        if (!syncLock.tryLock()) return;
        syncingNow = true;
        boolean anySuccess = false;
        try {
            Thread.sleep(60 + new Random().nextInt(240));
            for (PeerNode p : new ArrayList<>(peers.values())) {
                p.lastAttemptMs = System.currentTimeMillis();
                try {
                    syncStatus = "Syncing...";
                    byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);

                    String remoteJson = null;
                    boolean useL2cap = (Build.VERSION.SDK_INT >= 29 && p.l2capPsm > 0);
                    if (useL2cap) {
                        remoteJson = exchangeDbL2cap(p.device, p.l2capPsm, myBundle);
                    }
                    if (remoteJson == null) {
                        useL2cap = false;
                        byte[] resp = callPeerGatt(p.device, "POST", "/_mesh/sync", myBundle);
                        if (resp != null && resp.length > 0) {
                            remoteJson = new String(resp, StandardCharsets.UTF_8);
                        }
                    }

                    if (remoteJson != null && remoteJson.startsWith("{")) {
                        mergeMeshBundle(remoteJson);
                        int mergedHash = computeDbFingerprint();
                        p.lastSyncedHash = mergedHash;
                        p.stateHash = mergedHash;
                        anySuccess = true;

                        // Pass 1: Thumbnails & post images first
                        syncMissingKeyFiles(p, useL2cap, "videos", "thumbName", "media");
                        syncMissingKeyFiles(p, useL2cap, "posts", "imageName", "social");

                        // Pass 2: Full video files & shared vault files
                        syncMissingKeyFiles(p, useL2cap, "videos", "fileName", "media");
                        syncMissingKeyFiles(p, useL2cap, "files", "fileName", "vault");
                    }
                } catch (Exception ignored) {}
            }
            emitMyBeacon(new Random());
            if (anySuccess) {
                syncStatus = "Synced";
                updateNotification("Mesh database & media synced");
            } else {
                syncStatus = "Mesh Live";
            }
        } catch (Exception ignored) {
            syncStatus = "Mesh Live";
        } finally {
            syncingNow = false;
            syncLock.unlock();
        }
    }

    private String exchangeDbL2cap(BluetoothDevice dev, int psm, byte[] myBundle) {
        if (Build.VERSION.SDK_INT < 29 || psm <= 0) return null;
        try (BluetoothSocket sock = dev.createInsecureL2capChannel(psm)) {
            sock.connect();
            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()));
            DataInputStream dis = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
            dos.writeByte(1);
            dos.writeInt(myBundle.length);
            dos.write(myBundle);
            dos.flush();

            int respLen = dis.readInt();
            if (respLen <= 0 || respLen > 10_000_000) return null;
            byte[] resp = new byte[respLen];
            dis.readFully(resp);
            return new String(resp, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return null;
        }
    }

    private void syncMissingKeyFiles(PeerNode p, boolean useL2cap, String col, String keyField, String folder) {
        List<String> objs = extractJsonObjects(readDbRaw(col));
        File dir = new File(siteRoot, folder);
        dir.mkdirs();
        for (String o : objs) {
            boolean deleted = o.contains("\"deleted\":true");
            String fn = extractJsonString(o, keyField);
            if (fn.isEmpty()) continue;
            String safeName = new File(fn).getName();
            File localFile = new File(dir, safeName);
            if (deleted) {
                if (localFile.exists()) localFile.delete();
                continue;
            }
            if (!localFile.exists() || localFile.length() == 0) {
                syncStatus = (folder.equals("media") && keyField.equals("fileName")) ? "Syncing video..." : "Syncing files...";
                if (useL2cap && Build.VERSION.SDK_INT >= 29 && p.l2capPsm > 0) {
                    downloadFileL2cap(p.device, p.l2capPsm, folder, safeName, localFile);
                } else {
                    byte[] data = callPeerGatt(p.device, "GET", "/_mesh/file?folder=" + folder + "&name=" + Uri.encode(safeName), new byte[0]);
                    if (data != null && data.length > 0) {
                        File tmp = new File(dir, safeName + ".part");
                        try (FileOutputStream fos = new FileOutputStream(tmp)) { fos.write(data); }
                        catch (Exception ignored) {}
                        if (tmp.length() == data.length) {
                            if (localFile.exists()) localFile.delete();
                            tmp.renameTo(localFile);
                        } else {
                            tmp.delete();
                        }
                    }
                }
            }
        }
    }

    private void downloadFileL2cap(BluetoothDevice dev, int psm, String folder, String name, File dest) {
        if (Build.VERSION.SDK_INT < 29 || psm <= 0) return;
        File tmp = new File(dest.getParentFile(), name + ".part");
        try (BluetoothSocket sock = dev.createInsecureL2capChannel(psm)) {
            sock.connect();
            DataOutputStream dos = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()));
            DataInputStream dis = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
            dos.writeByte(2);
            dos.writeUTF(folder);
            dos.writeUTF(name);
            dos.flush();

            long totalLen = dis.readLong();
            if (totalLen <= 0 || totalLen > 250_000_000L) return;
            try (OutputStream fos = new BufferedOutputStream(new FileOutputStream(tmp))) {
                byte[] buf = new byte[16384];
                long remaining = totalLen;
                while (remaining > 0) {
                    int r = dis.read(buf, 0, (int) Math.min(buf.length, remaining));
                    if (r <= 0) break;
                    fos.write(buf, 0, r);
                    remaining -= r;
                }
            }
            if (tmp.length() == totalLen) {
                if (dest.exists()) dest.delete();
                tmp.renameTo(dest);
            } else {
                tmp.delete();
            }
        } catch (Exception e) {
            if (tmp.exists()) tmp.delete();
        }
    }

    private boolean hasMissingLocalAssets() {
        return hasMissingInCol("videos", "thumbName", "media")
            || hasMissingInCol("posts", "imageName", "social")
            || hasMissingInCol("videos", "fileName", "media")
            || hasMissingInCol("files", "fileName", "vault");
    }

    private boolean hasMissingInCol(String col, String keyField, String folder) {
        File dir = new File(siteRoot, folder);
        for (String o : extractJsonObjects(readDbRaw(col))) {
            if (o.contains("\"deleted\":true")) continue;
            String fn = extractJsonString(o, keyField);
            if (!fn.isEmpty()) {
                File f = new File(dir, new File(fn).getName());
                if (!f.exists() || f.length() == 0) return true;
            }
        }
        return false;
    }

    // --- BLE GATT Fallback Engine ---
    private synchronized void handleGattRequest(BluetoothDevice caller, int reqId, byte[] raw) {
        if (gattServer == null || respChar == null || !canUseBle()) return;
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
            respChar.setValue(pkt.array());
            try {
                boolean queued = gattServer.notifyCharacteristicChanged(caller, respChar, false);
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
            if (f.exists() && f.isFile()) {
                try { return readBytes(new FileInputStream(f)); } catch (Exception ignored) {}
            }
            return new byte[0];
        }
        return new byte[0];
    }

    private void onGattPacket(BluetoothGatt g, int reqId, int[] expected, Map<Integer, byte[]> parts, CompletableFuture<byte[]> future, byte[] v) {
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
                        g.requestConnectionPriority(BluetoothGatt.CONNECTION_PRIORITY_HIGH);
                        g.requestMtu(512);
                    } else {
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
                    if (!future.isDone()) future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                try {
                    g.setCharacteristicNotification(cResp, true);
                    BluetoothGattDescriptor d = cResp.getDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
                    d.setValue(BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE);
                    g.writeDescriptor(d);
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
                        cReq.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT);
                        byte[] hdr = (method + "\n" + path + "\n").getBytes(StandardCharsets.UTF_8);
                        byte[] full = new byte[hdr.length + body.length];
                        System.arraycopy(hdr, 0, full, 0, hdr.length);
                        System.arraycopy(body, 0, full, hdr.length, body.length);

                        int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                        for (int i = 0; i < tot; i++) {
                            int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                            ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                            pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                            cReq.setValue(pkt.array());
                            writeAck.drainPermits();
                            if (!g.writeCharacteristic(cReq)) break;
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
            return future.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (gatt != null) {
                try { gatt.disconnect(); gatt.close(); } catch (SecurityException ignored) {}
            }
            return new byte[0];
        }
    }

    // --- Shared Mesh CRDT Database Engine ---
    private List<String> extractJsonObjects(String arrJson) {
        List<String> list = new ArrayList<>();
        if (arrJson == null) return list;
        int depth = 0, start = -1;
        boolean inStr = false;
        for (int i = 0; i < arrJson.length(); i++) {
            char c = arrJson.charAt(i);
            if (c == '"' && (i == 0 || arrJson.charAt(i - 1) != '\\')) inStr = !inStr;
            if (inStr) continue;
            if (c == '{') { if (depth == 0) start = i; depth++; }
            else if (c == '}') {
                depth--;
                if (depth == 0 && start >= 0) { list.add(arrJson.substring(start, i + 1)); start = -1; }
            }
        }
        return list;
    }

    private String extractJsonString(String obj, String key) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*\"((?:\\\\.|[^\"])*)\"").matcher(obj);
        return m.find() ? m.group(1) : "";
    }

    private long extractJsonLong(String obj, String key) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*(\\d+)").matcher(obj);
        if (m.find()) {
            try { return Long.parseLong(m.group(1)); } catch (Exception ignored) {}
        }
        return 0L;
    }

    private String extractTopLevelArray(String bundle, String key) {
        int idx = bundle.indexOf("\"" + key + "\"");
        if (idx < 0) return "[]";
        int br = bundle.indexOf('[', idx);
        if (br < 0) return "[]";
        int depth = 0;
        boolean inStr = false;
        for (int i = br; i < bundle.length(); i++) {
            char c = bundle.charAt(i);
            if (c == '"' && (i == 0 || bundle.charAt(i - 1) != '\\')) inStr = !inStr;
            if (inStr) continue;
            if (c == '[') depth++;
            else if (c == ']') { depth--; if (depth == 0) return bundle.substring(br, i + 1); }
        }
        return "[]";
    }

    private String mergeCollectionJson(String localJson, String incJson, String keyField) {
        List<String> loc = extractJsonObjects(localJson);
        List<String> inc = extractJsonObjects(incJson);
        Map<String, String> map = new LinkedHashMap<>();
        for (String o : loc) {
            String k = extractJsonString(o, keyField);
            if (k.isEmpty()) k = String.valueOf(o.hashCode());
            map.put(k, o);
        }
        for (String o : inc) {
            String k = extractJsonString(o, keyField);
            if (k.isEmpty()) k = String.valueOf(o.hashCode());
            if (!map.containsKey(k)) {
                map.put(k, o);
            } else if (extractJsonLong(o, "updatedAt") >= extractJsonLong(map.get(k), "updatedAt")) {
                map.put(k, o);
            }
        }
        return "[" + String.join(",", map.values()) + "]";
    }

    private synchronized String readDbRaw(String col) {
        File db = new File(new File(siteRoot, "_db"), col + ".json");
        if (!db.exists()) return "[]";
        try {
            String s = new String(readBytes(new FileInputStream(db)), StandardCharsets.UTF_8).trim();
            return s.startsWith("[") ? s : "[]";
        } catch (Exception e) { return "[]"; }
    }

    private synchronized void writeDbRaw(String col, String json) {
        File db = new File(new File(siteRoot, "_db"), col + ".json");
        try (FileOutputStream fos = new FileOutputStream(db)) {
            fos.write(json.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private String buildMeshBundle() {
        return "{\"users\":" + readDbRaw("users")
             + ",\"posts\":" + readDbRaw("posts")
             + ",\"videos\":" + readDbRaw("videos")
             + ",\"files\":" + readDbRaw("files")
             + ",\"tools\":" + readDbRaw("tools")
             + ",\"bulletins\":" + readDbRaw("bulletins") + "}";
    }

    private void mergeMeshBundle(String bundle) {
        if (bundle == null || !bundle.startsWith("{")) return;
        writeDbRaw("users", mergeCollectionJson(readDbRaw("users"), extractTopLevelArray(bundle, "users"), "u"));
        writeDbRaw("posts", mergeCollectionJson(readDbRaw("posts"), extractTopLevelArray(bundle, "posts"), "id"));
        writeDbRaw("videos", mergeCollectionJson(readDbRaw("videos"), extractTopLevelArray(bundle, "videos"), "id"));
        writeDbRaw("files", mergeCollectionJson(readDbRaw("files"), extractTopLevelArray(bundle, "files"), "id"));
        writeDbRaw("tools", mergeCollectionJson(readDbRaw("tools"), extractTopLevelArray(bundle, "tools"), "id"));
        writeDbRaw("bulletins", mergeCollectionJson(readDbRaw("bulletins"), extractTopLevelArray(bundle, "bulletins"), "id"));
    }

    private synchronized byte[] execLocal(String method, String rawPath, byte[] body, String[] mimeOut) {
        try {
            String path = Uri.decode(rawPath);
            String query = "";
            int q = path.indexOf('?');
            if (q >= 0) { query = path.substring(q + 1); path = path.substring(0, q); }
            String rel = path.replaceFirst("^/+", "");
            if (rel.isEmpty()) rel = "index.html";

            if (rel.equals("api/status")) {
                mimeOut[0] = "application/json";
                return ("{\"bleActive\":" + meshRunning + ",\"syncing\":" + syncingNow + ",\"status\":\"" + esc(syncStatus) + "\"}").getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("api/ready")) {
                mimeOut[0] = "application/json";
                String folder = "media", name = "";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                }
                File f = new File(new File(siteRoot, folder), name);
                boolean ok = !name.isEmpty() && f.exists() && f.isFile() && f.length() > 0;
                return ("{\"ready\":" + ok + "}").getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("api/sync") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                emitMyBeacon(new Random());
                triggerInstantSync();
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            if (rel.startsWith("_bluedb/")) {
                mimeOut[0] = "application/json";
                String col = rel.substring(8).replaceAll("[^a-zA-Z0-9_-]", "");
                if (col.isEmpty()) col = "default";
                if ("POST".equals(method)) {
                    String payload = new String(body, StandardCharsets.UTF_8).trim();
                    String keyField = col.equals("users") ? "u" : "id";
                    if (payload.startsWith("[")) writeDbRaw(col, mergeCollectionJson(readDbRaw(col), payload, keyField));
                    else if (payload.startsWith("{")) writeDbRaw(col, mergeCollectionJson(readDbRaw(col), "[" + payload + "]", keyField));
                    emitMyBeacon(new Random());
                    triggerInstantSync();
                    return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                }
                return readDbRaw(col).getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_delete_file") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String raw = new String(body, StandardCharsets.UTF_8).trim();
                String[] parts = raw.split("\\|", 2);
                String folder = parts.length == 2 ? parts[0].replaceAll("[^a-zA-Z0-9_-]", "") : "media";
                String fname = new File(parts.length == 2 ? parts[1] : parts[0]).getName();
                File f = new File(new File(siteRoot, folder), fname);
                if (f.exists()) f.delete();
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_upload") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String name = "item_" + System.currentTimeMillis() + ".bin", folder = "media";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                }
                File dir = new File(siteRoot, folder);
                dir.mkdirs();
                try (FileOutputStream fos = new FileOutputStream(new File(dir, name))) { fos.write(body); }
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            File target = new File(siteRoot, rel.replace("..", ""));
            if (target.exists() && target.isFile()) {
                mimeOut[0] = rel.endsWith(".mp4") ? "video/mp4"
                           : rel.endsWith(".webm") ? "video/webm"
                           : rel.endsWith(".png") ? "image/png"
                           : (rel.endsWith(".jpg") || rel.endsWith(".jpeg")) ? "image/jpeg"
                           : rel.endsWith(".pdf") ? "application/pdf"
                           : rel.endsWith(".json") ? "application/json"
                           : "text/html; charset=utf-8";
                return readBytes(new FileInputStream(target));
            }
        } catch (Exception ignored) {}
        mimeOut[0] = "text/html; charset=utf-8";
        return "<h2>Not found</h2>".getBytes(StandardCharsets.UTF_8);
    }

    private void startLocalHttpServer() {
        if (httpRunning) return;
        httpRunning = true;
        new Thread(() -> {
            try (ServerSocket ss = new ServerSocket(8848, 50, InetAddress.getByName("127.0.0.1"))) {
                while (httpRunning) {
                    Socket s = ss.accept();
                    new Thread(() -> handleHttpSocket(s)).start();
                }
            } catch (Exception ignored) {}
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
            String method = reqLine[0], url = reqLine[1];
            String rangeHdr = null;
            for (String h : lines) {
                String low = h.toLowerCase();
                if (low.startsWith("content-length:")) cLen = Integer.parseInt(h.split(":")[1].trim());
                if (low.startsWith("range:")) rangeHdr = h.substring(6).trim();
            }
            byte[] body = new byte[cLen];
            int read = 0;
            while (read < cLen) {
                int r = in.read(body, read, cLen - read);
                if (r <= 0) break;
                read += r;
            }

            String[] mime = new String[]{"text/html; charset=utf-8"};
            byte[] resp = execLocal(method, url, body, mime);

            if (rangeHdr != null && rangeHdr.startsWith("bytes=") && resp.length > 0) {
                String[] parts = rangeHdr.substring(6).split("-");
                int start = Integer.parseInt(parts[0]);
                int end = (parts.length > 1 && !parts[1].isEmpty()) ? Integer.parseInt(parts[1]) : resp.length - 1;
                if (end >= resp.length) end = resp.length - 1;
                int len = Math.max(0, end - start + 1);
                String httpHdr = "HTTP/1.1 206 Partial Content\r\n" +
                        "Content-Type: " + mime[0] + "\r\n" +
                        "Accept-Ranges: bytes\r\n" +
                        "Content-Range: bytes " + start + "-" + end + "/" + resp.length + "\r\n" +
                        "Content-Length: " + len + "\r\nConnection: close\r\n\r\n";
                out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                out.write(resp, start, len);
            } else {
                String httpHdr = "HTTP/1.1 200 OK\r\n" +
                        "Content-Type: " + mime[0] + "\r\n" +
                        "Accept-Ranges: bytes\r\n" +
                        "Content-Length: " + resp.length + "\r\nConnection: close\r\n\r\n";
                out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
                out.write(resp);
            }
        } catch (Exception ignored) {}
    }

    private void ensureDefaultSites() {
        String sharedCss =
            "*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}" +
            "body{margin:0;min-height:100dvh;font-family:system-ui,-apple-system,sans-serif;background:radial-gradient(circle at 12% 0%,#142342 0%,#070b14 50%,#05080f 100%);color:#edf2f7;padding:0 14px 36px;user-select:none}" +
            ".hdr{position:sticky;top:0;z-index:50;display:flex;justify-content:space-between;align-items:center;gap:6px;padding:11px 0;background:rgba(5,8,15,0.85);backdrop-filter:blur(14px);border-bottom:1px solid rgba(255,255,255,0.06);margin-bottom:12px}" +
            ".tabs{display:flex;gap:6px;overflow-x:auto;scrollbar-width:none}" +
            ".tabs::-webkit-scrollbar{display:none}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;gap:5px;padding:8px 13px;border-radius:999px;background:rgba(56,139,253,0.12);border:1px solid rgba(88,166,255,0.34);color:#79c0ff;font-weight:700;font-size:12px;text-decoration:none;white-space:nowrap;box-shadow:inset 0 1px 0 rgba(255,255,255,0.1);transition:transform .12s ease}" +
            ".pill:active{transform:scale(0.95)}" +
            ".pill.active-r{background:linear-gradient(135deg,#ff5f56,#e03e36);border-color:#ff7b72;color:#fff;box-shadow:0 4px 16px rgba(248,81,73,0.38)}" +
            ".pill.active-g{background:linear-gradient(135deg,#3fb950,#2ea043);border-color:#56d364;color:#05080f;box-shadow:0 4px 16px rgba(63,185,80,0.35)}" +
            ".pill.active-b{background:linear-gradient(135deg,#58a6ff,#388bfd);border-color:#79c0ff;color:#05080f;box-shadow:0 4px 16px rgba(88,166,255,0.35)}" +
            ".pill.active-p{background:linear-gradient(135deg,#d2a8ff,#a371f7);border-color:#e2c5ff;color:#05080f;box-shadow:0 4px 16px rgba(210,168,255,0.35)}" +
            ".pill.g{background:rgba(63,185,80,0.15);border-color:rgba(63,185,80,0.45);color:#56d364}" +
            ".pill.r{background:rgba(248,81,73,0.15);border-color:rgba(248,81,73,0.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,0.15);border-color:rgba(210,168,255,0.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#05080f;border-color:#56d364}" +
            ".sync-pill{display:inline-flex;align-items:center;gap:6px;font-size:11px;font-weight:700;padding:6px 11px;border-radius:999px;background:rgba(63,185,80,0.14);border:1px solid rgba(63,185,80,0.4);color:#56d364;white-space:nowrap}" +
            ".dot{width:7px;height:7px;border-radius:999px;background:currentColor}" +
            ".card{background:rgba(17,24,39,0.78);backdrop-filter:blur(12px);border:1px solid rgba(255,255,255,0.09);border-radius:24px;padding:16px;margin-top:12px;box-shadow:0 12px 30px rgba(0,0,0,0.45),inset 0 1px 0 rgba(255,255,255,0.06)}" +
            "input,textarea,select{width:100%;background:#090e19;border:1px solid #28344b;color:#f0f6fc;padding:11px 14px;border-radius:16px;margin:6px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff;box-shadow:0 0 0 3px rgba(88,166,255,0.15)}" +
            ".toast{position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:#131c2e;border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;font-weight:600;z-index:999;display:none;box-shadow:0 10px 28px rgba(0,0,0,0.7)}";

        String navHtml =
            "<div class='hdr'>" +
            "<div class='tabs'>" +
            "<a id='t_tube' class='pill' href='index.html'>BlueTube</a>" +
            "<a id='t_gram' class='pill' href='social.html'>BlueGram</a>" +
            "<a id='t_vault' class='pill' href='vault.html'>Files & Info</a>" +
            "<a id='t_tools' class='pill' href='tools.html'>Tools</a>" +
            "</div>" +
            "<div style='display:flex;align-items:center;gap:6px'>" +
            "<a id='usrBadge' class='pill' style='padding:6px 10px;font-size:11px' href='social.html'>@guest</a>" +
            "<div id='syncBadge' class='sync-pill' onclick=\"fetch('/api/sync',{method:'POST'}).then(()=>{toast('Syncing mesh...');})\"><span class='dot'></span><span id='syncTxt'>Mesh Live</span></div>" +
            "</div></div>";

        String statusJs =
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2300);}" +
            "function refreshUsr(){const u=localStorage.getItem('bg_u');const ub=document.getElementById('usrBadge');if(ub)ub.textContent=u?('@'+u):'Sign In';}" +
            "async function pollStatus(){refreshUsr();try{const s=await(await fetch('/api/status')).json();const b=document.getElementById('syncBadge');document.getElementById('syncTxt').textContent=s.status;const col=s.syncing?'#f0883e':(s.bleActive?'#56d364':'#ff7b72');b.style.color=col;b.style.borderColor=col;}catch(e){}}" +
            "setInterval(pollStatus,1200);pollStatus();";

        // 1. BlueTube (index.html) - Proportional 16:9 Cinema Stage & Retro CRT Capsule Grid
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
            "<input type='file' id='vf' accept='video/mp4,video/webm'>" +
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
            "let cu=localStorage.getItem('bg_u')||'guest',vids=[],readyMap={},eid='',lastJson='',spds=[1,1.5,2],si=0;" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'VHS';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function fmtDur(s){if(!s||isNaN(s))return '';const m=Math.floor(s/60),sec=Math.floor(s%60);return m+':'+(sec<10?'0':'')+sec;}" +
            "function cycleSpd(){si=(si+1)%spds.length;pl.playbackRate=spds[si];spdBtn.textContent=spds[si]+'x';}" +
            "function captureMeta(file){return new Promise(res=>{try{const v=document.createElement('video');v.muted=true;v.playsInline=true;v.src=URL.createObjectURL(file);v.onloadeddata=()=>{v.currentTime=Math.min(0.6,(v.duration||1)/3);};v.onseeked=()=>{const dur=fmtDur(v.duration);const c=document.createElement('canvas');c.width=480;c.height=270;c.getContext('2d').drawImage(v,0,0,480,270);c.toBlob(blob=>{URL.revokeObjectURL(v.src);res({blob,dur});},'image/jpeg',0.72);};v.onerror=()=>res({blob:null,dur:''});setTimeout(()=>res({blob:null,dur:''}),4000);}catch(e){res({blob:null,dur:''});}});}" +
            "async function up(){cu=localStorage.getItem('bg_u')||'guest';const f=vf.files[0];if(!f){toast('Select a video file first');return;}st.textContent='Publishing...';const ts=Date.now();const meta=await captureMeta(f);let thumbName='';if(meta.blob){thumbName='th_'+ts+'.jpg';await fetch('_upload?folder=media&name='+encodeURIComponent(thumbName),{method:'POST',body:meta.blob});}const fn=ts+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');await fetch('_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify({id:'v_'+ts+'_'+Math.floor(Math.random()*9999),fileName:fn,thumbName:thumbName,owner:cu,title:vt.value.trim()||f.name,description:vd.value.trim()||'Shared on BlueTube',duration:meta.dur,sizeBytes:f.size,deleted:false,updatedAt:Date.now()})});vt.value='';vd.value='';vf.value='';st.textContent='';upBox.style.display='none';toast('Published to BlueTube');ld();}" +
            "async function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;const chk=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();if(!chk.ready){toast('Video is still syncing from mesh...');return;}th.style.display='block';pl.src='/media/'+encodeURIComponent(v.fileName);pl.playbackRate=spds[si];pl.play();nt.textContent=v.title;nm.textContent='@'+v.owner+(v.duration?' \u2022 '+v.duration:'')+' \u2022 '+fmtSz(v.sizeBytes);nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;v.deleted=true;v.updatedAt=Date.now();await fetch('_delete_file',{method:'POST',body:'media|'+v.fileName});if(v.thumbName)await fetch('_delete_file',{method:'POST',body:'media|'+v.thumbName});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video deleted');ld();}" +
            "function renderVids(){cu=localStorage.getItem('bg_u')||'guest';const q=(vSearch.value||'').toLowerCase().trim();const list=vids.slice().reverse().filter(v=>!v.deleted&&(!q||(v.title+v.description+v.owner).toLowerCase().includes(q)));vl.innerHTML=list.map(v=>{const ok=readyMap[v.fileName];return `<div class='cap'><div><div class='scr' style=\"${v.thumbName?`background-image:url('/media/${encodeURIComponent(v.thumbName)}')`:'background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)'}\" onclick=\"playV('${v.id}')\"><div class='crt'></div><div style='display:flex;justify-content:space-between'><span class='bdg'>BLUETUBE</span><span class='bdg'>${v.duration?v.duration+' \u2022 ':''}${fmtSz(v.sizeBytes)}</span></div><div class='orb'>\u25B6</div><div style='display:flex;justify-content:space-between'><span class='bdg'>@${esc(v.owner)}</span><span class='bdg' style='color:${ok?'#56d364':'#f0883e'}'>${ok?'PLAY READY':'SYNCING...'}</span></div></div><div class='vtitle' onclick=\"playV('${v.id}')\">${esc(v.title)}</div><div class='vdesc'>${esc(v.description)}</div></div>${v.owner===cu?`<div style='margin-top:10px;display:flex;gap:8px'><div class='pill' style='padding:6px 14px;font-size:11px' onclick=\"openEd('${v.id}')\">Edit</div><div class='pill r' style='padding:6px 14px;font-size:11px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e;grid-column:1/-1\">No videos yet. Tap + Upload Video to publish!</div>';}" +
            "async function ld(){const raw=await(await fetch('_bluedb/videos')).text();vids=JSON.parse(raw);let changed=(raw!==lastJson);lastJson=raw;for(const v of vids){if(!v.deleted&&!readyMap[v.fileName]){const r=await(await fetch('/api/ready?folder=media&name='+encodeURIComponent(v.fileName))).json();if(r.ready){readyMap[v.fileName]=true;changed=true;}}}if(changed)renderVids();}" +
            "setInterval(ld,1200);ld();</script></body></html>";

        // 2. BlueGram Social (social.html) - Cross-Device Accounts & Binary Photo Posts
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
            "let cu=localStorage.getItem('bg_u')||'',users=[],posts=[],lastSnap='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function logout(){cu='';localStorage.removeItem('bg_u');refreshUsr();renderProf();renderFeed();toast('Signed out');}" +
            "function compressImgBlob(file){return new Promise(res=>{if(!file){res(null);return;}const r=new FileReader();r.onload=e=>{const im=new Image();im.onload=()=>{const c=document.createElement('canvas');const max=720;const sc=Math.min(1,max/Math.max(im.width,im.height));c.width=im.width*sc;c.height=im.height*sc;c.getContext('2d').drawImage(im,0,0,c.width,c.height);c.toBlob(b=>res(b),'image/jpeg',0.72);};im.onerror=()=>res(null);im.src=e.target.result;};r.readAsDataURL(file);});}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();if(!uv||!pv){toast('Enter username & passcode');return;}users=await(await fetch('_bluedb/users')).json();const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}if(!f)await fetch('_bluedb/users',{method:'POST',body:JSON.stringify({u:uv,p:pv,displayName:uv,badge:'Member',bio:'BlueNet Member',color:'#3fb950',updatedAt:Date.now()})});cu=uv;localStorage.setItem('bg_u',cu);refreshUsr();lastSnap='';toast('Signed in as @'+cu);loadAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';lastSnap='';toast('Profile saved');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Member',bio:'',color:'#3fb950'};pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Member';pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}if(!pt.value.trim()&&!pimg.files[0])return;const ts=Date.now();let imageName='';if(pimg.files[0]){const blob=await compressImgBlob(pimg.files[0]);if(blob){imageName='img_'+ts+'.jpg';await fetch('_upload?folder=social&name='+encodeURIComponent(imageName),{method:'POST',body:blob});}}await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify({id:'p_'+ts+'_'+Math.floor(Math.random()*9999),author:cu,text:pt.value.trim(),imageName:imageName,time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),likes:[],comments:[],deleted:false,updatedAt:Date.now()})});pt.value='';pimg.value='';imgLbl.textContent='';lastSnap='';toast('Published');loadAll();}" +
            "async function likeP(id){if(!cu){toast('Sign in to like');return;}const p=posts.find(x=>x.id===id);if(!p)return;p.likes=p.likes||[];const i=p.likes.indexOf(cu);i>=0?p.likes.splice(i,1):p.likes.push(cu);p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;const p=posts.find(x=>x.id===id);p.comments=p.comments||[];p.comments.push({cid:'c_'+Date.now(),author:cu,text:inp.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});p.updatedAt=Date.now();inp.value='';await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;p.comments=p.comments.filter(c=>!(c.cid===cid&&c.author===cu));p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;p.deleted=true;p.updatedAt=Date.now();if(p.imageName)await fetch('_delete_file',{method:'POST',body:'social|'+p.imageName});await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};const lk=(p.likes||[]).includes(cu);return `<div class='card'><div style='display:flex;align-items:center'><div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div><div><b>${esc(um.displayName||p.author)}</b> ${um.badge?`<span style='font-size:10px;padding:2px 8px;border-radius:999px;background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:''}<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div>${p.text?`<p style='margin:10px 0;font-size:15px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(p.text)}</p>`:''}${p.imageName?`<img class='pimg' src='/social/${encodeURIComponent(p.imageName)}' onerror=\"this.style.display='none'\">`:''}<div style='display:flex;gap:8px;margin-top:10px'><div class='pill ${lk?'liked':''}' onclick=\"likeP('${p.id}')\">\u2665 ${(p.likes||[]).length}</div>${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>${(p.comments||[]).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\u2715</span>`:''}</div>`).join('')}<div style='display:flex;gap:6px;margin-top:8px'><input id='ci_${p.id}' style='margin:0' placeholder='Write a comment...' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\"><div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts yet. Share the first post!</div>';}" +
            "async function loadAll(){const uRaw=await(await fetch('_bluedb/users')).text();const pRaw=await(await fetch('_bluedb/posts')).text();if(uRaw+pRaw===lastSnap)return;lastSnap=uRaw+pRaw;users=JSON.parse(uRaw);posts=JSON.parse(pRaw);renderProf();renderFeed();}" +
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
            "let cu=localStorage.getItem('bg_u')||'guest',items=[],lastV='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'NOTE';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function extTag(n){if(!n||!n.includes('.'))return 'INFO';return n.split('.').pop().toUpperCase().slice(0,5);}" +
            "async function shareItem(){cu=localStorage.getItem('bg_u')||'guest';const f=ff.files[0];if(!f&&!ft.value.trim()&&!fn.value.trim()){toast('Add a file or info note');return;}vst.textContent='Publishing...';let stored='',orig='',mime='',sz=0;if(f){stored=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');orig=f.name;mime=f.type||'application/octet-stream';sz=f.size;await fetch('_upload?folder=vault&name='+encodeURIComponent(stored),{method:'POST',body:f});}await fetch('_bluedb/files',{method:'POST',body:JSON.stringify({id:'f_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:stored,displayName:orig,mimeType:mime,sizeBytes:sz,title:ft.value.trim()||orig||'Shared Info',note:fn.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});ft.value='';fn.value='';ff.value='';vst.textContent='';toast('Published to all devices');ldV();}" +
            "function saveDl(id){const x=items.find(i=>i.id===id);if(!x||!x.fileName)return;if(window.BlueBridge){toast(BlueBridge.saveToDownloads('vault',x.fileName,x.displayName||x.fileName,x.mimeType));}else{window.open('/vault/'+encodeURIComponent(x.fileName));}}" +
            "async function delF(id){const x=items.find(i=>i.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();if(x.fileName)await fetch('_delete_file',{method:'POST',body:'vault|'+x.fileName});await fetch('_bluedb/files',{method:'POST',body:JSON.stringify(x)});toast('Deleted');ldV();}" +
            "function renderVault(){cu=localStorage.getItem('bg_u')||'guest';const q=(fSearch.value||'').toLowerCase().trim();const list=items.slice().reverse().filter(x=>!x.deleted&&(!q||(x.title+x.note+x.displayName+x.owner).toLowerCase().includes(q)));fl.innerHTML=list.map(x=>`<div class='card'><div style='display:flex;justify-content:space-between;align-items:center;gap:8px'><b style='font-size:15px'>${esc(x.title)}</b><span style='font-size:11px;font-weight:700;padding:3px 10px;border-radius:999px;background:rgba(88,166,255,.15);color:#79c0ff;font-family:monospace'>${extTag(x.displayName)} &bull; ${fmtSz(x.sizeBytes)}</span></div><div style='color:#8b949e;font-size:12px;margin-top:3px'>Shared by @${esc(x.owner)}</div>${x.note?`<p style='margin:10px 0;font-size:14px;line-height:1.48;user-select:text;white-space:pre-wrap'>${esc(x.note)}</p>`:''}<div style='display:flex;gap:8px;margin-top:10px;flex-wrap:wrap'>${x.fileName?`<div class='pill g' onclick=\"saveDl('${x.id}')\">Save File (${esc(x.displayName||x.fileName)})</div>`:''}${x.owner===cu?`<div class='pill r' onclick=\"delF('${x.id}')\">Delete</div>`:''}</div></div>`).join('')||'<div class=\"card\" style=\"color:#8b949e\">No files or info shared yet.</div>';}" +
            "async function ldV(){const raw=await(await fetch('_bluedb/files')).text();if(raw===lastV)return;lastV=raw;items=JSON.parse(raw);renderVault();}" +
            "setInterval(ldV,1200);ldV();</script></body></html>";

        // 4. BlueTools - Shared Utilities & Mini-App Studio (tools.html)
        String toolsHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "textarea.code{font-family:monospace;font-size:12px}iframe{width:100%;height:340px;border:1px solid rgba(255,255,255,.12);border-radius:18px;background:#05080f;margin-top:10px}</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Live Mesh Bulletin</h3>" +
            "<div style='display:flex;gap:8px'><input id='bm' style='margin:0' placeholder='Broadcast live message to everyone...' onkeydown=\"if(event.key==='Enter')sendB()\"><div class='pill p' onclick='sendB()'>Post</div></div>" +
            "<div id='bl' style='margin-top:8px;max-height:170px;overflow-y:auto;font-size:13px;user-select:text'></div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Offline Unit & Storage Calculator</h3>" +
            "<div style='display:flex;gap:8px'><input id='cv' type='number' style='margin:0' placeholder='Enter value' oninput='calc()'><select id='cuSel' style='margin:0' onchange='calc()'><option value='mb_kb'>MB to KB</option><option value='gb_mb'>GB to MB</option><option value='km_mi'>KM to Miles</option><option value='c_f'>Celsius to Fahrenheit</option></select></div>" +
            "<div id='cr' style='margin-top:8px;color:#56d364;font-weight:700;font-size:14px'>Result: —</div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 6px;font-size:16px'>Offline Text & Base64 Encoder</h3>" +
            "<textarea id='encIn' rows='2' placeholder='Enter text to encode/decode...' oninput='runEnc()'></textarea>" +
            "<div style='display:flex;gap:6px;flex-wrap:wrap'><div class='pill' onclick=\"encMode='b64e';runEnc()\">Base64 Encode</div><div class='pill' onclick=\"encMode='b64d';runEnc()\">Base64 Decode</div><div class='pill' onclick=\"encMode='hex';runEnc()\">Hex</div></div>" +
            "<div id='encOut' style='margin-top:8px;padding:10px;border-radius:14px;background:#090e19;border:1px solid #28344b;font-family:monospace;font-size:12px;word-break:break-all;user-select:text;color:#a5d6ff'>Ready</div>" +
            "</div>" +
            "<div class='card'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' onclick=\"tb.style.display=tb.style.display==='none'?'block':'none'\">" +
            "<b style='font-size:14px'>+ Publish Custom Tool to All Phones</b><span class='pill p' style='padding:5px 12px;font-size:11px'>Build Tool</span></div>" +
            "<div id='tb' style='display:none;margin-top:10px'>" +
            "<input id='tn' placeholder='Tool Name (e.g. Offline Scratchpad)'>" +
            "<input id='td' placeholder='Short Description'>" +
            "<textarea id='tc' class='code' rows='7' placeholder='HTML/JS code...'><!DOCTYPE html><html><body style='background:#05080f;color:#fff;font-family:sans-serif;padding:14px'><h3>Offline Scratchpad</h3><textarea id='s' style='width:100%;height:190px;background:#0f1726;color:#fff;border:1px solid #30363d;border-radius:14px;padding:10px' oninput=\"localStorage.setItem('pad',this.value)\"></textarea><script>s.value=localStorage.getItem('pad')||'';</script></body></html></textarea>" +
            "<div class='pill p' style='margin-top:4px' onclick='pubTool()'>Sync Tool to Everyone</div>" +
            "</div></div>" +
            "<div id='tl'></div><div id='toast' class='toast'></div>" +
            "<script>t_tools.className='pill active-p';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',tools=[],lastB='',lastT='',encMode='b64e';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function calc(){const v=parseFloat(cv.value);if(isNaN(v)){cr.textContent='Result: —';return;}const m=cuSel.value;cr.textContent='Result: '+(m==='mb_kb'?(v*1024).toFixed(0)+' KB':m==='gb_mb'?(v*1024).toFixed(0)+' MB':m==='km_mi'?(v*0.621371).toFixed(2)+' mi':((v*9/5)+32).toFixed(1)+' °F');}" +
            "function runEnc(){const v=encIn.value;if(!v){encOut.textContent='Ready';return;}try{if(encMode==='b64e')encOut.textContent=btoa(unescape(encodeURIComponent(v)));else if(encMode==='b64d')encOut.textContent=decodeURIComponent(escape(atob(v.trim())));else encOut.textContent=Array.from(new TextEncoder().encode(v)).map(b=>b.toString(16).padStart(2,'0')).join(' ');}catch(e){encOut.textContent='Invalid input';}}" +
            "async function sendB(){cu=localStorage.getItem('bg_u')||'guest';if(!bm.value.trim())return;await fetch('_bluedb/bulletins',{method:'POST',body:JSON.stringify({id:'b_'+Date.now()+'_'+Math.floor(Math.random()*9999),author:cu,text:bm.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),updatedAt:Date.now()})});bm.value='';toast('Bulletin synced');ldT();}" +
            "async function pubTool(){cu=localStorage.getItem('bg_u')||'guest';if(!tn.value.trim()||!tc.value.trim()){toast('Enter name & code');return;}await fetch('_bluedb/tools',{method:'POST',body:JSON.stringify({id:'t_'+Date.now()+'_'+Math.floor(Math.random()*9999),name:tn.value.trim(),desc:td.value.trim()||'Shared Offline Tool',code:tc.value,owner:cu,deleted:false,updatedAt:Date.now()})});tn.value='';td.value='';tb.style.display='none';toast('Tool published to mesh');ldT();}" +
            "async function delTool(id){const x=tools.find(t=>t.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();await fetch('_bluedb/tools',{method:'POST',body:JSON.stringify(x)});toast('Tool removed');ldT();}" +
            "async function ldT(){cu=localStorage.getItem('bg_u')||'guest';const bRaw=await(await fetch('_bluedb/bulletins')).text();if(bRaw!==lastB){lastB=bRaw;const bs=JSON.parse(bRaw);bl.innerHTML=bs.slice().reverse().map(x=>`<div style='padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06)'><b>@${esc(x.author)}</b> <small style='color:#8b949e'>${esc(x.time)}</small>: ${esc(x.text)}</div>`).join('')||'<div style=\"color:#8b949e\">No bulletins yet.</div>';}" +
            "const tRaw=await(await fetch('_bluedb/tools')).text();if(tRaw!==lastT){lastT=tRaw;tools=JSON.parse(tRaw);tl.innerHTML=tools.slice().reverse().filter(x=>!x.deleted).map(x=>`<div class='card'><div style='display:flex;justify-content:space-between;align-items:center'><div><b>${esc(x.name)}</b><div style='color:#8b949e;font-size:12px'>${esc(x.desc)} &bull; by @${esc(x.owner)}</div></div>${x.owner===cu?`<div class='pill r' style='padding:5px 12px;font-size:11px' onclick=\"delTool('${x.id}')\">Delete</div>`:''}</div><iframe sandbox='allow-scripts' srcdoc=\"${esc(x.code)}\"></iframe></div>`).join('');}}" +
            "setInterval(ldT,1200);ldT();</script></body></html>";

        writeTextFile(new File(siteRoot, "index.html"), tubeHtml);
        writeTextFile(new File(siteRoot, "social.html"), socialHtml);
        writeTextFile(new File(siteRoot, "vault.html"), vaultHtml);
        writeTextFile(new File(siteRoot, "tools.html"), toolsHtml);
    }

    private static void writeTextFile(File f, String content) {
        try (FileOutputStream fos = new FileOutputStream(f)) {
            fos.write(content.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private static byte[] readBytes(InputStream is) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = is.read(buf)) != -1) b.write(buf, 0, n);
        is.close();
        return b.toByteArray();
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", " ");
    }
}
