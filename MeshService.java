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
        long lastSeen;
        int lastSyncedHash;
    }

    static class Assembly {
        int total = -1;
        long updated = System.currentTimeMillis();
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    private BluetoothAdapter adapter;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private BluetoothGattServer gattServer;
    private BluetoothGattCharacteristic respChar;
    private ScanCallback activeScanCallback;
    private final AdvertiseCallback advCallback = new AdvertiseCallback() {};
    private final Semaphore notifyAck = new Semaphore(0);
    private final ReentrantLock gattClientLock = new ReentrantLock();

    private final Set<Integer> seenBeacons = Collections.synchronizedSet(new HashSet<>());
    private final Map<String, PeerNode> peers = new ConcurrentHashMap<>();
    private final Map<Integer, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();

    private String nodeId;
    private File siteRoot;
    private volatile boolean httpRunning = false;
    private volatile boolean bleRunning = false;
    private volatile boolean syncingNow = false;
    private volatile String syncStatus = "Mesh Ready";

    @Override
    public void onCreate() {
        super.onCreate();
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        new File(siteRoot, "media").mkdirs();
        new File(siteRoot, "vault").mkdirs();
        new File(siteRoot, "_db").mkdirs();
        initIdentity();
        ensureDefaultSites();
        startLocalHttpServer();
        startBluetoothMesh();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (!bleRunning) {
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
                if (saved.length() == 8) {
                    nodeId = saved;
                    return;
                }
            }
        } catch (Exception ignored) {}
        nodeId = String.format(Locale.US, "%08X", new Random().nextInt());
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
        if (bleRunning || !canUseBle()) return;
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) return;
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            syncStatus = "Turn on Bluetooth";
            return;
        }

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();

        try {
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
                    BluetoothGattCharacteristic.PROPERTY_READ | BluetoothGattCharacteristic.PROPERTY_INDICATE | BluetoothGattCharacteristic.PROPERTY_NOTIFY,
                    BluetoothGattCharacteristic.PERMISSION_READ);
            respChar.addDescriptor(new BluetoothGattDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"),
                    BluetoothGattDescriptor.PERMISSION_WRITE | BluetoothGattDescriptor.PERMISSION_READ));
            svc.addCharacteristic(reqCh);
            svc.addCharacteristic(respChar);
            if (gattServer != null) gattServer.addService(svc);

            activeScanCallback = new ScanCallback() {
                @Override
                public void onScanResult(int cbType, ScanResult res) {
                    ScanRecord rec = res.getScanRecord();
                    if (rec == null) return;
                    byte[] d = rec.getManufacturerSpecificData(COMPANY_ID);
                    if (d == null || d.length < 19 || d[0] != 0x42 || d[1] != 0x4E) return;
                    ByteBuffer bb = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN);
                    int beaconId = bb.getInt(2);
                    byte ttl = d[6];
                    int remoteHash = bb.getInt(7);
                    String originId = new String(d, 11, 8, StandardCharsets.UTF_8);

                    if (seenBeacons.add(beaconId)) {
                        if (!originId.equals(nodeId)) {
                            PeerNode p = peers.computeIfAbsent(originId, k -> new PeerNode());
                            p.nodeId = originId;
                            p.device = res.getDevice();
                            p.stateHash = remoteHash;
                            p.lastSeen = System.currentTimeMillis();

                            int localHash = computeDbFingerprint();
                            if (remoteHash != localHash && remoteHash != p.lastSyncedHash) {
                                triggerInstantSync();
                            }
                        }
                        if (ttl > 1) {
                            broadcastStateBeacon(beaconId, (byte) (ttl - 1), remoteHash, originId);
                        }
                    }
                }
            };

            resumeScan();
            bleRunning = true;
            syncStatus = "Mesh Live";
            updateNotification("Auto-sync active across mesh");
        } catch (SecurityException e) {
            return;
        }

        new Thread(() -> {
            Random rng = new Random();
            while (bleRunning) {
                emitMyBeacon(rng);
                try { Thread.sleep(2500); } catch (InterruptedException ignored) {}
            }
        }).start();

        new Thread(() -> {
            while (bleRunning) {
                try {
                    Thread.sleep(5000);
                    long now = System.currentTimeMillis();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 30000);
                    peers.entrySet().removeIf(e -> (now - e.getValue().lastSeen) > 45000);
                    int myHash = computeDbFingerprint();
                    for (PeerNode p : peers.values()) {
                        if (p.stateHash != myHash) {
                            triggerInstantSync();
                            break;
                        }
                    }
                } catch (Exception ignored) {}
            }
        }).start();
    }

    private void emitMyBeacon(Random rng) {
        int id = 100000 + rng.nextInt(99999999);
        seenBeacons.add(id);
        broadcastStateBeacon(id, (byte) 7, computeDbFingerprint(), nodeId);
    }

    private synchronized void broadcastStateBeacon(int beaconId, byte ttl, int stateHash, String originId) {
        if (advertiser == null || !canUseBle()) return;
        byte[] idBytes = originId.getBytes(StandardCharsets.UTF_8);
        if (idBytes.length < 8) return;
        ByteBuffer buf = ByteBuffer.allocate(19).order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 0x42).put((byte) 0x4E).putInt(beaconId).put(ttl).putInt(stateHash).put(idBytes, 0, 8);

        AdvertiseSettings as = new AdvertiseSettings.Builder()
                .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                .setConnectable(true).build();
        AdvertiseData ad = new AdvertiseData.Builder().addManufacturerData(COMPANY_ID, buf.array()).build();
        try { advertiser.stopAdvertising(advCallback); } catch (Exception ignored) {}
        try { advertiser.startAdvertising(as, ad, advCallback); } catch (Exception ignored) {}
    }

    private void pauseScan() {
        if (scanner != null && activeScanCallback != null && canUseBle()) {
            try { scanner.stopScan(activeScanCallback); } catch (Exception ignored) {}
        }
    }

    private void resumeScan() {
        if (scanner != null && activeScanCallback != null && canUseBle()) {
            try {
                ScanSettings ss = new ScanSettings.Builder().setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY).build();
                ScanFilter sf = new ScanFilter.Builder().setManufacturerData(COMPANY_ID, new byte[]{0x42, 0x4E}).build();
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
        if (!gattClientLock.tryLock()) return;
        syncingNow = true;
        try {
            Thread.sleep(150 + new Random().nextInt(600));
            pauseScan();
            byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);

            for (PeerNode p : new ArrayList<>(peers.values())) {
                try {
                    syncStatus = "Syncing...";
                    updateNotification("Syncing shared database & files...");
                    byte[] resp = callPeerGatt(p.device, "POST", "/_mesh/sync", myBundle);
                    if (resp != null && resp.length > 0) {
                        String remoteBundle = new String(resp, StandardCharsets.UTF_8);
                        if (remoteBundle.startsWith("{")) {
                            mergeMeshBundle(remoteBundle);
                            p.lastSyncedHash = computeDbFingerprint();
                            syncBinaryCollection(p.device, "videos", "media");
                            syncBinaryCollection(p.device, "files", "vault");
                        }
                    }
                } catch (Exception ignored) {}
            }
            emitMyBeacon(new Random());
            syncStatus = "Synced";
            updateNotification("Mesh database & files synced");
        } catch (Exception ignored) {
        } finally {
            resumeScan();
            syncingNow = false;
            gattClientLock.unlock();
        }
    }

    private void syncBinaryCollection(BluetoothDevice dev, String col, String folder) {
        List<String> objs = extractJsonObjects(readDbRaw(col));
        File dir = new File(siteRoot, folder);
        dir.mkdirs();
        for (String o : objs) {
            boolean deleted = o.contains("\"deleted\":true");
            String fn = extractJsonString(o, "fileName");
            if (fn.isEmpty()) continue;
            File localFile = new File(dir, new File(fn).getName());
            if (deleted) {
                if (localFile.exists()) localFile.delete();
                continue;
            }
            if (!localFile.exists() || localFile.length() == 0) {
                try {
                    syncStatus = "Syncing media...";
                    byte[] data = callPeerGatt(dev, "GET", "/_mesh/file?folder=" + folder + "&name=" + Uri.encode(fn), new byte[0]);
                    if (data != null && data.length > 0) {
                        try (FileOutputStream fos = new FileOutputStream(localFile)) {
                            fos.write(data);
                        }
                    }
                } catch (Exception ignored) {}
            }
        }
    }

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
                boolean queued = gattServer.notifyCharacteristicChanged(caller, respChar, true);
                if (!queued) break;
                if (!notifyAck.tryAcquire(4, TimeUnit.SECONDS)) break;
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

    private byte[] callPeerGatt(BluetoothDevice dev, String method, String path, byte[] body) {
        for (int attempt = 0; attempt < 2; attempt++) {
            byte[] res = attemptPeerGatt(dev, method, path, body);
            if (res != null && res.length > 0) return res;
            try { Thread.sleep(300); } catch (InterruptedException ignored) {}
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

    private byte[] attemptPeerGatt(BluetoothDevice dev, String method, String path, byte[] body) {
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
                    if (newState == BluetoothProfile.STATE_CONNECTED) {
                        g.requestConnectionPriority(BluetoothGatt.CONNECTION_PRIORITY_HIGH);
                        g.requestMtu(512);
                    } else if (newState == BluetoothProfile.STATE_DISCONNECTED) {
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
                BluetoothGattService svc = g.getService(SERVICE_UUID);
                if (svc == null) {
                    if (!future.isDone()) future.complete(new byte[0]);
                    try { g.disconnect(); } catch (SecurityException ignored) {}
                    return;
                }
                BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                try {
                    g.setCharacteristicNotification(cResp, true);
                    BluetoothGattDescriptor d = cResp.getDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
                    d.setValue(BluetoothGattDescriptor.ENABLE_INDICATION_VALUE);
                    g.writeDescriptor(d);
                } catch (SecurityException ignored) {}
            }

            @Override
            public void onDescriptorWrite(BluetoothGatt g, BluetoothGattDescriptor d, int status) {
                new Thread(() -> {
                    try {
                        BluetoothGattCharacteristic cReq = g.getService(SERVICE_UUID).getCharacteristic(REQ_UUID);
                        cReq.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT);
                        byte[] full = concat((method + "\n" + path + "\n").getBytes(StandardCharsets.UTF_8), body);
                        int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                        for (int i = 0; i < tot; i++) {
                            int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                            ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                            pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                            cReq.setValue(pkt.array());
                            writeAck.drainPermits();
                            if (!g.writeCharacteristic(cReq)) break;
                            if (!writeAck.tryAcquire(4, TimeUnit.SECONDS)) break;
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
            return future.get(180, TimeUnit.SECONDS);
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
                return ("{\"bleActive\":" + bleRunning + ",\"syncing\":" + syncingNow + ",\"status\":\"" + esc(syncStatus) + "\"}").getBytes(StandardCharsets.UTF_8);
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
            "body{margin:0;min-height:100dvh;font-family:system-ui,-apple-system,sans-serif;background:radial-gradient(circle at 15% 10%,#111c33,#070b12 65%);color:#e6edf3;padding:12px 14px 28px;user-select:none}" +
            ".topbar{display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:10px;overflow-x:auto}" +
            ".tabs{display:flex;gap:6px}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;padding:8px 14px;border-radius:999px;background:rgba(56,139,253,0.13);border:1px solid rgba(88,166,255,0.38);color:#58a6ff;font-weight:700;font-size:12px;text-decoration:none;white-space:nowrap;box-shadow:inset 0 1px 0 rgba(255,255,255,0.1)}" +
            ".pill:active{transform:scale(0.96)}" +
            ".pill.active-r{background:#f85149;border-color:#f85149;color:#fff}" +
            ".pill.active-g{background:#3fb950;border-color:#3fb950;color:#070b12}" +
            ".pill.active-b{background:#58a6ff;border-color:#58a6ff;color:#070b12}" +
            ".pill.active-p{background:#d2a8ff;border-color:#d2a8ff;color:#070b12}" +
            ".pill.g{background:rgba(63,185,80,0.15);border-color:rgba(63,185,80,0.45);color:#3fb950}" +
            ".pill.r{background:rgba(248,81,73,0.15);border-color:rgba(248,81,73,0.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,0.15);border-color:rgba(210,168,255,0.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#070b12;border-color:#3fb950}" +
            ".sync-pill{font-size:11px;font-weight:700;padding:6px 11px;border-radius:999px;background:rgba(63,185,80,0.14);border:1px solid rgba(63,185,80,0.4);color:#3fb950;white-space:nowrap}" +
            ".card{background:rgba(20,27,40,0.82);border:1px solid rgba(255,255,255,0.09);border-radius:22px;padding:15px;margin-top:12px;box-shadow:0 10px 28px rgba(0,0,0,0.45),inset 0 1px 0 rgba(255,255,255,0.05)}" +
            "input,textarea,select{width:100%;background:#0b101b;border:1px solid #2b3548;color:#fff;padding:10px 14px;border-radius:15px;margin:6px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff}" +
            ".toast{position:fixed;bottom:18px;left:50%;transform:translateX(-50%);background:#161f30;border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;z-index:999;display:none;box-shadow:0 8px 24px rgba(0,0,0,0.65)}";

        String navHtml =
            "<div class='topbar'>" +
            "<div class='tabs'>" +
            "<a id='t_tube' class='pill' href='index.html'>BlueTube</a>" +
            "<a id='t_gram' class='pill' href='social.html'>BlueGram</a>" +
            "<a id='t_vault' class='pill' href='vault.html'>Files & Info</a>" +
            "<a id='t_tools' class='pill' href='tools.html'>Tools</a>" +
            "</div>" +
            "<div id='syncBadge' class='sync-pill' onclick=\"fetch('/api/sync',{method:'POST'}).then(()=>{toast('Syncing database...');})\">Mesh Live</div>" +
            "</div>";

        String statusJs =
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2400);}" +
            "async function pollStatus(){try{const s=await(await fetch('/api/status')).json();const b=document.getElementById('syncBadge');b.textContent=s.status;b.style.color=s.bleActive?'#3fb950':'#ff7b72';b.style.borderColor=s.bleActive?'rgba(63,185,80,.4)':'rgba(248,81,73,.4)';}catch(e){}}" +
            "setInterval(pollStatus,2000);pollStatus();";

        // 1. BlueTube (index.html)
        String tubeHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".theater{background:#090e18;border:2px solid #2b3852;border-radius:26px;padding:14px;margin-bottom:12px;box-shadow:0 12px 32px rgba(0,0,0,.65)}" +
            "video{width:100%;max-height:360px;border-radius:18px;background:#000}" +
            ".cap{background:linear-gradient(160deg,#161f32,#0c111c);border:2px solid #2a364e;border-radius:26px;padding:12px;margin-top:14px;box-shadow:0 10px 26px rgba(0,0,0,.5)}" +
            ".scr{height:180px;border-radius:18px;background-color:#0b101b;background-size:cover;background-position:center;border:1px solid rgba(255,255,255,.14);position:relative;overflow:hidden;display:flex;flex-direction:column;justify-content:space-between;padding:10px}" +
            ".crt{position:absolute;inset:0;background:repeating-linear-gradient(0deg,rgba(0,0,0,.22) 0,rgba(0,0,0,.22) 2px,transparent 2px,transparent 5px),radial-gradient(circle,transparent 55%,rgba(0,0,0,.55) 100%);pointer-events:none}" +
            ".orb{width:50px;height:50px;border-radius:999px;background:rgba(248,81,73,.94);color:#fff;display:flex;align-items:center;justify-content:center;font-size:19px;margin:auto;box-shadow:0 0 20px rgba(248,81,73,.75);z-index:2}" +
            ".bdg{background:rgba(7,11,18,.8);border:1px solid rgba(255,255,255,.15);padding:3px 9px;border-radius:999px;font-size:11px;color:#a5d6ff;font-family:monospace;z-index:2}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div id='th' class='theater' style='display:none'>" +
            "<video id='pl' controls playsinline></video>" +
            "<h3 id='nt' style='margin:10px 0 4px'></h3>" +
            "<div id='nm' style='color:#3fb950;font-size:12px;font-family:monospace'></div>" +
            "<p id='nd' style='color:#c9d1d9;font-size:13px;margin:6px 0 0;user-select:text'></p>" +
            "</div>" +
            "<div class='card' style='margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' onclick=\"upBox.style.display=upBox.style.display==='none'?'block':'none'\">" +
            "<b>+ Upload Video to BlueTube</b><span style='color:#8b949e;font-size:12px'>Tap to open</span></div>" +
            "<div id='upBox' style='display:none;margin-top:8px'>" +
            "<input id='vt' placeholder='Video Title' onkeydown=\"if(event.key==='Enter')vd.focus()\">" +
            "<input id='vd' placeholder='Description (Optional)'>" +
            "<input type='file' id='vf' accept='video/mp4,video/webm'>" +
            "<div class='pill r' onclick='up()'>Publish Video</div> <span id='st' style='color:#3fb950;font-size:12px;margin-left:8px'></span>" +
            "</div></div>" +
            "<div id='em' class='card' style='display:none;border-color:#58a6ff'>" +
            "<h4 style='margin:0 0 6px'>Edit Video Details</h4>" +
            "<input id='et' placeholder='Title'>" +
            "<textarea id='ed' rows='2' placeholder='Description'></textarea>" +
            "<div class='pill g' onclick='saveEd()'>Save</div> <div class='pill' onclick=\"em.style.display='none'\">Cancel</div>" +
            "</div>" +
            "<div id='vl'></div><div id='toast' class='toast'></div>" +
            "<script>t_tube.className='pill active-r';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',vids=[],eid='',lastJson='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'VHS';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function captureThumb(file){return new Promise(res=>{try{const v=document.createElement('video');v.muted=true;v.playsInline=true;v.src=URL.createObjectURL(file);v.onloadeddata=()=>{v.currentTime=Math.min(0.6,(v.duration||1)/3);};v.onseeked=()=>{const c=document.createElement('canvas');c.width=320;c.height=180;c.getContext('2d').drawImage(v,0,0,320,180);const url=c.toDataURL('image/jpeg',0.6);URL.revokeObjectURL(v.src);res(url);};v.onerror=()=>res('');setTimeout(()=>res(''),3500);}catch(e){res('');}});}" +
            "async function up(){const f=vf.files[0];if(!f){toast('Choose a video first');return;}st.textContent='Publishing...';const thumb=await captureThumb(f);const fn=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');await fetch('_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify({id:'v_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:fn,owner:cu,title:vt.value.trim()||f.name,description:vd.value.trim()||'Shared on BlueTube',sizeBytes:f.size,thumb:thumb,deleted:false,updatedAt:Date.now()})});vt.value='';vd.value='';vf.value='';st.textContent='';upBox.style.display='none';toast('Video published & syncing');ld();}" +
            "function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;th.style.display='block';pl.src='/media/'+encodeURIComponent(v.fileName);pl.play();nt.textContent=v.title;nm.textContent='@'+v.owner+' \u2022 '+fmtSz(v.sizeBytes);nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;v.deleted=true;v.updatedAt=Date.now();await fetch('_delete_file',{method:'POST',body:'media|'+v.fileName});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video deleted');ld();}" +
            "async function ld(){const raw=await(await fetch('_bluedb/videos')).text();if(raw===lastJson)return;lastJson=raw;vids=JSON.parse(raw);vl.innerHTML=vids.slice().reverse().filter(v=>!v.deleted).map(v=>`<div class='cap'><div class='scr' style=\"${v.thumb?`background-image:url('${v.thumb}')`:'background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)'}\" onclick=\"playV('${v.id}')\"><div class='crt'></div><div style='display:flex;justify-content:space-between'><span class='bdg'>BLUETUBE RETRO</span><span class='bdg'>${fmtSz(v.sizeBytes)}</span></div><div class='orb'>\u25B6</div><div style='display:flex;justify-content:space-between'><span class='bdg'>@${esc(v.owner)}</span><span class='bdg'>OFFLINE READY</span></div></div><h4 style='margin:10px 0 4px' onclick=\"playV('${v.id}')\">${esc(v.title)}</h4><div style='color:#8b949e;font-size:13px'>${esc(v.description)}</div>${v.owner===cu?`<div style='margin-top:8px;display:flex;gap:8px'><div class='pill' style='padding:6px 14px;font-size:12px' onclick=\"openEd('${v.id}')\">Edit</div><div class='pill r' style='padding:6px 14px;font-size:12px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`).join('')||'<div class=\"card\" style=\"color:#8b949e\">No videos on BlueTube yet. Tap + Upload Video above!</div>';}" +
            "setInterval(ld,2000);ld();</script></body></html>";

        // 2. BlueGram Social (social.html)
        String socialHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".av{display:inline-flex;align-items:center;justify-content:center;width:36px;height:36px;border-radius:999px;font-weight:800;color:#070b12;margin-right:10px;flex-shrink:0}" +
            ".cmt{background:rgba(0,0,0,.32);padding:8px 12px;border-radius:14px;margin-top:6px;font-size:13px;display:flex;justify-content:space-between;align-items:center}" +
            ".pimg{width:100%;max-height:280px;object-fit:cover;border-radius:16px;margin-top:8px;border:1px solid rgba(255,255,255,.1)}" +
            "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' id='lc' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px'>BlueGram Account</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:6px'>Create once or sign in from any Android device.</div>" +
            "<input id='u' placeholder='Username (e.g. sanchu)' onkeydown=\"if(event.key==='Enter')p.focus()\">" +
            "<input id='p' type='password' placeholder='Passcode (Press Enter)' onkeydown=\"if(event.key==='Enter')auth()\">" +
            "<div class='pill g' onclick='auth()'>Sign In / Create Account</div>" +
            "</div>" +
            "<div class='card' id='pc' style='display:none;margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div style='display:flex;align-items:center'><div id='pav' class='av'>U</div><div><b id='ptit'></b> <span id='pbdg' style='font-size:11px;padding:2px 8px;border-radius:999px;background:rgba(88,166,255,.18);color:#58a6ff'></span><div id='pbio' style='color:#8b949e;font-size:12px;margin-top:2px'></div></div></div>" +
            "<div style='display:flex;gap:6px'><div class='pill' onclick=\"ep.style.display=ep.style.display==='none'?'block':'none'\">Edit</div><div class='pill r' onclick='logout()'>Out</div></div>" +
            "</div>" +
            "<div id='ep' style='display:none;margin-top:10px;padding-top:10px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='dn' placeholder='Display Name'>" +
            "<input id='bg' placeholder='Status Badge'>" +
            "<input id='bi' placeholder='Bio'>" +
            "<select id='cl'><option value='#3fb950'>Emerald Green</option><option value='#58a6ff'>Cyber Blue</option><option value='#ff7b72'>Coral Red</option><option value='#d2a8ff'>Neon Purple</option><option value='#f0883e'>Retro Amber</option></select>" +
            "<div class='pill g' onclick='saveProf()'>Save Profile</div>" +
            "</div></div>" +
            "<div class='card'><textarea id='pt' rows='3' placeholder='Share a post with everyone...'></textarea>" +
            "<div style='display:flex;gap:8px;align-items:center;flex-wrap:wrap'>" +
            "<div class='pill g' onclick='pub()'>Publish Post</div>" +
            "<label class='pill' style='cursor:pointer'>+ Photo<input type='file' id='pimg' accept='image/*' style='display:none' onchange=\"imgLbl.textContent=this.files[0]?this.files[0].name:''\"></label>" +
            "<span id='imgLbl' style='font-size:12px;color:#8b949e'></span>" +
            "</div></div>" +
            "<div id='fd'></div><div id='toast' class='toast'></div>" +
            "<script>t_gram.className='pill active-g';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'',users=[],posts=[],lastSnap='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function logout(){cu='';localStorage.removeItem('bg_u');renderProf();renderFeed();toast('Signed out');}" +
            "function compressImg(file){return new Promise(res=>{if(!file){res('');return;}const r=new FileReader();r.onload=e=>{const im=new Image();im.onload=()=>{const c=document.createElement('canvas');const max=480;const sc=Math.min(1,max/Math.max(im.width,im.height));c.width=im.width*sc;c.height=im.height*sc;c.getContext('2d').drawImage(im,0,0,c.width,c.height);res(c.toDataURL('image/jpeg',0.6));};im.onerror=()=>res('');im.src=e.target.result;};r.readAsDataURL(file);});}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();if(!uv||!pv){toast('Enter username & passcode');return;}users=await(await fetch('_bluedb/users')).json();const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}if(!f)await fetch('_bluedb/users',{method:'POST',body:JSON.stringify({u:uv,p:pv,displayName:uv,badge:'Member',bio:'BlueNet Member',color:'#3fb950',updatedAt:Date.now()})});cu=uv;localStorage.setItem('bg_u',cu);lastSnap='';toast('Signed in as @'+cu);loadAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';lastSnap='';toast('Profile updated');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Member',bio:'',color:'#3fb950'};pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Member';pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}if(!pt.value.trim()&&!pimg.files[0])return;const imgData=await compressImg(pimg.files[0]);await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify({id:'p_'+Date.now()+'_'+Math.floor(Math.random()*9999),author:cu,text:pt.value.trim(),image:imgData,time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),likes:[],comments:[],deleted:false,updatedAt:Date.now()})});pt.value='';pimg.value='';imgLbl.textContent='';lastSnap='';toast('Post published');loadAll();}" +
            "async function likeP(id){if(!cu){toast('Sign in to like');return;}const p=posts.find(x=>x.id===id);if(!p)return;p.likes=p.likes||[];const i=p.likes.indexOf(cu);i>=0?p.likes.splice(i,1):p.likes.push(cu);p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;const p=posts.find(x=>x.id===id);p.comments=p.comments||[];p.comments.push({cid:'c_'+Date.now(),author:cu,text:inp.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});p.updatedAt=Date.now();inp.value='';await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;p.comments=p.comments.filter(c=>!(c.cid===cid&&c.author===cu));p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;p.deleted=true;p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});lastSnap='';toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};const lk=(p.likes||[]).includes(cu);return `<div class='card'><div style='display:flex;align-items:center'><div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div><div><b>${esc(um.displayName||p.author)}</b> ${um.badge?`<span style='font-size:10px;padding:2px 7px;border-radius:999px;background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:''}<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div>${p.text?`<p style='margin:10px 0;font-size:15px;line-height:1.45;user-select:text'>${esc(p.text)}</p>`:''}${p.image?`<img class='pimg' src='${p.image}'>`:''}<div style='display:flex;gap:8px;margin-top:8px'><div class='pill ${lk?'liked':''}' onclick=\"likeP('${p.id}')\">\u2665 ${(p.likes||[]).length}</div>${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>${(p.comments||[]).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\u2715</span>`:''}</div>`).join('')}<div style='display:flex;gap:6px;margin-top:8px'><input id='ci_${p.id}' style='margin:0' placeholder='Comment + Enter' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\"><div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts yet.</div>';}" +
            "async function loadAll(){const uRaw=await(await fetch('_bluedb/users')).text();const pRaw=await(await fetch('_bluedb/posts')).text();if(uRaw+pRaw===lastSnap)return;lastSnap=uRaw+pRaw;users=JSON.parse(uRaw);posts=JSON.parse(pRaw);renderProf();renderFeed();}" +
            "setInterval(loadAll,2000);loadAll();</script></body></html>";

        // 3. BlueVault - Free Files & Information Hub (vault.html)
        String vaultHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px'>Share Files & Information</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:8px'>Any file (APK, PDF, ZIP, image, audio) or info note syncs automatically to every device.</div>" +
            "<input id='ft' placeholder='Title / Topic'>" +
            "<textarea id='fn' rows='2' placeholder='Information, guide, link, or description...'></textarea>" +
            "<input type='file' id='ff'>" +
            "<div class='pill' onclick='shareItem()'>Publish to Shared Vault</div> <span id='vst' style='color:#3fb950;font-size:12px;margin-left:8px'></span>" +
            "</div>" +
            "<div id='fl'></div><div id='toast' class='toast'></div>" +
            "<script>t_vault.className='pill active-b';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',items=[],lastV='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'INFO';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "async function shareItem(){const f=ff.files[0];if(!f&&!ft.value.trim()&&!fn.value.trim()){toast('Add a file or info note');return;}vst.textContent='Syncing...';let stored='',orig='',mime='',sz=0;if(f){stored=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');orig=f.name;mime=f.type||'application/octet-stream';sz=f.size;await fetch('_upload?folder=vault&name='+encodeURIComponent(stored),{method:'POST',body:f});}await fetch('_bluedb/files',{method:'POST',body:JSON.stringify({id:'f_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:stored,displayName:orig,mimeType:mime,sizeBytes:sz,title:ft.value.trim()||orig||'Shared Info',note:fn.value.trim(),owner:cu,deleted:false,updatedAt:Date.now()})});ft.value='';fn.value='';ff.value='';vst.textContent='';toast('Published to all devices');ldV();}" +
            "function saveDl(id){const x=items.find(i=>i.id===id);if(!x||!x.fileName)return;if(window.BlueBridge){toast(BlueBridge.saveToDownloads('vault',x.fileName,x.displayName||x.fileName,x.mimeType));}else{window.open('/vault/'+encodeURIComponent(x.fileName));}}" +
            "async function delF(id){const x=items.find(i=>i.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();if(x.fileName)await fetch('_delete_file',{method:'POST',body:'vault|'+x.fileName});await fetch('_bluedb/files',{method:'POST',body:JSON.stringify(x)});toast('Deleted');ldV();}" +
            "async function ldV(){const raw=await(await fetch('_bluedb/files')).text();if(raw===lastV)return;lastV=raw;items=JSON.parse(raw);fl.innerHTML=items.slice().reverse().filter(x=>!x.deleted).map(x=>`<div class='card'><div style='display:flex;justify-content:space-between;align-items:center'><b>${esc(x.title)}</b><span style='font-size:11px;padding:3px 9px;border-radius:999px;background:rgba(88,166,255,.15);color:#58a6ff;font-family:monospace'>${fmtSz(x.sizeBytes)}</span></div><div style='color:#8b949e;font-size:12px;margin-top:2px'>Shared by @${esc(x.owner)}</div>${x.note?`<p style='margin:8px 0;font-size:14px;line-height:1.45;user-select:text;white-space:pre-wrap'>${esc(x.note)}</p>`:''}<div style='display:flex;gap:8px;margin-top:8px'>${x.fileName?`<div class='pill g' onclick=\"saveDl('${x.id}')\">Save File (${esc(x.displayName||x.fileName)})</div>`:''}${x.owner===cu?`<div class='pill r' onclick=\"delF('${x.id}')\">Delete</div>`:''}</div></div>`).join('')||'<div class=\"card\" style=\"color:#8b949e\">No files or info shared yet.</div>';}" +
            "setInterval(ldV,2000);ldV();</script></body></html>";

        // 4. BlueTools - Shared Offline Utilities & Custom Mini-Tools (tools.html)
        String toolsHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "textarea{font-family:monospace;font-size:12px}iframe{width:100%;height:340px;border:1px solid rgba(255,255,255,.12);border-radius:18px;background:#070b12;margin-top:8px}</style></head><body oncontextmenu='return false'>" + navHtml +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px'>Live Mesh Bulletin</h3>" +
            "<div style='display:flex;gap:8px'><input id='bm' style='margin:0' placeholder='Post live bulletin to everyone + Enter' onkeydown=\"if(event.key==='Enter')sendB()\"><div class='pill p' onclick='sendB()'>Post</div></div>" +
            "<div id='bl' style='margin-top:8px;max-height:160px;overflow-y:auto;font-size:13px;user-select:text'></div>" +
            "</div>" +
            "<div class='card'>" +
            "<h3 style='margin:0 0 6px'>Offline Unit & Storage Calculator</h3>" +
            "<div style='display:flex;gap:8px'><input id='cv' type='number' style='margin:0' placeholder='Enter value' oninput='calc()'><select id='cuSel' style='margin:0' onchange='calc()'><option value='mb_kb'>MB to KB</option><option value='gb_mb'>GB to MB</option><option value='km_mi'>KM to Miles</option><option value='c_f'>Celsius to Fahrenheit</option></select></div>" +
            "<div id='cr' style='margin-top:8px;color:#3fb950;font-weight:700;font-size:15px'>Result: —</div>" +
            "</div>" +
            "<div class='card'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center' onclick=\"tb.style.display=tb.style.display==='none'?'block':'none'\">" +
            "<b>+ Publish Custom Tool to All Phones</b><span style='color:#8b949e;font-size:12px'>Tap to build</span></div>" +
            "<div id='tb' style='display:none;margin-top:8px'>" +
            "<input id='tn' placeholder='Tool Name (e.g. Offline Notepad)'>" +
            "<input id='td' placeholder='Short Description'>" +
            "<textarea id='tc' rows='7' placeholder='HTML/JS tool code...'><!DOCTYPE html><html><body style='background:#070b12;color:#fff;font-family:sans-serif;padding:14px'><h3>Shared Scratchpad</h3><textarea id='s' style='width:100%;height:180px;background:#0f1726;color:#fff;border:1px solid #30363d;border-radius:12px;padding:10px' oninput=\"localStorage.setItem('pad',this.value)\"></textarea><script>s.value=localStorage.getItem('pad')||'';</script></body></html></textarea>" +
            "<div class='pill p' onclick='pubTool()'>Sync Tool to Everyone</div>" +
            "</div></div>" +
            "<div id='tl'></div><div id='toast' class='toast'></div>" +
            "<script>t_tools.className='pill active-p';" + statusJs +
            "let cu=localStorage.getItem('bg_u')||'guest',tools=[],lastB='',lastT='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function calc(){const v=parseFloat(cv.value);if(isNaN(v)){cr.textContent='Result: —';return;}const m=cuSel.value;cr.textContent='Result: '+(m==='mb_kb'?(v*1024).toFixed(0)+' KB':m==='gb_mb'?(v*1024).toFixed(0)+' MB':m==='km_mi'?(v*0.621371).toFixed(2)+' mi':((v*9/5)+32).toFixed(1)+' °F');}" +
            "async function sendB(){if(!bm.value.trim())return;await fetch('_bluedb/bulletins',{method:'POST',body:JSON.stringify({id:'b_'+Date.now()+'_'+Math.floor(Math.random()*9999),author:cu,text:bm.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),updatedAt:Date.now()})});bm.value='';toast('Bulletin synced');ldT();}" +
            "async function pubTool(){if(!tn.value.trim()||!tc.value.trim()){toast('Enter name & code');return;}await fetch('_bluedb/tools',{method:'POST',body:JSON.stringify({id:'t_'+Date.now()+'_'+Math.floor(Math.random()*9999),name:tn.value.trim(),desc:td.value.trim()||'Shared Offline Tool',code:tc.value,owner:cu,deleted:false,updatedAt:Date.now()})});tn.value='';td.value='';tb.style.display='none';toast('Tool published to mesh');ldT();}" +
            "async function delTool(id){const x=tools.find(t=>t.id===id);if(!x||x.owner!==cu)return;x.deleted=true;x.updatedAt=Date.now();await fetch('_bluedb/tools',{method:'POST',body:JSON.stringify(x)});toast('Tool removed');ldT();}" +
            "async function ldT(){const bRaw=await(await fetch('_bluedb/bulletins')).text();if(bRaw!==lastB){lastB=bRaw;const bs=JSON.parse(bRaw);bl.innerHTML=bs.slice().reverse().map(x=>`<div style='padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06)'><b>@${esc(x.author)}</b> <small style='color:#8b949e'>${esc(x.time)}</small>: ${esc(x.text)}</div>`).join('')||'<div style=\"color:#8b949e\">No bulletins yet.</div>';}" +
            "const tRaw=await(await fetch('_bluedb/tools')).text();if(tRaw!==lastT){lastT=tRaw;tools=JSON.parse(tRaw);tl.innerHTML=tools.slice().reverse().filter(x=>!x.deleted).map(x=>`<div class='card'><div style='display:flex;justify-content:space-between;align-items:center'><div><b>${esc(x.name)}</b><div style='color:#8b949e;font-size:12px'>${esc(x.desc)} &bull; by @${esc(x.owner)}</div></div>${x.owner===cu?`<div class='pill r' style='padding:5px 12px;font-size:11px' onclick=\"delTool('${x.id}')\">Delete</div>`:''}</div><iframe sandbox='allow-scripts' srcdoc=\"${esc(x.code)}\"></iframe></div>`).join('');}}" +
            "setInterval(ldT,2000);ldT();</script></body></html>";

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

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] r = new byte[a.length + b.length];
        System.arraycopy(a, 0, r, 0, a.length);
        System.arraycopy(b, 0, r, a.length, b.length);
        return r;
    }

    private static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", " ");
    }
}
