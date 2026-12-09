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
import java.util.regex.*;

public class MeshService extends Service {
    private static final String CHANNEL_ID = "bluenet_mesh_channel";
    private static final int NOTIF_ID = 8848;
    private static final int COMPANY_ID = 0xFFFF;
    private static final UUID SERVICE_UUID = UUID.fromString("0000cafe-0000-1000-8000-00805f9b34fb");
    private static final UUID REQ_UUID     = UUID.fromString("0000caf1-0000-1000-8000-00805f9b34fb");
    private static final UUID RESP_UUID    = UUID.fromString("0000caf2-0000-1000-8000-00805f9b34fb");
    private static final long MAX_AUTO_CACHE_BYTES = 8L * 1024L * 1024L;

    static class Route {
        String node;
        BluetoothDevice device;
        int hops;
        int rssi;
        long ts;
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
    private final AdvertiseCallback advCallback = new AdvertiseCallback() {};
    private final Semaphore notifyAck = new Semaphore(0);

    private final Set<Integer> seenBeacons = Collections.synchronizedSet(new HashSet<>());
    private final Map<String, Route> routes = new ConcurrentHashMap<>();
    private final Map<Integer, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();
    private final Map<String, Object> peerLocks = new ConcurrentHashMap<>();
    private final Set<String> inflightMedia = Collections.synchronizedSet(new HashSet<>());
    private final List<String> shouts = Collections.synchronizedList(new ArrayList<>());

    private String nodeId;
    private File siteRoot;
    private File mediaDir;
    private File dbDir;
    private boolean httpRunning = false;
    private boolean bleRunning = false;

    @Override
    public void onCreate() {
        super.onCreate();
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        mediaDir = new File(siteRoot, "media");
        dbDir = new File(siteRoot, "_db");
        mediaDir.mkdirs();
        dbDir.mkdirs();
        initIdentity();
        ensureDefaultApp();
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

    private void updateNotification(String status) {
        try {
            if (Build.VERSION.SDK_INT >= 31 &&
                checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) != PackageManager.PERMISSION_GRANTED) {
                return;
            }
            NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
            if (Build.VERSION.SDK_INT >= 26 && nm != null) {
                NotificationChannel ch = new NotificationChannel(CHANNEL_ID, "BlueNet Mesh Sync", NotificationManager.IMPORTANCE_LOW);
                ch.setShowBadge(false);
                nm.createNotificationChannel(ch);
            }
            Intent openIntent = new Intent(this, MainActivity.class);
            PendingIntent pi = PendingIntent.getActivity(this, 0, openIntent,
                    Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0);

            Notification.Builder nb = (Build.VERSION.SDK_INT >= 26)
                    ? new Notification.Builder(this, CHANNEL_ID)
                    : new Notification.Builder(this);

            Notification notif = nb.setContentTitle("BlueNet Mesh")
                    .setContentText(status)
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
        File idFile = new File(siteRoot, "identity.txt");
        try {
            if (idFile.exists()) {
                String saved = new String(readBytes(new FileInputStream(idFile)), StandardCharsets.UTF_8).trim();
                if (!saved.isEmpty()) {
                    nodeId = saved;
                    return;
                }
            }
        } catch (Exception ignored) {}
        nodeId = "BN-" + Integer.toHexString(0x100000 + new Random().nextInt(0xEFFFFF)).toUpperCase();
        try (FileOutputStream fos = new FileOutputStream(idFile)) {
            fos.write(nodeId.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private synchronized void startBluetoothMesh() {
        if (bleRunning) return;
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) return;
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            updateNotification("Enable Bluetooth to sync mesh");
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
                    BluetoothGattCharacteristic.PROPERTY_READ | BluetoothGattCharacteristic.PROPERTY_NOTIFY,
                    BluetoothGattCharacteristic.PERMISSION_READ);
            respChar.addDescriptor(new BluetoothGattDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"),
                    BluetoothGattDescriptor.PERMISSION_WRITE | BluetoothGattDescriptor.PERMISSION_READ));
            svc.addCharacteristic(reqCh);
            svc.addCharacteristic(respChar);
            if (gattServer != null) gattServer.addService(svc);

            if (scanner != null) {
                ScanSettings ss = new ScanSettings.Builder().setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY).build();
                ScanFilter sf = new ScanFilter.Builder().setManufacturerData(COMPANY_ID, new byte[]{0x53, 0x4B}).build();
                scanner.startScan(Collections.singletonList(sf), ss, new ScanCallback() {
                    @Override
                    public void onScanResult(int cbType, ScanResult res) {
                        ScanRecord rec = res.getScanRecord();
                        if (rec == null) return;
                        byte[] d = rec.getManufacturerSpecificData(COMPANY_ID);
                        if (d == null || d.length < 9 || d[0] != 0x53 || d[1] != 0x4B) return;
                        int id = ByteBuffer.wrap(d).order(ByteOrder.LITTLE_ENDIAN).getInt(2);
                        byte ttl = d[6], type = d[7], hops = d[8];
                        String text = new String(d, 9, d.length - 9, StandardCharsets.UTF_8);

                        if (seenBeacons.add(id)) {
                            int nextHops = hops + 1;
                            if (type == 0x02 && !text.equals(nodeId)) {
                                Route prev = routes.get(text);
                                boolean isNew = (prev == null);
                                if (isNew || nextHops <= prev.hops || (System.currentTimeMillis() - prev.ts) > 12000) {
                                    Route r = new Route();
                                    r.node = text;
                                    r.device = res.getDevice();
                                    r.hops = nextHops;
                                    r.rssi = res.getRssi();
                                    r.ts = System.currentTimeMillis();
                                    routes.put(text, r);
                                    if (isNew) {
                                        updateNotification("Mesh Live • " + routes.size() + " device(s) synced");
                                        new Thread(() -> syncWithPeers()).start();
                                    }
                                }
                            } else if (type == 0x01) {
                                shouts.add("{\"text\":\"" + esc(text) + "\",\"hops\":" + nextHops + ",\"time\":\"" + nowTime() + "\"}");
                                while (shouts.size() > 80) shouts.remove(0);
                            }
                            if (ttl > 1) broadcastBeacon(id, (byte) (ttl - 1), type, (byte) nextHops, text);
                        }
                    }
                });
            }

            bleRunning = true;
            updateNotification("Mesh Live • Auto-sync active");
        } catch (SecurityException e) {
            return;
        }

        new Thread(() -> {
            Random rng = new Random();
            while (bleRunning) {
                int id = 100000 + rng.nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x02, (byte) 0, nodeId);
                try { Thread.sleep(4500); } catch (InterruptedException ignored) {}
            }
        }).start();

        new Thread(() -> {
            while (bleRunning) {
                try {
                    Thread.sleep(6500);
                    long now = System.currentTimeMillis();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 30000);
                    routes.entrySet().removeIf(e -> (now - e.getValue().ts) > 45000);
                    syncWithPeers();
                } catch (Exception ignored) {}
            }
        }).start();
    }

    private synchronized void broadcastBeacon(int id, byte ttl, byte type, byte hops, String text) {
        if (advertiser == null) return;
        byte[] raw = text.getBytes(StandardCharsets.UTF_8);
        if (raw.length > 17) raw = Arrays.copyOf(raw, 17);
        ByteBuffer buf = ByteBuffer.allocate(9 + raw.length).order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 0x53).put((byte) 0x4B).putInt(id).put(ttl).put(type).put(hops).put(raw);

        AdvertiseSettings as = new AdvertiseSettings.Builder()
                .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                .setConnectable(true).build();
        AdvertiseData ad = new AdvertiseData.Builder().addManufacturerData(COMPANY_ID, buf.array()).build();
        try { advertiser.stopAdvertising(advCallback); } catch (Exception ignored) {}
        try { advertiser.startAdvertising(as, ad, advCallback); } catch (Exception ignored) {}
    }

    private synchronized void handleGattRequest(BluetoothDevice caller, int reqId, byte[] raw) {
        if (gattServer == null || respChar == null) return;
        int[] nl = new int[4];
        int found = 0;
        for (int i = 0; i < raw.length && found < 4; i++) {
            if (raw[i] == (byte) '\n') nl[found++] = i;
        }
        if (found < 4) return;

        String target = new String(raw, 0, nl[0], StandardCharsets.UTF_8).trim();
        String method = new String(raw, nl[0] + 1, nl[1] - nl[0] - 1, StandardCharsets.UTF_8).trim();
        String path   = new String(raw, nl[1] + 1, nl[2] - nl[1] - 1, StandardCharsets.UTF_8).trim();
        byte[] body   = Arrays.copyOfRange(raw, nl[3] + 1, raw.length);

        byte[] resp;
        if (target.equals(nodeId) || target.equals("MESH_LOCAL")) {
            String[] mimeOut = new String[]{"application/octet-stream"};
            byte[] data = execLocal(method, path, body, mimeOut);
            byte[] hdr = ("200|" + mimeOut[0] + "\n").getBytes(StandardCharsets.UTF_8);
            resp = concat(hdr, data);
        } else {
            Route r = routes.get(target);
            if (r == null) {
                resp = "404|text/plain\nNot found".getBytes(StandardCharsets.UTF_8);
            } else {
                String[] mimeOut = new String[]{"application/octet-stream"};
                byte[] fwd = forwardGatt(r.device, target, method, path, body, mimeOut);
                resp = concat(("200|" + mimeOut[0] + "\n").getBytes(StandardCharsets.UTF_8), fwd);
            }
        }

        int mtu = peerMtu.getOrDefault(caller.getAddress(), 23);
        int chunk = Math.max(8, Math.min(460, mtu - 16));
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
                notifyAck.tryAcquire(2, TimeUnit.SECONDS);
            } catch (Exception ignored) { break; }
        }
    }

    private byte[] forwardGatt(BluetoothDevice dev, String target, String method, String path, byte[] body, String[] mimeOut) {
        Object lock = peerLocks.computeIfAbsent(dev.getAddress(), k -> new Object());
        synchronized (lock) {
            CompletableFuture<byte[]> future = new CompletableFuture<>();
            int reqId = 100000 + new Random().nextInt(99999999);
            Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
            final int[] expected = new int[]{-1};
            final int[] chunkSz = new int[]{18};
            final Semaphore writeAck = new Semaphore(0);

            try {
                dev.connectGatt(this, false, new BluetoothGattCallback() {
                    @Override
                    public void onConnectionStateChange(BluetoothGatt g, int s, int ns) {
                        try {
                            if (ns == BluetoothProfile.STATE_CONNECTED) {
                                g.requestConnectionPriority(BluetoothGatt.CONNECTION_PRIORITY_HIGH);
                                g.requestMtu(512);
                            } else if (ns == BluetoothProfile.STATE_DISCONNECTED && !future.isDone()) {
                                future.complete(new byte[0]);
                                g.close();
                            }
                        } catch (SecurityException ignored) {}
                    }

                    @Override
                    public void onMtuChanged(BluetoothGatt g, int mtu, int s) {
                        chunkSz[0] = Math.max(8, Math.min(460, mtu - 16));
                        try { g.discoverServices(); } catch (SecurityException ignored) {}
                    }

                    @Override
                    public void onServicesDiscovered(BluetoothGatt g, int s) {
                        BluetoothGattService svc = g.getService(SERVICE_UUID);
                        if (svc == null) { future.complete(new byte[0]); return; }
                        BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                        try {
                            g.setCharacteristicNotification(cResp, true);
                            BluetoothGattDescriptor d = cResp.getDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
                            d.setValue(BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE);
                            g.writeDescriptor(d);
                        } catch (SecurityException ignored) {}
                    }

                    @Override
                    public void onDescriptorWrite(BluetoothGatt g, BluetoothGattDescriptor d, int s) {
                        new Thread(() -> {
                            try {
                                BluetoothGattCharacteristic cReq = g.getService(SERVICE_UUID).getCharacteristic(REQ_UUID);
                                cReq.setWriteType(BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT);
                                byte[] full = concat((target + "\n" + method + "\n" + path + "\napplication/octet-stream\n").getBytes(StandardCharsets.UTF_8), body);
                                int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                                for (int i = 0; i < tot; i++) {
                                    int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                                    ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                                    pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                                    cReq.setValue(pkt.array());
                                    writeAck.drainPermits();
                                    if (!g.writeCharacteristic(cReq)) break;
                                    writeAck.tryAcquire(3, TimeUnit.SECONDS);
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
                        byte[] v = c.getValue();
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
                            future.complete(out.toByteArray());
                            try { g.close(); } catch (SecurityException ignored) {}
                        }
                    }
                });
            } catch (SecurityException e) {
                return new byte[0];
            }

            try {
                byte[] all = future.get(60, TimeUnit.SECONDS);
                int nl = -1;
                for (int i = 0; i < all.length; i++) if (all[i] == '\n') { nl = i; break; }
                if (nl > 0) {
                    String[] h = new String(all, 0, nl, StandardCharsets.UTF_8).split("\\|");
                    if (h.length >= 2) mimeOut[0] = h[1];
                    return Arrays.copyOfRange(all, nl + 1, all.length);
                }
                return all;
            } catch (Exception e) {
                return new byte[0];
            }
        }
    }

    // --- Unified Multi-Collection CRDT Mesh Database ---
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

    private boolean extractJsonBool(String obj, String key) {
        return Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*true").matcher(obj).find();
    }

    private Map<String, String> parseTopLevelBundle(String bundle) {
        Map<String, String> cols = new LinkedHashMap<>();
        if (bundle == null || !bundle.startsWith("{")) return cols;
        Matcher m = Pattern.compile("\"([a-zA-Z0-9_-]+)\"\\s*:\\s*\\[").matcher(bundle);
        while (m.find()) {
            String col = m.group(1);
            int br = m.end() - 1;
            int depth = 0;
            boolean inStr = false;
            for (int i = br; i < bundle.length(); i++) {
                char c = bundle.charAt(i);
                if (c == '"' && (i == 0 || bundle.charAt(i - 1) != '\\')) inStr = !inStr;
                if (inStr) continue;
                if (c == '[') depth++;
                else if (c == ']') {
                    depth--;
                    if (depth == 0) {
                        cols.put(col, bundle.substring(br, i + 1));
                        break;
                    }
                }
            }
        }
        return cols;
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
        File db = new File(dbDir, col + ".json");
        if (!db.exists()) return "[]";
        try {
            String s = new String(readBytes(new FileInputStream(db)), StandardCharsets.UTF_8).trim();
            return s.startsWith("[") ? s : "[]";
        } catch (Exception e) { return "[]"; }
    }

    private synchronized void writeDbRaw(String col, String json) {
        File db = new File(dbDir, col + ".json");
        try (FileOutputStream fos = new FileOutputStream(db)) {
            fos.write(json.getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private synchronized String buildMeshBundle() {
        Set<String> cols = new LinkedHashSet<>(Arrays.asList("users", "posts", "videos", "vault", "tools"));
        File[] files = dbDir.listFiles((d, name) -> name.endsWith(".json"));
        if (files != null) {
            for (File f : files) {
                cols.add(f.getName().substring(0, f.getName().length() - 5));
            }
        }
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (String col : cols) {
            if (!first) sb.append(",");
            first = false;
            sb.append("\"").append(col).append("\":").append(readDbRaw(col));
        }
        sb.append("}");
        return sb.toString();
    }

    private void mergeMeshBundle(String bundle) {
        Map<String, String> incoming = parseTopLevelBundle(bundle);
        for (Map.Entry<String, String> entry : incoming.entrySet()) {
            String col = entry.getKey().replaceAll("[^a-zA-Z0-9_-]", "");
            if (col.isEmpty()) continue;
            String keyField = col.equals("users") ? "u" : "id";
            writeDbRaw(col, mergeCollectionJson(readDbRaw(col), entry.getValue(), keyField));
        }
        pruneDeletedMedia();
        prefetchMissingMedia();
    }

    private void pruneDeletedMedia() {
        for (String col : new String[]{"videos", "vault"}) {
            for (String obj : extractJsonObjects(readDbRaw(col))) {
                if (extractJsonBool(obj, "deleted")) {
                    String fn = new File(extractJsonString(obj, "fileName")).getName();
                    if (!fn.isEmpty()) {
                        File f = new File(mediaDir, fn);
                        if (f.exists()) f.delete();
                    }
                }
            }
        }
    }

    private void prefetchMissingMedia() {
        for (String col : new String[]{"videos", "vault"}) {
            for (String obj : extractJsonObjects(readDbRaw(col))) {
                if (extractJsonBool(obj, "deleted")) continue;
                String fn = new File(extractJsonString(obj, "fileName")).getName();
                long sz = extractJsonLong(obj, "sizeBytes");
                String host = extractJsonString(obj, "hostNode");
                if (fn.isEmpty() || sz > MAX_AUTO_CACHE_BYTES) continue;
                File local = new File(mediaDir, fn);
                if (!local.exists() && inflightMedia.add(fn)) {
                    new Thread(() -> {
                        try {
                            fetchMediaFromMesh(fn, host);
                        } finally {
                            inflightMedia.remove(fn);
                        }
                    }).start();
                }
            }
        }
    }

    private byte[] fetchMediaFromMesh(String fileName, String preferredNode) {
        File local = new File(mediaDir, fileName);
        if (local.exists() && local.isFile()) {
            try { return readBytes(new FileInputStream(local)); } catch (Exception ignored) {}
        }
        List<Route> candidates = new ArrayList<>();
        if (preferredNode != null && routes.containsKey(preferredNode)) {
            candidates.add(routes.get(preferredNode));
        }
        for (Route r : routes.values()) {
            if (!candidates.contains(r)) candidates.add(r);
        }
        for (Route r : candidates) {
            try {
                String[] mime = new String[]{"application/octet-stream"};
                byte[] data = forwardGatt(r.device, r.node, "GET", "/media/" + Uri.encode(fileName), new byte[0], mime);
                if (data != null && data.length > 0 && !mime[0].startsWith("text/html")) {
                    try (FileOutputStream fos = new FileOutputStream(local)) {
                        fos.write(data);
                    }
                    return data;
                }
            } catch (Exception ignored) {}
        }
        return null;
    }

    private void syncWithPeers() {
        if (routes.isEmpty()) return;
        byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
        for (Route r : routes.values()) {
            try {
                String[] mime = new String[]{"application/json"};
                byte[] res = forwardGatt(r.device, r.node, "POST", "/_mesh/sync", myBundle, mime);
                if (res != null && res.length > 0) {
                    mergeMeshBundle(new String(res, StandardCharsets.UTF_8));
                }
            } catch (Exception ignored) {}
        }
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
                StringBuilder sb = new StringBuilder("{\"nodeId\":\"" + nodeId + "\",\"bleActive\":" + bleRunning + ",\"peers\":" + routes.size() + ",\"shouts\":[");
                sb.append(String.join(",", shouts)).append("]}");
                return sb.toString().getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_mesh/sync")) {
                mimeOut[0] = "application/json";
                if ("POST".equals(method) && body != null && body.length > 0) {
                    mergeMeshBundle(new String(body, StandardCharsets.UTF_8));
                }
                return buildMeshBundle().getBytes(StandardCharsets.UTF_8);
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
                    pruneDeletedMedia();
                    new Thread(() -> syncWithPeers()).start();
                    return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                }
                return readDbRaw(col).getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_delete_media") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String fname = new File(new String(body, StandardCharsets.UTF_8).trim()).getName();
                File f = new File(mediaDir, fname);
                if (f.exists()) f.delete();
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_upload") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String name = "item_" + System.currentTimeMillis() + ".bin";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                }
                try (FileOutputStream fos = new FileOutputStream(new File(mediaDir, name))) {
                    fos.write(body);
                }
                new Thread(() -> syncWithPeers()).start();
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            if (rel.startsWith("media/")) {
                String fname = new File(rel.substring(6)).getName();
                mimeOut[0] = guessMime(fname);
                File target = new File(mediaDir, fname);
                if (target.exists() && target.isFile()) {
                    return readBytes(new FileInputStream(target));
                }
                String hostNode = "";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("host=")) hostNode = Uri.decode(kv.substring(5));
                }
                byte[] fetched = fetchMediaFromMesh(fname, hostNode);
                if (fetched != null) return fetched;
            }

            File target = new File(siteRoot, rel.replace("..", ""));
            if (target.exists() && target.isFile()) {
                mimeOut[0] = guessMime(rel);
                return readBytes(new FileInputStream(target));
            }
        } catch (Exception ignored) {}
        mimeOut[0] = "text/html; charset=utf-8";
        return "<h2>Resource unavailable</h2>".getBytes(StandardCharsets.UTF_8);
    }

    private String guessMime(String name) {
        String low = name.toLowerCase();
        if (low.endsWith(".mp4")) return "video/mp4";
        if (low.endsWith(".webm")) return "video/webm";
        if (low.endsWith(".mp3")) return "audio/mpeg";
        if (low.endsWith(".wav")) return "audio/wav";
        if (low.endsWith(".png")) return "image/png";
        if (low.endsWith(".jpg") || low.endsWith(".jpeg")) return "image/jpeg";
        if (low.endsWith(".webp")) return "image/webp";
        if (low.endsWith(".pdf")) return "application/pdf";
        if (low.endsWith(".apk")) return "application/vnd.android.package-archive";
        if (low.endsWith(".zip")) return "application/zip";
        if (low.endsWith(".json")) return "application/json";
        if (low.endsWith(".txt") || low.endsWith(".md")) return "text/plain; charset=utf-8";
        return "text/html; charset=utf-8";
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
            byte[] resp;
            if (url.startsWith("/api/sync") && "POST".equals(method)) {
                syncWithPeers();
                mime[0] = "application/json";
                resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            } else if (url.startsWith("/api/shout") && "POST".equals(method)) {
                String txt = new String(body, StandardCharsets.UTF_8).trim();
                int id = 100000 + new Random().nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x01, (byte) 0, txt);
                shouts.add("{\"text\":\"" + esc(txt) + "\",\"hops\":0,\"time\":\"" + nowTime() + "\"}");
                mime[0] = "application/json";
                resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            } else {
                resp = execLocal(method, url, body, mime);
            }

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

    private void ensureDefaultApp() {
        String html =
            "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no'>" +
            "<style>" +
            "*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}" +
            "body{margin:0;height:100dvh;display:flex;flex-direction:column;font-family:system-ui,-apple-system,sans-serif;background:radial-gradient(circle at 15% 0%,#13203b,#070b12 58%);color:#e6edf3;user-select:none;overflow:hidden}" +
            ".top{display:flex;justify-content:space-between;align-items:center;padding:12px 16px;background:rgba(10,15,26,.85);border-bottom:1px solid rgba(255,255,255,.08);backdrop-filter:blur(12px)}" +
            ".brand{font-size:19px;font-weight:900;letter-spacing:-.3px;background:linear-gradient(90deg,#58a6ff,#3fb950);-webkit-background-clip:text;-webkit-text-fill-color:transparent}" +
            ".syncPill{display:inline-flex;align-items:center;gap:6px;padding:6px 12px;border-radius:999px;background:rgba(63,185,80,.14);border:1px solid rgba(63,185,80,.35);color:#3fb950;font-size:11px;font-weight:700}" +
            ".dot{width:7px;height:7px;border-radius:999px;background:#3fb950;box-shadow:0 0 8px #3fb950}" +
            ".main{flex:1;overflow-y:auto;padding:12px 14px 86px}" +
            ".tab{display:none}.tab.on{display:block}" +
            ".bar{position:fixed;bottom:0;left:0;right:0;display:flex;justify-content:space-around;padding:8px 10px 12px;background:rgba(10,15,26,.94);border-top:1px solid rgba(255,255,255,.09);backdrop-filter:blur(14px);z-index:50}" +
            ".navBtn{flex:1;display:flex;flex-direction:column;align-items:center;gap:3px;padding:7px 4px;border-radius:16px;color:#8b949e;font-size:11px;font-weight:700;transition:.15s}" +
            ".navBtn.on{color:#58a6ff;background:rgba(88,166,255,.14)}" +
            ".card{background:rgba(19,26,40,.82);border:1px solid rgba(255,255,255,.08);border-radius:22px;padding:15px;margin-bottom:12px;box-shadow:0 10px 26px rgba(0,0,0,.42),inset 0 1px 0 rgba(255,255,255,.06)}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;padding:9px 16px;border-radius:999px;background:rgba(56,139,253,.16);border:1px solid rgba(88,166,255,.45);color:#58a6ff;font-weight:700;font-size:13px;text-decoration:none;white-space:nowrap;box-shadow:inset 0 1px 0 rgba(255,255,255,.1)}" +
            ".pill:active{transform:scale(.97)}" +
            ".pill.g{background:rgba(63,185,80,.16);border-color:rgba(63,185,80,.45);color:#3fb950}" +
            ".pill.r{background:rgba(248,81,73,.16);border-color:rgba(248,81,73,.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,.16);border-color:rgba(210,168,255,.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#070b12;border-color:#3fb950}" +
            ".pill.sm{padding:6px 12px;font-size:12px}" +
            "input,textarea,select{width:100%;background:#0a0f1a;border:1px solid #293449;color:#fff;padding:11px 14px;border-radius:16px;margin:5px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff;box-shadow:0 0 0 2px rgba(88,166,255,.18)}" +
            ".av{width:38px;height:38px;border-radius:999px;display:inline-flex;align-items:center;justify-content:center;font-weight:900;color:#070b12;margin-right:10px;flex-shrink:0}" +
            ".cmt{background:rgba(0,0,0,.32);padding:8px 12px;border-radius:14px;margin-top:6px;font-size:13px;display:flex;justify-content:space-between;align-items:center}" +
            ".theater{background:#090e18;border:2px solid #2b3852;border-radius:26px;padding:12px;margin-bottom:12px;box-shadow:0 12px 32px rgba(0,0,0,.65)}" +
            "video{width:100%;max-height:340px;border-radius:18px;background:#000}" +
            ".cap{background:linear-gradient(160deg,#162035,#0c111d);border:2px solid #2a3750;border-radius:26px;padding:12px;margin-bottom:12px;box-shadow:0 10px 26px rgba(0,0,0,.5),inset 0 1px 0 rgba(255,255,255,.08)}" +
            ".scr{height:175px;border-radius:18px;background-color:#0b101b;background-size:cover;background-position:center;border:1px solid rgba(255,255,255,.14);position:relative;overflow:hidden;display:flex;flex-direction:column;justify-content:space-between;padding:10px}" +
            ".crt{position:absolute;inset:0;background:repeating-linear-gradient(0deg,rgba(0,0,0,.22) 0,rgba(0,0,0,.22) 2px,transparent 2px,transparent 5px),radial-gradient(circle,transparent 55%,rgba(0,0,0,.55) 100%);pointer-events:none}" +
            ".orb{width:48px;height:48px;border-radius:999px;background:rgba(248,81,73,.92);color:#fff;display:flex;align-items:center;justify-content:center;font-size:18px;margin:auto;box-shadow:0 0 20px rgba(248,81,73,.7);z-index:2}" +
            ".bdg{background:rgba(7,11,18,.8);border:1px solid rgba(255,255,255,.14);padding:3px 9px;border-radius:999px;font-size:11px;color:#a5d6ff;font-family:monospace;z-index:2}" +
            ".chips{display:flex;gap:6px;overflow-x:auto;padding-bottom:6px;margin-bottom:6px}" +
            ".modal{position:fixed;inset:0;background:rgba(4,7,13,.88);z-index:80;display:none;flex-direction:column;padding:14px}" +
            ".toast{position:fixed;bottom:76px;left:50%;transform:translateX(-50%);background:#162033;border:1px solid #58a6ff;color:#fff;padding:9px 18px;border-radius:999px;font-size:13px;font-weight:600;z-index:99;display:none;box-shadow:0 8px 24px rgba(0,0,0,.65);white-space:nowrap}" +
            "</style></head><body oncontextmenu='return false'>" +

            "<div class='top'>" +
            "<div class='brand'>BlueNet</div>" +
            "<div class='syncPill' onclick='manualSync()'><span id='sDot' class='dot'></span><span id='sTxt'>SYNCING...</span></div>" +
            "</div>" +

            "<div class='main'>" +

            // TAB 1: BLUEGRAM
            "<div id='t_gram' class='tab on'>" +
            "<div class='card' id='lc'>" +
            "<div style='font-weight:800;font-size:16px;margin-bottom:4px'>BlueGram Global Account</div>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:6px'>Sign in from any device—your account, posts, and profile sync everywhere.</div>" +
            "<input id='u' tabindex='1' placeholder='Username (e.g. sanchu)' onkeydown=\"if(event.key==='Enter')p.focus()\">" +
            "<input id='p' tabindex='2' type='password' placeholder='Passcode (Press Enter)' onkeydown=\"if(event.key==='Enter')auth()\">" +
            "<div class='pill g' tabindex='3' onclick='auth()'>Sign In / Create Account</div>" +
            "</div>" +

            "<div class='card' id='pc' style='display:none'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div style='display:flex;align-items:center'><div id='pav' class='av'>U</div><div><b id='ptit'></b> <span id='pbdg' style='font-size:10px;padding:2px 8px;border-radius:999px;background:rgba(88,166,255,.18);color:#58a6ff'></span><div id='pbio' style='color:#8b949e;font-size:12px;margin-top:2px'></div></div></div>" +
            "<div style='display:flex;gap:6px'><div class='pill sm' onclick=\"ep.style.display=ep.style.display==='none'?'block':'none'\">Profile</div><div class='pill r sm' onclick='logout()'>Out</div></div>" +
            "</div>" +
            "<div id='ep' style='display:none;margin-top:10px;padding-top:10px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='dn' placeholder='Display Name'>" +
            "<input id='bg' placeholder='Status Badge (e.g. Creator)'>" +
            "<input id='bi' placeholder='Bio'>" +
            "<select id='cl'><option value='#3fb950'>Emerald Green</option><option value='#58a6ff'>Cyber Blue</option><option value='#ff7b72'>Coral Red</option><option value='#d2a8ff'>Neon Purple</option><option value='#f0883e'>Retro Amber</option></select>" +
            "<div class='pill g sm' onclick='saveProf()'>Save Profile</div>" +
            "</div></div>" +

            "<div class='card'><textarea id='pt' tabindex='4' rows='2' placeholder='Post an update, link, or thought to everyone...'></textarea>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;margin-top:4px'>" +
            "<span style='color:#8b949e;font-size:11px'>Shared across the entire mesh</span>" +
            "<div class='pill g sm' tabindex='5' onclick='pubPost()'>Publish</div>" +
            "</div></div>" +
            "<div id='fd'></div>" +
            "</div>" +

            // TAB 2: BLUETUBE
            "<div id='t_tube' class='tab'>" +
            "<div id='th' class='theater' style='display:none'>" +
            "<video id='pl' controls playsinline></video>" +
            "<h3 id='nt' style='margin:10px 0 4px'></h3>" +
            "<div id='nm' style='color:#3fb950;font-size:12px;font-family:monospace'></div>" +
            "<p id='nd' style='color:#c9d1d9;font-size:13px;margin:6px 0 0;user-select:text'></p>" +
            "</div>" +

            "<div class='card'>" +
            "<div style='font-weight:800;font-size:15px;margin-bottom:4px'>Upload to BlueTube</div>" +
            "<input id='vt' placeholder='Video Title' onkeydown=\"if(event.key==='Enter')vd.focus()\">" +
            "<input id='vd' placeholder='Description (Optional)'>" +
            "<input type='file' id='vf' accept='video/mp4,video/webm'>" +
            "<div class='pill r sm' onclick='upVid()'>Publish Video</div> <span id='vst' style='color:#3fb950;font-size:12px;margin-left:8px'></span>" +
            "</div>" +

            "<div id='em' class='card' style='display:none;border-color:#58a6ff'>" +
            "<div style='font-weight:800;margin-bottom:4px'>Edit Video Details</div>" +
            "<input id='et' placeholder='Title'>" +
            "<textarea id='ed' rows='2' placeholder='Description'></textarea>" +
            "<div class='pill g sm' onclick='saveVidEd()'>Save</div> <div class='pill sm' onclick=\"em.style.display='none'\">Cancel</div>" +
            "</div>" +
            "<div id='vl'></div>" +
            "</div>" +

            // TAB 3: BLUEVAULT (FREE DATA, INFO & FILES)
            "<div id='t_vault' class='tab'>" +
            "<div class='card'>" +
            "<div style='font-weight:800;font-size:15px;margin-bottom:4px'>Share Free Data, Info & Files</div>" +
            "<input id='ft' placeholder='Title (e.g. Offline Study Notes / App APK)'>" +
            "<select id='fc'><option value='Files & APKs'>Files & APKs</option><option value='Info & Guides'>Info & Guides</option><option value='Docs & Study'>Docs & Study</option><option value='Media & Assets'>Media & Assets</option></select>" +
            "<textarea id='fdsc' rows='2' placeholder='Write free info, guide text, or file description...'></textarea>" +
            "<input type='file' id='ff'>" +
            "<div class='pill sm' onclick='pubVault()'>Share to Mesh</div> <span id='fst' style='color:#3fb950;font-size:12px;margin-left:8px'></span>" +
            "</div>" +
            "<input id='vq' placeholder='Search shared files, guides, and data...' oninput='renderVault()'>" +
            "<div class='chips'>" +
            "<div class='pill sm' onclick=\"setVCat('ALL')\">All</div>" +
            "<div class='pill sm' onclick=\"setVCat('Files & APKs')\">Files & APKs</div>" +
            "<div class='pill sm' onclick=\"setVCat('Info & Guides')\">Info & Guides</div>" +
            "<div class='pill sm' onclick=\"setVCat('Docs & Study')\">Docs & Study</div>" +
            "<div class='pill sm' onclick=\"setVCat('Media & Assets')\">Media</div>" +
            "</div>" +
            "<div id='vlist'></div>" +
            "</div>" +

            // TAB 4: BLUETOOLS (SHARED TOOLS & BROADCAST)
            "<div id='t_tools' class='tab'>" +
            "<div class='card'>" +
            "<div style='font-weight:800;font-size:15px;margin-bottom:4px'>Airwave Live Broadcast</div>" +
            "<div style='display:flex;gap:8px'>" +
            "<input id='sh' style='margin:0' placeholder='Instant mesh shout + Enter' onkeydown=\"if(event.key==='Enter')sendShout()\">" +
            "<div class='pill g sm' onclick='sendShout()'>Send</div>" +
            "</div>" +
            "<div id='sl' style='margin-top:8px;max-height:140px;overflow-y:auto;font-size:12px;user-select:text'></div>" +
            "</div>" +

            "<div class='card'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div style='font-weight:800;font-size:15px'>Shared Mesh Mini-Apps</div>" +
            "<div class='pill p sm' onclick=\"tbld.style.display=tbld.style.display==='none'?'block':'none'\">+ New Tool</div>" +
            "</div>" +
            "<div style='color:#8b949e;font-size:12px;margin-top:2px'>Tools created here sync automatically to every phone.</div>" +
            "<div id='tbld' style='display:none;margin-top:10px;padding-top:10px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='tn' placeholder='Tool Name (e.g. Shared Whiteboard)'>" +
            "<input id='td' placeholder='Short description'>" +
            "<textarea id='tc' rows='7' style='font-family:monospace;font-size:11px'><!DOCTYPE html><html><body style='background:#070b12;color:#e6edf3;font-family:sans-serif;padding:14px'><h3>Shared Noticeboard</h3><input id='m' style='width:100%;padding:10px;border-radius:12px;background:#111827;color:#fff;border:1px solid #374151' placeholder='Type note + Enter' onkeydown=\"if(event.key==='Enter')add()\"><div id='l' style='margin-top:12px'></div><script>async function add(){if(!m.value.trim())return;await fetch('_bluedb/tool_notes',{method:'POST',body:JSON.stringify({id:'n_'+Date.now(),t:m.value,updatedAt:Date.now()})});m.value='';ld();}async function ld(){const d=await(await fetch('_bluedb/tool_notes')).json();l.innerHTML=d.slice().reverse().map(x=>'<div style=\"padding:8px;background:#111827;border-radius:10px;margin-bottom:6px\">'+x.t+'</div>').join('');}setInterval(ld,2500);ld();</script></body></html></textarea>" +
            "<div class='pill p sm' onclick='pubTool()'>Publish Tool to All Devices</div>" +
            "</div>" +
            "<div id='tlist' style='margin-top:8px'></div>" +
            "</div>" +
            "</div>" +

            "</div>" +

            // TOOL RUNNER MODAL
            "<div id='tmod' class='modal'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:10px'>" +
            "<b id='tmt' style='font-size:16px'>Tool</b>" +
            "<div class='pill r sm' onclick='closeTool()'>Close</div>" +
            "</div>" +
            "<iframe id='tmf' style='flex:1;width:100%;border:1px solid #2b3852;border-radius:20px;background:#070b12'></iframe>" +
            "</div>" +

            // BOTTOM NAVIGATION BAR
            "<div class='bar'>" +
            "<div id='nb_gram' class='navBtn on' onclick=\"goTab('gram')\"><span style='font-size:17px'>\u2726</span><span>BlueGram</span></div>" +
            "<div id='nb_tube' class='navBtn' onclick=\"goTab('tube')\"><span style='font-size:17px'>\u25B6</span><span>BlueTube</span></div>" +
            "<div id='nb_vault' class='navBtn' onclick=\"goTab('vault')\"><span style='font-size:17px'>\u25C8</span><span>BlueVault</span></div>" +
            "<div id='nb_tools' class='navBtn' onclick=\"goTab('tools')\"><span style='font-size:17px'>\u2699</span><span>BlueTools</span></div>" +
            "</div>" +

            "<div id='toast' class='toast'></div>" +

            "<script>" +
            "let cu=localStorage.getItem('bg_u')||'',myNode='',users=[],posts=[],vids=[],vault=[],tools=[],vCat='ALL',eid='';" +
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2400);}" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'INFO';return b>1048576?(b/1048576).toFixed(1)+' MB':Math.max(1,Math.round(b/1024))+' KB';}" +
            "function goTab(k){['gram','tube','vault','tools'].forEach(x=>{document.getElementById('t_'+x).classList.toggle('on',x===k);document.getElementById('nb_'+x).classList.toggle('on',x===k);});}" +
            "async function manualSync(){sTxt.textContent='SYNCING...';await fetch('/api/sync',{method:'POST'});await syncAll();toast('All databases synced');}" +

            // BLUEGRAM
            "function logout(){cu='';localStorage.removeItem('bg_u');renderProf();renderFeed();toast('Signed out');}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();if(!uv||!pv){toast('Enter username & passcode');return;}users=await(await fetch('_bluedb/users')).json();const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}if(!f)await fetch('_bluedb/users',{method:'POST',body:JSON.stringify({u:uv,p:pv,displayName:uv,badge:'Member',bio:'BlueNet Mesh User',color:'#3fb950',updatedAt:Date.now()})});cu=uv;localStorage.setItem('bg_u',cu);toast('Welcome @'+cu);syncAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Member';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';toast('Profile
