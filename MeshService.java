package com.bluenet.mesh;

import android.app.*;
import android.bluetooth.*;
import android.bluetooth.le.*;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import android.os.IBinder;
import android.net.Uri;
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

    static class Route {
        String domain;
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
    private final List<String> shouts = Collections.synchronizedList(new ArrayList<>());

    private String nodeId;
    private String localDomain;
    private File siteRoot;
    private boolean httpRunning = false;
    private boolean bleRunning = false;

    @Override
    public void onCreate() {
        super.onCreate();
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        new File(siteRoot, "media").mkdirs();
        new File(siteRoot, "_db").mkdirs();
        initIdentity();
        ensureDefaultSites();
        startForegroundNotification("Starting Bluetooth Mesh...");
        startLocalHttpServer();
        startBluetoothMesh();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        if (intent != null && "RESTART_BLE".equals(intent.getAction()) && !bleRunning) {
            startBluetoothMesh();
        }
        return START_STICKY;
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private void startForegroundNotification(String status) {
        NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        if (Build.VERSION.SDK_INT >= 26 && nm != null) {
            NotificationChannel ch = new NotificationChannel(CHANNEL_ID, "BlueNet Mesh Service", NotificationManager.IMPORTANCE_LOW);
            ch.setShowBadge(false);
            nm.createNotificationChannel(ch);
        }
        Intent openIntent = new Intent(this, MainActivity.class);
        PendingIntent pi = PendingIntent.getActivity(this, 0, openIntent,
                Build.VERSION.SDK_INT >= 23 ? PendingIntent.FLAG_IMMUTABLE : 0);

        Notification.Builder nb = (Build.VERSION.SDK_INT >= 26)
                ? new Notification.Builder(this, CHANNEL_ID)
                : new Notification.Builder(this);

        Notification notif = nb.setContentTitle("BlueNet • " + localDomain)
                .setContentText(status)
                .setSmallIcon(R.drawable.favicon)
                .setContentIntent(pi)
                .setOngoing(true)
                .build();
        startForeground(NOTIF_ID, notif);
    }

    private void initIdentity() {
        File idFile = new File(siteRoot, "identity.txt");
        try {
            if (idFile.exists()) {
                String[] lines = new String(readBytes(new FileInputStream(idFile)), StandardCharsets.UTF_8).split("\n");
                if (lines.length >= 2 && !lines[0].trim().isEmpty() && !lines[1].trim().isEmpty()) {
                    nodeId = lines[0].trim();
                    localDomain = lines[1].trim();
                    return;
                }
            }
        } catch (Exception ignored) {}
        nodeId = Integer.toHexString(0x1000 + new Random().nextInt(0xEFFF)).toUpperCase();
        localDomain = "and-" + nodeId.toLowerCase() + ".blue";
        saveIdentity();
    }

    private void saveIdentity() {
        try (FileOutputStream fos = new FileOutputStream(new File(siteRoot, "identity.txt"))) {
            fos.write((nodeId + "\n" + localDomain).getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
    }

    private synchronized void startBluetoothMesh() {
        if (bleRunning) return;
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) return;
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            startForegroundNotification("Turn on Bluetooth to join mesh");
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
                            if (type == 0x02 && !text.equals(localDomain)) {
                                Route prev = routes.get(text);
                                boolean isNew = (prev == null);
                                if (isNew || nextHops <= prev.hops || (System.currentTimeMillis() - prev.ts) > 12000) {
                                    Route r = new Route();
                                    r.domain = text;
                                    r.device = res.getDevice();
                                    r.hops = nextHops;
                                    r.rssi = res.getRssi();
                                    r.ts = System.currentTimeMillis();
                                    routes.put(text, r);
                                    if (isNew) {
                                        startForegroundNotification("Mesh Online • " + routes.size() + " peer(s)");
                                        new Thread(() -> syncWithPeers()).start();
                                    }
                                }
                            } else if (type == 0x01) {
                                shouts.add("{\"sender\":\"" + res.getDevice().getAddress() + "\",\"text\":\"" + esc(text) + "\",\"hops\":" + nextHops + "}");
                                while (shouts.size() > 80) shouts.remove(0);
                            }
                            if (ttl > 1) broadcastBeacon(id, (byte) (ttl - 1), type, (byte) nextHops, text);
                        }
                    }
                });
            }

            bleRunning = true;
            startForegroundNotification("Mesh Online • Scanning for peers");
        } catch (SecurityException e) {
            startForegroundNotification("Grant Bluetooth permissions to connect");
            return;
        }

        new Thread(() -> {
            Random rng = new Random();
            while (bleRunning) {
                int id = 100000 + rng.nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x02, (byte) 0, localDomain);
                try { Thread.sleep(4500); } catch (InterruptedException ignored) {}
            }
        }).start();

        new Thread(() -> {
            while (bleRunning) {
                try {
                    Thread.sleep(7000);
                    long now = System.currentTimeMillis();
                    rxMap.entrySet().removeIf(e -> (now - e.getValue().updated) > 30000);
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
                .setTxPowerLevel(AdvertiseSettings.TX_POWER_HIGH)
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

        String target = new String(raw, 0, nl[0], StandardCharsets.UTF_8).trim().toLowerCase();
        String method = new String(raw, nl[0] + 1, nl[1] - nl[0] - 1, StandardCharsets.UTF_8).trim();
        String path   = new String(raw, nl[1] + 1, nl[2] - nl[1] - 1, StandardCharsets.UTF_8).trim();
        byte[] body   = Arrays.copyOfRange(raw, nl[3] + 1, raw.length);

        byte[] resp;
        if (target.equals(localDomain) || target.equals("local.blue")) {
            String[] mimeOut = new String[]{"text/html"};
            byte[] data = execLocal(method, path, body, mimeOut);
            byte[] hdr = ("200|" + mimeOut[0] + "\n").getBytes(StandardCharsets.UTF_8);
            resp = concat(hdr, data);
        } else {
            Route r = routes.get(target);
            if (r == null) {
                resp = ("502|text/html\n<h2>No route to " + target + "</h2>").getBytes(StandardCharsets.UTF_8);
            } else {
                String[] mimeOut = new String[]{"text/html"};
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
                            future.complete("Peer disconnected".getBytes(StandardCharsets.UTF_8));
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
                    if (svc == null) { future.complete("Service missing".getBytes(StandardCharsets.UTF_8)); return; }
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
            return ("Permission error: " + e.getMessage()).getBytes(StandardCharsets.UTF_8);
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
            return ("Relay timeout: " + e.getMessage()).getBytes(StandardCharsets.UTF_8);
        }
    }

    // --- Shared Mesh CRDT Database Merge ---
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
        return "{\"users\":" + readDbRaw("users") + ",\"posts\":" + readDbRaw("posts") + ",\"videos\":" + readDbRaw("videos") + "}";
    }

    private void mergeMeshBundle(String bundle) {
        if (bundle == null || !bundle.startsWith("{")) return;
        writeDbRaw("users", mergeCollectionJson(readDbRaw("users"), extractTopLevelArray(bundle, "users"), "u"));
        writeDbRaw("posts", mergeCollectionJson(readDbRaw("posts"), extractTopLevelArray(bundle, "posts"), "id"));
        writeDbRaw("videos", mergeCollectionJson(readDbRaw("videos"), extractTopLevelArray(bundle, "videos"), "id"));
    }

    private void syncWithPeers() {
        if (routes.isEmpty()) return;
        byte[] myBundle = buildMeshBundle().getBytes(StandardCharsets.UTF_8);
        for (Route r : routes.values()) {
            try {
                String[] mime = new String[]{"application/json"};
                byte[] res = forwardGatt(r.device, r.domain, "POST", "/_mesh/sync", myBundle, mime);
                mergeMeshBundle(new String(res, StandardCharsets.UTF_8));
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

            if (rel.equals("api/state")) {
                mimeOut[0] = "application/json";
                StringBuilder sb = new StringBuilder("{\"nodeId\":\"" + nodeId + "\",\"domain\":\"" + localDomain + "\",\"bleActive\":" + bleRunning + ",\"routes\":[");
                boolean f = true;
                for (Route r : routes.values()) {
                    if (!f) sb.append(",");
                    f = false;
                    sb.append("{\"domain\":\"").append(esc(r.domain)).append("\",\"hops\":").append(r.hops).append(",\"rssi\":").append(r.rssi).append("}");
                }
                sb.append("],\"messages\":[").append(String.join(",", shouts)).append("],\"apps\":[");
                File[] hf = siteRoot.listFiles((dir, name) -> name.endsWith(".html"));
                f = true;
                if (hf != null) {
                    for (File x : hf) {
                        if (!f) sb.append(",");
                        f = false;
                        sb.append("\"").append(esc(x.getName())).append("\"");
                    }
                }
                sb.append("]}");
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
                    new Thread(() -> syncWithPeers()).start();
                    return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                }
                return readDbRaw(col).getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_delete_media") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String fname = new File(new String(body, StandardCharsets.UTF_8).trim()).getName();
                File f = new File(new File(siteRoot, "media"), fname);
                if (f.exists()) f.delete();
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            if (rel.equals("_upload") && "POST".equals(method)) {
                mimeOut[0] = "application/json";
                String name = "item_" + System.currentTimeMillis() + ".bin", folder = "";
                for (String kv : query.split("&")) {
                    if (kv.startsWith("name=")) name = new File(Uri.decode(kv.substring(5))).getName();
                    if (kv.startsWith("folder=")) folder = kv.substring(7).replaceAll("[^a-zA-Z0-9_-]", "");
                }
                File dir = folder.isEmpty() ? siteRoot : new File(siteRoot, folder);
                dir.mkdirs();
                try (FileOutputStream fos = new FileOutputStream(new File(dir, name))) { fos.write(body); }
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }

            File target = new File(siteRoot, rel.replace("..", ""));
            if (target.exists() && target.isFile()) {
                mimeOut[0] = rel.endsWith(".mp4") ? "video/mp4"
                           : rel.endsWith(".webm") ? "video/webm"
                           : rel.endsWith(".json") ? "application/json"
                           : "text/html; charset=utf-8";
                return readBytes(new FileInputStream(target));
            }
        } catch (Exception ignored) {}
        mimeOut[0] = "text/html; charset=utf-8";
        return ("<h2>404 - Page not found on " + localDomain + "</h2>").getBytes(StandardCharsets.UTF_8);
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
            } else if (url.startsWith("/api/domain") && "POST".equals(method)) {
                String d = new String(body, StandardCharsets.UTF_8).trim().toLowerCase().replaceAll("[^a-z0-9.-]", "");
                if (!d.endsWith(".blue")) d += ".blue";
                if (d.length() > 17) d = d.substring(0, 12) + ".blue";
                localDomain = d;
                saveIdentity();
                startForegroundNotification("Mesh Online • " + routes.size() + " peer(s)");
                int id = 100000 + new Random().nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x02, (byte) 0, localDomain);
                mime[0] = "application/json";
                resp = ("{\"domain\":\"" + localDomain + "\"}").getBytes(StandardCharsets.UTF_8);
            } else if (url.startsWith("/api/broadcast") && "POST".equals(method)) {
                String txt = new String(body, StandardCharsets.UTF_8).trim();
                int id = 100000 + new Random().nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x01, (byte) 0, txt);
                shouts.add("{\"sender\":\"" + localDomain + "\",\"text\":\"" + esc(txt) + "\",\"hops\":0}");
                mime[0] = "application/json";
                resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            } else if (url.startsWith("/surf/")) {
                String rest = url.substring(6);
                int sl = rest.indexOf('/');
                String dom = (sl >= 0 ? rest.substring(0, sl) : rest).toLowerCase();
                String sub = (sl >= 0 ? rest.substring(sl) : "/index.html");
                if (dom.equals(localDomain) || dom.equals("local.blue")) {
                    resp = execLocal(method, sub, body, mime);
                } else {
                    Route r = routes.get(dom);
                    resp = (r == null)
                            ? ("<h2>Domain " + dom + " not reachable in mesh</h2>").getBytes(StandardCharsets.UTF_8)
                            : forwardGatt(r.device, dom, method, sub, body, mime);
                }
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

    private void ensureDefaultSites() {
        String sharedCss =
            "*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}" +
            "body{margin:0;min-height:100dvh;font-family:system-ui,-apple-system,sans-serif;background:radial-gradient(circle at 15% 10%,#111c33,#070b12 60%);color:#e6edf3;padding:14px;user-select:none}" +
            ".nav{display:flex;gap:8px;overflow-x:auto;padding-bottom:6px;margin-bottom:10px}" +
            ".pill{display:inline-flex;align-items:center;justify-content:center;padding:9px 16px;border-radius:999px;background:rgba(56,139,253,0.16);border:1px solid rgba(88,166,255,0.45);color:#58a6ff;font-weight:600;font-size:13px;text-decoration:none;white-space:nowrap;box-shadow:inset 0 1px 0 rgba(255,255,255,0.12)}" +
            ".pill:active{transform:scale(0.97)}" +
            ".pill.g{background:rgba(63,185,80,0.16);border-color:rgba(63,185,80,0.45);color:#3fb950}" +
            ".pill.r{background:rgba(248,81,73,0.16);border-color:rgba(248,81,73,0.45);color:#ff7b72}" +
            ".pill.p{background:rgba(210,168,255,0.16);border-color:rgba(210,168,255,0.45);color:#d2a8ff}" +
            ".pill.liked{background:#3fb950;color:#070b12;border-color:#3fb950}" +
            ".card{background:rgba(20,27,40,0.78);border:1px solid rgba(255,255,255,0.09);border-radius:22px;padding:16px;margin-top:12px;box-shadow:0 10px 28px rgba(0,0,0,0.45),inset 0 1px 0 rgba(255,255,255,0.06)}" +
            "input,textarea,select{width:100%;background:#0b101b;border:1px solid #2b3548;color:#fff;padding:11px 15px;border-radius:16px;margin:6px 0;font-size:14px;outline:none;font-family:inherit}" +
            "input:focus,textarea:focus{border-color:#58a6ff;box-shadow:0 0 0 2px rgba(88,166,255,0.2)}" +
            ".toast{position:fixed;bottom:18px;left:50%;transform:translateX(-50%);background:#161f30;border:1px solid #58a6ff;color:#fff;padding:10px 20px;border-radius:999px;font-size:13px;z-index:999;display:none;box-shadow:0 8px 24px rgba(0,0,0,0.6)}";

        String toastJs =
            "function toast(m){const t=document.getElementById('toast');t.textContent=m;t.style.display='block';clearTimeout(window._tt);window._tt=setTimeout(()=>t.style.display='none',2400);}";

        // 1. Mesh Hub & .blue Browser (index.html)
        String indexHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "</style></head><body oncontextmenu='return false'>" +
            "<div class='nav'>" +
            "<a class='pill g' href='social.html'>BlueGram</a>" +
            "<a class='pill r' href='bluetube.html'>BlueTube</a>" +
            "<a class='pill p' href='studio.html'>App Studio</a>" +
            "<div class='pill' onclick=\"fetch('/api/sync',{method:'POST'}).then(()=>{toast('Mesh synced');load();})\">Sync Mesh</div>" +
            "</div>" +
            "<div class='card' style='margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div><div style='font-size:11px;color:#8b949e;letter-spacing:1px'>ACTIVE BLUETOOTH NODE</div><div id='dom' style='font-size:18px;font-weight:800;color:#3fb950'>...</div></div>" +
            "<div id='bleBadge' style='font-size:11px;padding:5px 11px;border-radius:999px;background:rgba(63,185,80,.15);color:#3fb950'>BLE ACTIVE</div>" +
            "</div>" +
            "<div style='display:flex;gap:8px;margin-top:10px'>" +
            "<input id='u' tabindex='1' style='margin:0' placeholder='Surf .blue domain (e.g. sanchar.blue)' onkeydown=\"if(event.key==='Enter')surf()\">" +
            "<div class='pill' tabindex='2' onclick='surf()'>Surf</div>" +
            "</div></div>" +
            "<div class='card'><b>Claim Custom .blue Domain</b>" +
            "<div style='display:flex;gap:8px;margin-top:6px'>" +
            "<input id='nd' tabindex='3' style='margin:0' placeholder='e.g. sanchar.blue' onkeydown=\"if(event.key==='Enter')claim()\">" +
            "<div class='pill g' tabindex='4' onclick='claim()'>Claim</div>" +
            "</div></div>" +
            "<div class='card'><b>Discovered Mesh Nodes (1–7 Hops)</b><div id='rt' style='margin-top:6px'></div></div>" +
            "<div class='card'><b>Airwave Shoutbox (17B BLE Beacon)</b>" +
            "<div style='display:flex;gap:8px;margin-top:6px'>" +
            "<input id='sh' tabindex='5' style='margin:0' placeholder='Broadcast across hops + Enter' onkeydown=\"if(event.key==='Enter')shout()\">" +
            "<div class='pill' tabindex='6' onclick='shout()'>Send</div>" +
            "</div><div id='sl' style='margin-top:10px;max-height:220px;overflow-y:auto;font-size:13px;user-select:text'></div></div>" +
            "<div id='toast' class='toast'></div>" +
            "<script>" + toastJs +
            "function surf(){let v=u.value.trim().toLowerCase();if(!v)return;if(!v.includes('.'))v+='.blue';location.href='/surf/'+v+(v.includes('/')?'':'/index.html');}" +
            "async function claim(){if(!nd.value.trim())return;const r=await(await fetch('/api/domain',{method:'POST',body:nd.value})).json();nd.value='';toast('Claimed '+r.domain);load();}" +
            "async function shout(){if(!sh.value.trim())return;await fetch('/api/broadcast',{method:'POST',body:sh.value});sh.value='';toast('Broadcast sent');load();}" +
            "async function load(){const d=await(await fetch('/api/state')).json();dom.textContent=d.domain;" +
            "bleBadge.textContent=d.bleActive?'BLE MESH LIVE':'ENABLE BLUETOOTH';bleBadge.style.color=d.bleActive?'#3fb950':'#ff7b72';" +
            "rt.innerHTML=d.routes.length?d.routes.map(r=>`<div style='padding:10px;background:rgba(255,255,255,.03);border-radius:14px;margin-top:8px'><b>${r.domain}</b> <small style='color:#8b949e'>(${r.hops} hop &bull; ${r.rssi} dBm)</small><div style='margin-top:6px;display:flex;gap:6px;flex-wrap:wrap'><a class='pill' href='/surf/${r.domain}/index.html'>Site</a><a class='pill g' href='/surf/${r.domain}/social.html'>BlueGram</a><a class='pill r' href='/surf/${r.domain}/bluetube.html'>BlueTube</a></div></div>`).join(''):'<div style=\"color:#8b949e;font-size:13px;margin-top:6px\">Scanning nearby phones...</div>';" +
            "sl.innerHTML=d.messages.slice().reverse().map(m=>`<div style='padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06)'><b>${m.sender} (${m.hops}h):</b> ${m.text}</div>`).join('');}" +
            "setInterval(load,2500);load();</script></body></html>";

        // 2. BlueGram Shared Social Platform (social.html)
        String socialHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".av{display:inline-flex;align-items:center;justify-content:center;width:36px;height:36px;border-radius:999px;font-weight:800;color:#070b12;margin-right:10px;flex-shrink:0}" +
            ".cmt{background:rgba(0,0,0,.32);padding:8px 12px;border-radius:14px;margin-top:6px;font-size:13px;display:flex;justify-content:space-between;align-items:center}" +
            "</style></head><body oncontextmenu='return false'>" +
            "<div class='nav'>" +
            "<a class='pill' href='index.html'>&larr; Hub</a>" +
            "<a class='pill r' href='bluetube.html'>BlueTube</a>" +
            "<div class='pill g' onclick=\"fetch('/api/sync',{method:'POST'}).then(()=>{toast('Feed synced');loadAll();})\">Sync Feed</div>" +
            "</div>" +
            "<div class='card' id='lc' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px'>BlueGram Global Account</h3>" +
            "<div style='color:#8b949e;font-size:12px;margin-bottom:6px'>Works across every device on the Bluetooth mesh.</div>" +
            "<input id='u' tabindex='1' placeholder='Username (e.g. sanchu)' onkeydown=\"if(event.key==='Enter')p.focus()\">" +
            "<input id='p' tabindex='2' type='password' placeholder='Passcode (Press Enter)' onkeydown=\"if(event.key==='Enter')auth()\">" +
            "<div class='pill g' tabindex='3' onclick='auth()'>Sign In / Register</div>" +
            "</div>" +
            "<div class='card' id='pc' style='display:none;margin-top:0'>" +
            "<div style='display:flex;justify-content:space-between;align-items:center'>" +
            "<div style='display:flex;align-items:center'><div id='pav' class='av'>U</div><div><b id='ptit'></b> <span id='pbdg' style='font-size:11px;padding:2px 8px;border-radius:999px;background:rgba(88,166,255,.18);color:#58a6ff'></span><div id='pbio' style='color:#8b949e;font-size:12px;margin-top:2px'></div></div></div>" +
            "<div style='display:flex;gap:6px'><div class='pill' onclick=\"ep.style.display=ep.style.display==='none'?'block':'none'\">Edit</div><div class='pill r' onclick='logout()'>Out</div></div>" +
            "</div>" +
            "<div id='ep' style='display:none;margin-top:10px;padding-top:10px;border-top:1px solid rgba(255,255,255,.08)'>" +
            "<input id='dn' placeholder='Display Name'>" +
            "<input id='bg' placeholder='Status Badge (e.g. Mesh Architect)'>" +
            "<input id='bi' placeholder='Bio'>" +
            "<select id='cl'><option value='#3fb950'>Emerald Green</option><option value='#58a6ff'>Cyber Blue</option><option value='#ff7b72'>Coral Red</option><option value='#d2a8ff'>Neon Purple</option><option value='#f0883e'>Retro Amber</option></select>" +
            "<div class='pill g' onclick='saveProf()'>Save Profile</div>" +
            "</div></div>" +
            "<div class='card'><textarea id='pt' tabindex='4' rows='3' placeholder='Share a post with the mesh...'></textarea>" +
            "<div class='pill g' tabindex='5' onclick='pub()'>Publish Post</div></div>" +
            "<div id='fd'></div>" +
            "<div id='toast' class='toast'></div>" +
            "<script>" + toastJs +
            "let cu=localStorage.getItem('bg_u')||'',users=[],posts=[];" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function logout(){cu='';localStorage.removeItem('bg_u');renderProf();renderFeed();toast('Signed out');}" +
            "async function auth(){const uv=u.value.trim().toLowerCase(),pv=p.value.trim();if(!uv||!pv){toast('Enter username & passcode');return;}users=await(await fetch('_bluedb/users')).json();const f=users.find(x=>x.u===uv);if(f&&f.p!==pv){toast('Wrong passcode for @'+uv);return;}if(!f)await fetch('_bluedb/users',{method:'POST',body:JSON.stringify({u:uv,p:pv,displayName:uv,badge:'Explorer',bio:'BlueNet Mesh Member',color:'#3fb950',updatedAt:Date.now()})});cu=uv;localStorage.setItem('bg_u',cu);toast('Welcome @'+cu);loadAll();}" +
            "async function saveProf(){const f=users.find(x=>x.u===cu);if(!f)return;f.displayName=dn.value.trim()||cu;f.badge=bg.value.trim()||'Explorer';f.bio=bi.value.trim();f.color=cl.value;f.updatedAt=Date.now();await fetch('_bluedb/users',{method:'POST',body:JSON.stringify(f)});ep.style.display='none';toast('Profile updated');loadAll();}" +
            "function renderProf(){lc.style.display=cu?'none':'block';pc.style.display=cu?'block':'none';if(!cu)return;const f=users.find(x=>x.u===cu)||{displayName:cu,badge:'Explorer',bio:'',color:'#3fb950'};pav.style.background=f.color||'#3fb950';pav.textContent=(f.displayName||cu)[0].toUpperCase();ptit.textContent=(f.displayName||cu)+' (@'+cu+')';pbdg.textContent=f.badge||'Explorer';pbio.textContent=f.bio||'';dn.value=f.displayName||cu;bg.value=f.badge||'';bi.value=f.bio||'';cl.value=f.color||'#3fb950';}" +
            "async function pub(){if(!cu){toast('Sign in first');u.focus();return;}if(!pt.value.trim())return;await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify({id:'p_'+Date.now()+'_'+Math.floor(Math.random()*9999),author:cu,text:pt.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'}),likes:[],comments:[],deleted:false,updatedAt:Date.now()})});pt.value='';toast('Post published');loadAll();}" +
            "async function likeP(id){if(!cu){toast('Sign in to like');return;}const p=posts.find(x=>x.id===id);if(!p)return;p.likes=p.likes||[];const i=p.likes.indexOf(cu);i>=0?p.likes.splice(i,1):p.likes.push(cu);p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});loadAll();}" +
            "async function cmtP(id){if(!cu){toast('Sign in to comment');return;}const inp=document.getElementById('ci_'+id);if(!inp.value.trim())return;const p=posts.find(x=>x.id===id);p.comments=p.comments||[];p.comments.push({cid:'c_'+Date.now(),author:cu,text:inp.value.trim(),time:new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'})});p.updatedAt=Date.now();inp.value='';await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});loadAll();}" +
            "async function delCmt(pid,cid){const p=posts.find(x=>x.id===pid);if(!p||!p.comments)return;p.comments=p.comments.filter(c=>!(c.cid===cid&&c.author===cu));p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});loadAll();}" +
            "async function delP(id){const p=posts.find(x=>x.id===id);if(!p||p.author!==cu)return;p.deleted=true;p.updatedAt=Date.now();await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify(p)});toast('Post deleted');loadAll();}" +
            "function renderFeed(){fd.innerHTML=posts.slice().reverse().filter(p=>!p.deleted).map(p=>{const um=users.find(x=>x.u===p.author)||{displayName:p.author,badge:'',color:'#58a6ff'};const lk=(p.likes||[]).includes(cu);return `<div class='card'><div style='display:flex;align-items:center'><div class='av' style='background:${um.color||'#58a6ff'}'>${(um.displayName||p.author)[0].toUpperCase()}</div><div><b>${esc(um.displayName||p.author)}</b> ${um.badge?`<span style='font-size:10px;padding:2px 7px;border-radius:999px;background:rgba(255,255,255,.08);color:#a5d6ff'>${esc(um.badge)}</span>`:''}<div style='color:#8b949e;font-size:12px'>@${esc(p.author)} &bull; ${esc(p.time)}</div></div></div><p style='margin:10px 0;font-size:15px;line-height:1.45;user-select:text'>${esc(p.text)}</p><div style='display:flex;gap:8px'><div class='pill ${lk?'liked':''}' onclick=\"likeP('${p.id}')\">\u2665 ${(p.likes||[]).length}</div>${p.author===cu?`<div class='pill r' onclick=\"delP('${p.id}')\">Delete</div>`:''}</div>${(p.comments||[]).map(c=>`<div class='cmt'><span><b>@${esc(c.author)}:</b> ${esc(c.text)}</span>${c.author===cu?`<span style='color:#ff7b72;font-weight:700;padding-left:8px' onclick=\"delCmt('${p.id}','${c.cid}')\">\u2715</span>`:''}</div>`).join('')}<div style='display:flex;gap:6px;margin-top:8px'><input id='ci_${p.id}' style='margin:0' placeholder='Comment + Enter' onkeydown=\"if(event.key==='Enter')cmtP('${p.id}')\"><div class='pill' onclick=\"cmtP('${p.id}')\">Send</div></div></div>`;}).join('')||'<div class=\"card\" style=\"color:#8b949e\">No posts on the mesh yet.</div>';}" +
            "async function loadAll(){users=await(await fetch('_bluedb/users')).json();posts=await(await fetch('_bluedb/posts')).json();renderProf();renderFeed();}" +
            "setInterval(loadAll,4000);loadAll();</script></body></html>";

        // 3. BlueTube Capsulated Retro Video Platform (bluetube.html)
        String tubeHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss +
            ".theater{background:#090e18;border:2px solid #2b3852;border-radius:26px;padding:14px;margin-top:10px;box-shadow:0 12px 32px rgba(0,0,0,.65)}" +
            "video{width:100%;max-height:360px;border-radius:18px;background:#000}" +
            ".cap{background:linear-gradient(160deg,#161f32,#0c111c);border:2px solid #2a364e;border-radius:26px;padding:12px;margin-top:14px;box-shadow:0 10px 26px rgba(0,0,0,.5),inset 0 1px 0 rgba(255,255,255,.08)}" +
            ".scr{height:175px;border-radius:18px;background-color:#0b101b;background-size:cover;background-position:center;border:1px solid rgba(255,255,255,.14);position:relative;overflow:hidden;display:flex;flex-direction:column;justify-content:space-between;padding:10px}" +
            ".crt{position:absolute;inset:0;background:repeating-linear-gradient(0deg,rgba(0,0,0,.22) 0,rgba(0,0,0,.22) 2px,transparent 2px,transparent 5px),radial-gradient(circle,transparent 55%,rgba(0,0,0,.55) 100%);pointer-events:none}" +
            ".orb{width:48px;height:48px;border-radius:999px;background:rgba(248,81,73,.92);color:#fff;display:flex;align-items:center;justify-content:center;font-size:18px;margin:auto;box-shadow:0 0 20px rgba(248,81,73,.7);z-index:2}" +
            ".bdg{background:rgba(7,11,18,.78);border:1px solid rgba(255,255,255,.15);padding:3px 9px;border-radius:999px;font-size:11px;color:#a5d6ff;font-family:monospace;z-index:2}" +
            "</style></head><body oncontextmenu='return false'>" +
            "<div class='nav'>" +
            "<a class='pill' href='index.html'>&larr; Hub</a>" +
            "<a class='pill g' href='social.html'>BlueGram</a>" +
            "<div class='pill r' onclick=\"fetch('/api/sync',{method:'POST'}).then(()=>{toast('Catalog synced');ld();})\">Sync Videos</div>" +
            "</div>" +
            "<div id='th' class='theater' style='display:none'>" +
            "<video id='pl' controls playsinline></video>" +
            "<h3 id='nt' style='margin:10px 0 4px'></h3>" +
            "<div id='nm' style='color:#3fb950;font-size:12px;font-family:monospace'></div>" +
            "<p id='nd' style='color:#c9d1d9;font-size:13px;margin:6px 0 0;user-select:text'></p>" +
            "</div>" +
            "<div class='card' style='margin-top:0'>" +
            "<h3 style='margin:0 0 6px'>Publish to BlueTube</h3>" +
            "<input id='vt' tabindex='1' placeholder='Video Title' onkeydown=\"if(event.key==='Enter')vd.focus()\">" +
            "<input id='vd' tabindex='2' placeholder='Description (Optional)'>" +
            "<input type='file' id='vf' accept='video/mp4,video/webm'>" +
            "<div class='pill r' onclick='up()'>Publish Video</div> <span id='st' style='color:#3fb950;font-size:12px;margin-left:8px'></span>" +
            "</div>" +
            "<div id='em' class='card' style='display:none;border-color:#58a6ff'>" +
            "<h4 style='margin:0 0 6px'>Edit Video Details</h4>" +
            "<input id='et' placeholder='Title'>" +
            "<textarea id='ed' rows='2' placeholder='Description'></textarea>" +
            "<div class='pill g' onclick='saveEd()'>Save</div> <div class='pill' onclick=\"em.style.display='none'\">Cancel</div>" +
            "</div>" +
            "<div id='vl'></div>" +
            "<div id='toast' class='toast'></div>" +
            "<script>" + toastJs +
            "let cu=localStorage.getItem('bg_u')||'guest',myDom='',vids=[],eid='';" +
            "function esc(s){return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}" +
            "function fmtSz(b){if(!b)return 'VHS';return b>1048576?(b/1048576).toFixed(1)+'MB':Math.round(b/1024)+'KB';}" +
            "function captureThumb(file){return new Promise(res=>{try{const v=document.createElement('video');v.muted=true;v.playsInline=true;v.src=URL.createObjectURL(file);v.onloadeddata=()=>{v.currentTime=Math.min(0.6,(v.duration||1)/3);};v.onseeked=()=>{const c=document.createElement('canvas');c.width=320;c.height=180;c.getContext('2d').drawImage(v,0,0,320,180);const url=c.toDataURL('image/jpeg',0.62);URL.revokeObjectURL(v.src);res(url);};v.onerror=()=>res('');setTimeout(()=>res(''),3500);}catch(e){res('');}});}" +
            "async function up(){const f=vf.files[0];if(!f){toast('Choose a video first');return;}st.textContent='Capturing frame & uploading...';const thumb=await captureThumb(f);const fn=Date.now()+'_'+f.name.replace(/[^a-zA-Z0-9._-]/g,'_');await fetch('_upload?folder=media&name='+encodeURIComponent(fn),{method:'POST',body:f});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify({id:'v_'+Date.now()+'_'+Math.floor(Math.random()*9999),fileName:fn,owner:cu,title:vt.value.trim()||f.name,description:vd.value.trim()||'Streamed over Bluetooth Mesh',sizeBytes:f.size,thumb:thumb,hostDomain:myDom,deleted:false,updatedAt:Date.now()})});vt.value='';vd.value='';vf.value='';st.textContent='';toast('Published to BlueTube');ld();}" +
            "function playV(id){const v=vids.find(x=>x.id===id);if(!v)return;th.style.display='block';pl.src='/surf/'+encodeURIComponent(v.hostDomain)+'/media/'+encodeURIComponent(v.fileName);pl.play();nt.textContent=v.title;nm.textContent='@'+v.owner+' \u2022 '+v.hostDomain+' \u2022 '+fmtSz(v.sizeBytes);nd.textContent=v.description||'';window.scrollTo({top:0,behavior:'smooth'});}" +
            "function openEd(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;eid=id;et.value=v.title;ed.value=v.description||'';em.style.display='block';et.focus();}" +
            "async function saveEd(){const v=vids.find(x=>x.id===eid);if(!v||v.owner!==cu)return;v.title=et.value.trim()||v.fileName;v.description=ed.value.trim();v.updatedAt=Date.now();em.style.display='none';await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video updated');ld();}" +
            "async function delV(id){const v=vids.find(x=>x.id===id);if(!v||v.owner!==cu)return;v.deleted=true;v.updatedAt=Date.now();if(v.hostDomain===myDom)await fetch('_delete_media',{method:'POST',body:v.fileName});await fetch('_bluedb/videos',{method:'POST',body:JSON.stringify(v)});toast('Video deleted');ld();}" +
            "async function ld(){myDom=(await(await fetch('api/state')).json()).domain;vids=await(await fetch('_bluedb/videos')).json();vl.innerHTML=vids.slice().reverse().filter(v=>!v.deleted).map(v=>`<div class='cap'><div class='scr' style=\"${v.thumb?`background-image:url('${v.thumb}')`:'background-image:radial-gradient(circle at 30% 30%,#273859,#0c111b)'}\" onclick=\"playV('${v.id}')\"><div class='crt'></div><div style='display:flex;justify-content:space-between'><span class='bdg'>BLUETUBE RETRO</span><span class='bdg'>${fmtSz(v.sizeBytes)}</span></div><div class='orb'>\u25B6</div><div style='display:flex;justify-content:space-between'><span class='bdg'>@${esc(v.owner)}</span><span class='bdg'>${esc(v.hostDomain)}</span></div></div><h4 style='margin:10px 0 4px' onclick=\"playV('${v.id}')\">${esc(v.title)}</h4><div style='color:#8b949e;font-size:13px'>${esc(v.description)}</div>${v.owner===cu?`<div style='margin-top:8px;display:flex;gap:8px'><div class='pill' style='padding:6px 14px;font-size:12px' onclick=\"openEd('${v.id}')\">Edit</div><div class='pill r' style='padding:6px 14px;font-size:12px' onclick=\"delV('${v.id}')\">Delete</div></div>`:''}</div>`).join('')||'<div class=\"card\" style=\"color:#8b949e\">No videos on BlueTube yet.</div>';}" +
            "setInterval(ld,4500);ld();</script></body></html>";

        // 4. Mini-App Studio (studio.html)
        String studioHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
            "<style>" + sharedCss + "textarea{font-family:monospace;font-size:12px}</style></head><body oncontextmenu='return false'>" +
            "<div class='nav'><a class='pill' href='index.html'>&larr; Hub</a></div>" +
            "<div class='card' style='margin-top:0'><h3 style='margin:0 0 6px'>Deploy Custom .blue App</h3>" +
            "<input id='fn' value='chatroom.html' placeholder='filename.html'>" +
            "<textarea id='cd' rows='12'><!DOCTYPE html><html><body style='background:#070b12;color:#fff;font-family:sans-serif;padding:16px'><h3>Mesh Room</h3><input id='m' placeholder='Message + Enter' onkeydown=\"if(event.key==='Enter')send()\"><div id='b'></div><script>async function send(){await fetch('_bluedb/room',{method:'POST',body:JSON.stringify({id:'r_'+Date.now(),m:m.value,updatedAt:Date.now()})});m.value='';ld();}async function ld(){const d=await(await fetch('_bluedb/room')).json();b.innerHTML=d.map(x=>'<div>'+x.m+'</div>').join('');}setInterval(ld,2000);ld();</script></body></html></textarea>" +
            "<div class='pill p' onclick='pub()'>Deploy to My Node</div> <span id='out' style='font-size:13px;margin-left:8px'></span></div>" +
            "<script>async function pub(){const n=fn.value.trim()||'app.html';await fetch('_upload?name='+encodeURIComponent(n),{method:'POST',body:cd.value});out.innerHTML='Live: <a style=\"color:#58a6ff\" href=\"'+n+'\">/'+n+'</a>';}</script></body></html>";

        writeTextFile(new File(siteRoot, "index.html"), indexHtml);
        writeTextFile(new File(siteRoot, "social.html"), socialHtml);
        writeTextFile(new File(siteRoot, "bluetube.html"), tubeHtml);
        writeTextFile(new File(siteRoot, "studio.html"), studioHtml);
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
