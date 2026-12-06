package com.bluenet.mesh;

import android.Manifest;
import android.app.Activity;
import android.bluetooth.*;
import android.bluetooth.le.*;
import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.webkit.*;
import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

public class MainActivity extends Activity {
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
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    private BluetoothAdapter adapter;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private BluetoothGattServer gattServer;
    private BluetoothGattCharacteristic respChar;
    private final AdvertiseCallback advCallback = new AdvertiseCallback() {};

    private final Set<Integer> seenBeacons = Collections.synchronizedSet(new HashSet<>());
    private final Map<String, Route> routes = new ConcurrentHashMap<>();
    private final Map<Integer, Assembly> rxMap = new ConcurrentHashMap<>();
    private final Map<String, Integer> peerMtu = new ConcurrentHashMap<>();
    private final List<String> shouts = Collections.synchronizedList(new ArrayList<>());

    private String nodeId;
    private String localDomain;
    private File siteRoot;
    private WebView webView;
    private ValueCallback<Uri[]> fileCallback;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        siteRoot = new File(getFilesDir(), "BlueNet_Sites");
        new File(siteRoot, "media").mkdirs();
        new File(siteRoot, "_db").mkdirs();
        initIdentity();
        ensureDefaultSites();

        webView = new WebView(this);
        WebSettings ws = webView.getSettings();
        ws.setJavaScriptEnabled(true);
        ws.setDomStorageEnabled(true);
        ws.setAllowFileAccess(true);
        webView.setWebViewClient(new WebViewClient());
        webView.setWebChromeClient(new WebChromeClient() {
            @Override
            public boolean onShowFileChooser(WebView v, ValueCallback<Uri[]> cb, FileChooserParams p) {
                fileCallback = cb;
                startActivityForResult(p.createIntent(), 202);
                return true;
            }
        });
        setContentView(webView);

        startLocalHttpServer();
        webView.loadUrl("http://127.0.0.1:8848/");
        requestBlePermissions();
    }

    @Override
    protected void onActivityResult(int req, int res, Intent data) {
        if (req == 202 && fileCallback != null) {
            fileCallback.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(res, data));
            fileCallback = null;
        }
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

    private void requestBlePermissions() {
        List<String> p = new ArrayList<>();
        if (Build.VERSION.SDK_INT >= 31) {
            p.add(Manifest.permission.BLUETOOTH_SCAN);
            p.add(Manifest.permission.BLUETOOTH_ADVERTISE);
            p.add(Manifest.permission.BLUETOOTH_CONNECT);
        }
        p.add(Manifest.permission.ACCESS_FINE_LOCATION);
        requestPermissions(p.toArray(new String[0]), 101);
    }

    @Override
    public void onRequestPermissionsResult(int req, String[] perms, int[] res) {
        startBluetoothMesh();
    }

    private void startBluetoothMesh() {
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        if (bm == null) return;
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) return;

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();

        try {
            gattServer = bm.openGattServer(this, new BluetoothGattServerCallback() {
                @Override
                public void onMtuChanged(BluetoothDevice d, int mtu) {
                    peerMtu.put(d.getAddress(), mtu);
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
                                Route r = new Route();
                                r.domain = text;
                                r.device = res.getDevice();
                                r.hops = nextHops;
                                r.rssi = res.getRssi();
                                r.ts = System.currentTimeMillis();
                                routes.put(text, r);
                            } else if (type == 0x01) {
                                shouts.add("{\"sender\":\"" + res.getDevice().getAddress() + "\",\"text\":\"" + esc(text) + "\",\"hops\":" + nextHops + "}");
                            }
                            if (ttl > 1) broadcastBeacon(id, (byte) (ttl - 1), type, (byte) nextHops, text);
                        }
                    }
                });
            }
        } catch (SecurityException ignored) {}

        new Thread(() -> {
            Random rng = new Random();
            while (true) {
                int id = 100000 + rng.nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x02, (byte) 0, localDomain);
                try { Thread.sleep(4500); } catch (InterruptedException ignored) {}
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

    private void handleGattRequest(BluetoothDevice caller, int reqId, byte[] raw) {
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
        for (int i = 0; i < total; i++) {
            int off = i * chunk, len = Math.min(chunk, resp.length - off);
            ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
            pkt.putInt(reqId).putInt(i).putInt(total).put(resp, off, len);
            respChar.setValue(pkt.array());
            try {
                gattServer.notifyCharacteristicChanged(caller, respChar, false);
                Thread.sleep(6);
            } catch (Exception ignored) { break; }
        }
    }

    private byte[] forwardGatt(BluetoothDevice dev, String target, String method, String path, byte[] body, String[] mimeOut) {
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        int reqId = 100000 + new Random().nextInt(99999999);
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
        final int[] expected = new int[]{-1};
        final int[] chunkSz = new int[]{18};

        try {
            dev.connectGatt(this, false, new BluetoothGattCallback() {
                @Override
                public void onConnectionStateChange(BluetoothGatt g, int s, int ns) {
                    try {
                        if (ns == BluetoothProfile.STATE_CONNECTED) g.requestMtu(512);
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
                    if (svc == null) {
                        future.complete("Service missing".getBytes(StandardCharsets.UTF_8));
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
                public void onDescriptorWrite(BluetoothGatt g, BluetoothGattDescriptor d, int s) {
                    BluetoothGattCharacteristic cReq = g.getService(SERVICE_UUID).getCharacteristic(REQ_UUID);
                    byte[] full = concat((target + "\n" + method + "\n" + path + "\napplication/octet-stream\n").getBytes(StandardCharsets.UTF_8), body);
                    int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                    for (int i = 0; i < tot; i++) {
                        int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                        ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                        pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                        cReq.setValue(pkt.array());
                        try {
                            g.writeCharacteristic(cReq);
                            Thread.sleep(8);
                        } catch (Exception ignored) {}
                    }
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
            byte[] all = future.get(45, TimeUnit.SECONDS);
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

    private synchronized byte[] execLocal(String method, String rawPath, byte[] body, String[] mimeOut) {
        try {
            String path = Uri.decode(rawPath);
            String query = "";
            int q = path.indexOf('?');
            if (q >= 0) {
                query = path.substring(q + 1);
                path = path.substring(0, q);
            }
            String rel = path.replaceFirst("^/+", "");
            if (rel.isEmpty()) rel = "index.html";

            if (rel.equals("api/state")) {
                mimeOut[0] = "application/json";
                StringBuilder sb = new StringBuilder("{\"nodeId\":\"" + nodeId + "\",\"domain\":\"" + localDomain + "\",\"routes\":[");
                boolean f = true;
                for (Route r : routes.values()) {
                    if (!f) sb.append(",");
                    f = false;
                    sb.append("{\"domain\":\"").append(esc(r.domain)).append("\",\"hops\":").append(r.hops).append(",\"rssi\":").append(r.rssi).append("}");
                }
                sb.append("],\"messages\":[").append(String.join(",", shouts)).append("],\"media\":[");
                File[] mf = new File(siteRoot, "media").listFiles();
                f = true;
                if (mf != null) {
                    for (File x : mf) {
                        if (!f) sb.append(",");
                        f = false;
                        sb.append("\"").append(esc(x.getName())).append("\"");
                    }
                }
                sb.append("]}");
                return sb.toString().getBytes(StandardCharsets.UTF_8);
            }

            if (rel.startsWith("_bluedb/")) {
                mimeOut[0] = "application/json";
                String col = rel.substring(8).replaceAll("[^a-zA-Z0-9_-]", "");
                if (col.isEmpty()) col = "default";
                File db = new File(new File(siteRoot, "_db"), col + ".json");
                if ("POST".equals(method)) {
                    String rec = new String(body, StandardCharsets.UTF_8).trim();
                    if (!rec.startsWith("{")) rec = "{\"value\":\"" + esc(rec) + "\"}";
                    String cur = db.exists() ? new String(readBytes(new FileInputStream(db)), StandardCharsets.UTF_8).trim() : "[]";
                    cur = (cur.equals("[]") || !cur.startsWith("[")) ? "[" + rec + "]" : cur.substring(0, cur.length() - 1) + "," + rec + "]";
                    try (FileOutputStream fos = new FileOutputStream(db)) {
                        fos.write(cur.getBytes(StandardCharsets.UTF_8));
                    }
                    return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
                }
                return db.exists() ? readBytes(new FileInputStream(db)) : "[]".getBytes(StandardCharsets.UTF_8);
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
                try (FileOutputStream fos = new FileOutputStream(new File(dir, name))) {
                    fos.write(body);
                }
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
        new Thread(() -> {
            try (ServerSocket ss = new ServerSocket(8848, 50, InetAddress.getByName("127.0.0.1"))) {
                while (true) {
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
            for (String h : lines) {
                if (h.toLowerCase().startsWith("content-length:")) {
                    cLen = Integer.parseInt(h.split(":")[1].trim());
                }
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
            if (url.startsWith("/api/domain") && "POST".equals(method)) {
                String d = new String(body, StandardCharsets.UTF_8).trim().toLowerCase().replaceAll("[^a-z0-9.-]", "");
                if (!d.endsWith(".blue")) d += ".blue";
                if (d.length() > 17) d = d.substring(0, 12) + ".blue";
                localDomain = d;
                saveIdentity();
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
            String httpHdr = "HTTP/1.1 200 OK\r\nContent-Type: " + mime[0] + "\r\nContent-Length: " + resp.length + "\r\nConnection: close\r\n\r\n";
            out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
            out.write(resp);
        } catch (Exception ignored) {}
    }

    private void ensureDefaultSites() {
        String indexHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
                "<style>*{box-sizing:border-box}body{background:#070b12;color:#e6edf3;font-family:sans-serif;padding:16px;margin:0}" +
                "input,textarea{width:100%;background:#0d1117;border:1px solid #30363d;color:#fff;padding:10px 14px;border-radius:16px;margin:6px 0}" +
                ".pill{display:inline-block;padding:9px 18px;border-radius:999px;background:rgba(56,139,253,.2);border:1px solid #58a6ff;color:#58a6ff;margin:4px;text-decoration:none;font-weight:600}" +
                ".pill.g{background:rgba(63,185,80,.2);border-color:#3fb950;color:#3fb950}.pill.r{background:rgba(248,81,73,.2);border-color:#ff7b72;color:#ff7b72}" +
                ".card{background:#161b22;border:1px solid rgba(255,255,255,.08);border-radius:20px;padding:16px;margin-top:12px}</style></head><body>" +
                "<h3>BlueNet Android &bull; Bluetooth Web</h3>" +
                "<div><a class='pill g' href='social.html'>BlueGram</a><a class='pill r' href='bluetube.html'>BlueTube</a><a class='pill' href='studio.html'>Studio</a></div>" +
                "<input id='u' placeholder='Surf any .blue site (e.g. sanchar.blue/social.html)'>" +
                "<div class='pill' onclick=\"let v=u.value.trim();if(v)location.href='/surf/'+v+(v.includes('/')?'':'/index.html')\">Surf &rarr;</div>" +
                "<div class='card'><b>Your Domain:</b> <span id='dom'></span>" +
                "<input id='nd' placeholder='Claim custom .blue name'><div class='pill g' onclick='claim()'>Claim</div></div>" +
                "<div class='card'><b>Reachable .blue Sites (Multi-Hop)</b><div id='rt'></div></div>" +
                "<div class='card'><b>Mesh Shoutbox</b><input id='sh' placeholder='Broadcast message...'><div class='pill' onclick='shout()'>Send</div><div id='sl'></div></div>" +
                "<script>async function claim(){await fetch('/api/domain',{method:'POST',body:nd.value});load();}" +
                "async function shout(){if(!sh.value.trim())return;await fetch('/api/broadcast',{method:'POST',body:sh.value});sh.value='';load();}" +
                "async function load(){const d=await(await fetch('/api/state')).json();dom.textContent=d.domain;" +
                "rt.innerHTML=d.routes.length?d.routes.map(r=>`<div style='margin:8px 0'><b>${r.domain}</b> (${r.hops} jumps) <a class='pill' href='/surf/${r.domain}/index.html'>Home</a> <a class='pill g' href='/surf/${r.domain}/social.html'>Social</a> <a class='pill r' href='/surf/${r.domain}/bluetube.html'>Videos</a></div>`).join(''):'<p style=\"color:#8b949e\">Scanning Bluetooth mesh...</p>';" +
                "sl.innerHTML=d.messages.slice().reverse().map(m=>`<div style='padding:4px 0'><b>${m.sender}:</b> ${m.text}</div>`).join('');}" +
                "setInterval(load,2500);load();</script></body></html>";

        String socialHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
                "<style>*{box-sizing:border-box}body{background:#070b12;color:#e6edf3;font-family:sans-serif;padding:16px}" +
                "input,textarea{width:100%;background:#0d1117;border:1px solid #30363d;color:#fff;padding:10px;border-radius:14px;margin:6px 0}" +
                ".pill{display:inline-block;padding:9px 18px;border-radius:999px;background:rgba(63,185,80,.2);border:1px solid #3fb950;color:#3fb950;margin:4px;text-decoration:none}" +
                ".card{background:#161b22;border-radius:18px;padding:14px;margin-top:12px}</style></head><body>" +
                "<a class='pill' href='index.html'>&larr; BlueNet</a><h3>BlueGram Social</h3>" +
                "<div class='card'><input id='u' placeholder='Username'><input id='p' type='password' placeholder='Passcode'>" +
                "<div class='pill' onclick='auth()'>Register / Login</div> <span id='am'></span></div>" +
                "<div class='card'><textarea id='pt' rows='3' placeholder='Post update...'></textarea><div class='pill' onclick='post()'>Post</div></div>" +
                "<div id='fd'></div>" +
                "<script>let cu=localStorage.getItem('bg_u')||'';if(cu)am.textContent='@'+cu;" +
                "async function auth(){const us=await(await fetch('_bluedb/users')).json();const f=us.find(x=>x.u===u.value.trim());" +
                "if(f&&f.p!==p.value.trim()){am.textContent='Wrong passcode';return;}" +
                "if(!f)await fetch('_bluedb/users',{method:'POST',body:JSON.stringify({u:u.value.trim(),p:p.value.trim()})});" +
                "cu=u.value.trim();localStorage.setItem('bg_u',cu);am.textContent='@'+cu;}" +
                "async function post(){if(!cu)return;await fetch('_bluedb/posts',{method:'POST',body:JSON.stringify({a:cu,t:pt.value,tm:new Date().toLocaleTimeString()})});pt.value='';ld();}" +
                "async function ld(){const ps=await(await fetch('_bluedb/posts')).json();fd.innerHTML=ps.slice().reverse().map(x=>`<div class='card'><b>@${x.a}</b> <small>${x.tm||''}</small><p>${x.t}</p></div>`).join('');}" +
                "setInterval(ld,3000);ld();</script></body></html>";

        String tubeHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
                "<style>body{background:#070b12;color:#e6edf3;font-family:sans-serif;padding:16px}" +
                ".pill{display:inline-block;padding:9px 18px;border-radius:999px;background:rgba(248,81,73,.2);border:1px solid #ff7b72;color:#ff7b72;margin:4px;text-decoration:none}" +
                "video{width:100%;border-radius:14px;background:#000;margin-top:12px}</style></head><body>" +
                "<a class='pill' href='index.html'>&larr; BlueNet</a><h3>BlueTube Video</h3>" +
                "<input type='file' id='vf' accept='video/mp4,video/webm'><div class='pill' onclick='up()'>Upload Video</div> <span id='st'></span>" +
                "<div id='vl'></div><video id='pl' controls></video>" +
                "<script>async function up(){const f=vf.files[0];if(!f)return;st.textContent='Uploading...';await fetch('_upload?folder=media&name='+encodeURIComponent(f.name),{method:'POST',body:f});st.textContent='Done!';ld();}" +
                "async function ld(){const d=await(await fetch('api/state')).json();vl.innerHTML=d.media.map(f=>`<div class='pill' onclick=\"pl.src='media/${encodeURIComponent(f)}';pl.play()\">\u25B6 ${f}</div>`).join('');}" +
                "ld();</script></body></html>";

        String studioHtml = "<!DOCTYPE html><html><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>" +
                "<style>*{box-sizing:border-box}body{background:#070b12;color:#e6edf3;font-family:sans-serif;padding:16px}" +
                "input,textarea{width:100%;background:#0d1117;border:1px solid #30363d;color:#fff;padding:10px;border-radius:14px;margin:6px 0;font-family:monospace}" +
                ".pill{display:inline-block;padding:9px 18px;border-radius:999px;background:rgba(63,185,80,.2);border:1px solid #3fb950;color:#3fb950;margin:4px;text-decoration:none}</style></head><body>" +
                "<a class='pill' href='index.html'>&larr; BlueNet</a><h3>Platform Studio</h3>" +
                "<input id='fn' value='myapp.html'><textarea id='cd' rows='10'><h2>Hello from Android BlueNet!</h2></textarea>" +
                "<div class='pill' onclick='pub()'>Publish Web App</div> <span id='mg'></span>" +
                "<script>async function pub(){const n=fn.value.trim()||'myapp.html';await fetch('_upload?name='+encodeURIComponent(n),{method:'POST',body:cd.value});mg.innerHTML=`Live: <a href='${n}' style='color:#58a6ff'>/${n}</a>`;}</script></body></html>";

        writeTextFile(new File(siteRoot, "index.html"), indexHtml);
        writeTextFile(new File(siteRoot, "social.html"), socialHtml);
        writeTextFile(new File(siteRoot, "bluetube.html"), tubeHtml);
        writeTextFile(new File(siteRoot, "studio.html"), studioHtml);
    }

    private static void writeTextFile(File f, String content) {
        if (f.exists()) return;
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
