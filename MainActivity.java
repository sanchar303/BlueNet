package com.bluenet.mesh;

import android.Manifest;
import android.app.Activity;
import android.bluetooth.*;
import android.bluetooth.le.*;
import android.content.Context;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.ParcelUuid;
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
        String domain; BluetoothDevice device; int hops; int rssi; long ts;
    }
    static class Assembly {
        int total = -1; Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
    }

    private BluetoothAdapter adapter;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private BluetoothGattServer gattServer;
    private BluetoothGattCharacteristic respChar;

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
        ensureDefaultSite();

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
    protected void onActivityResult(int req, int res, android.content.Intent data) {
        if (req == 202 && fileCallback != null) {
            fileCallback.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(res, data));
            fileCallback = null;
        }
    }

    private void initIdentity() {
        File idFile = new File(siteRoot, "identity.txt");
        try {
            if (idFile.exists()) {
                List<String> lines = Arrays.asList(new String(readBytes(new FileInputStream(idFile)), StandardCharsets.UTF_8).split("\n"));
                if (lines.size() >= 2) { nodeId = lines.get(0).trim(); localDomain = lines.get(1).trim(); return; }
            }
        } catch (Exception ignored) {}
        nodeId = Integer.toHexString(0x1000 + new Random().nextInt(0xEFFF)).toUpperCase();
        localDomain = "and-" + nodeId.toLowerCase() + ".blue";
        saveIdentity();
    }

    private void saveIdentity() {
        try (FileOutputStream fos = new FileOutputStream(new File(siteRoot, "identity.txt"))) {
            fos.write((nodeId + "\n" + localDomain).getBytes(StandardCharsets.UTF_8));
        } catch (Exception ignored) {}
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
        adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) return;

        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();

        gattServer = bm.openGattServer(this, new BluetoothGattServerCallback() {
            @Override public void onMtuChanged(BluetoothDevice d, int mtu) { peerMtu.put(d.getAddress(), mtu); }
            @Override
            public void onCharacteristicWriteRequest(BluetoothDevice dev, int reqId, BluetoothGattCharacteristic ch,
                                                     boolean prep, boolean respNeeded, int off, byte[] val) {
                if (respNeeded) gattServer.sendResponse(dev, reqId, BluetoothGatt.GATT_SUCCESS, 0, null);
                if (val == null || val.length < 12) return;
                ByteBuffer b = ByteBuffer.wrap(val).order(ByteOrder.LITTLE_ENDIAN);
                int id = b.getInt(0), idx = b.getInt(4), total = b.getInt(8);
                Assembly a = rxMap.computeIfAbsent(id, k -> new Assembly());
                a.total = total;
                a.parts.put(idx, Arrays.copyOfRange(val, 12, val.length));
                if (a.total > 0 && a.parts.size() >= a.total) {
                    rxMap.remove(id);
                    ByteArrayOutputStream full = new ByteArrayOutputStream();
                    for (int i = 0; i < a.total; i++) { byte[] part = a.parts.get(i); if (part != null) full.write(part, 0, part.length); }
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
        gattServer.addService(svc);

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
                        r.domain = text; r.device = res.getDevice(); r.hops = nextHops; r.rssi = res.getRssi(); r.ts = System.currentTimeMillis();
                        routes.put(text, r);
                    } else if (type == 0x01) {
                        shouts.add("{\"sender\":\"" + res.getDevice().getAddress() + "\",\"text\":\"" + esc(text) + "\",\"hops\":" + nextHops + "}");
                    }
                    if (ttl > 1) broadcastBeacon(id, (byte) (ttl - 1), type, (byte) nextHops, text);
                }
            }
        });

        new Thread(() -> {
            while (true) {
                int id = new Random().nextInt(99999999);
                seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x02, (byte) 0, localDomain);
                try { Thread.sleep(4500); } catch (InterruptedException ignored) {}
            }
        }).start();
    }

    private void broadcastBeacon(int id, byte ttl, byte type, byte hops, String text) {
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
        try { advertiser.startAdvertising(as, ad, new AdvertiseCallback() {}); } catch (Exception ignored) {}
    }

    private void handleGattRequest(BluetoothDevice caller, int reqId, byte[] raw) {
        String all = new String(raw, StandardCharsets.UTF_8);
        String[] lines = all.split("\n", 5);
        if (lines.length < 4) return;
        String target = lines[0].trim().toLowerCase(), method = lines[1].trim(), path = lines[2].trim();
        byte[] body = lines.length == 5 ? lines[4].getBytes(StandardCharsets.UTF_8) : new byte[0];

        byte[] resp;
        if (target.equals(localDomain)) {
            String[] mimeOut = new String[]{"text/html"};
            byte[] data = execLocal(method, path, body, mimeOut);
            byte[] hdr = ("200|" + mimeOut[0] + "\n").getBytes(StandardCharsets.UTF_8);
            resp = concat(hdr, data);
        } else {
            Route r = routes.get(target);
            if (r == null) resp = ("502|text/html\n<h2>No route to " + target + "</h2>").getBytes(StandardCharsets.UTF_8);
            else {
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
            gattServer.notifyCharacteristicChanged(caller, respChar, false);
            try { Thread.sleep(6); } catch (InterruptedException ignored) {}
        }
    }

    private byte[] forwardGatt(BluetoothDevice dev, String target, String method, String path, byte[] body, String[] mimeOut) {
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        int reqId = new Random().nextInt(99999999);
        Map<Integer, byte[]> parts = new ConcurrentHashMap<>();
        final int[] expected = new int[]{-1};
        final int[] chunkSz = new int[]{18};

        dev.connectGatt(this, false, new BluetoothGattCallback() {
            @Override public void onConnectionStateChange(BluetoothGatt g, int s, int ns) {
                if (ns == BluetoothProfile.STATE_CONNECTED) g.requestMtu(512);
            }
            @Override public void onMtuChanged(BluetoothGatt g, int mtu, int s) {
                chunkSz[0] = Math.max(8, Math.min(460, mtu - 16));
                g.discoverServices();
            }
            @Override public void onServicesDiscovered(BluetoothGatt g, int s) {
                BluetoothGattService svc = g.getService(SERVICE_UUID);
                if (svc == null) { future.complete("Service missing".getBytes()); return; }
                BluetoothGattCharacteristic cResp = svc.getCharacteristic(RESP_UUID);
                g.setCharacteristicNotification(cResp, true);
                BluetoothGattDescriptor d = cResp.getDescriptor(UUID.fromString("00002902-0000-1000-8000-00805f9b34fb"));
                d.setValue(BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE);
                g.writeDescriptor(d);
            }
            @Override public void onDescriptorWrite(BluetoothGatt g, BluetoothGattDescriptor d, int s) {
                BluetoothGattCharacteristic cReq = g.getService(SERVICE_UUID).getCharacteristic(REQ_UUID);
                byte[] full = concat((target + "\n" + method + "\n" + path + "\napplication/octet-stream\n").getBytes(StandardCharsets.UTF_8), body);
                int tot = Math.max(1, (int) Math.ceil((double) full.length / chunkSz[0]));
                for (int i = 0; i < tot; i++) {
                    int off = i * chunkSz[0], len = Math.min(chunkSz[0], full.length - off);
                    ByteBuffer pkt = ByteBuffer.allocate(12 + len).order(ByteOrder.LITTLE_ENDIAN);
                    pkt.putInt(reqId).putInt(i).putInt(tot).put(full, off, len);
                    cReq.setValue(pkt.array());
                    g.writeCharacteristic(cReq);
                    try { Thread.sleep(8); } catch (InterruptedException ignored) {}
                }
            }
            @Override public void onCharacteristicChanged(BluetoothGatt g, BluetoothGattCharacteristic c) {
                byte[] v = c.getValue();
                if (v == null || v.length < 12) return;
                ByteBuffer b = ByteBuffer.wrap(v).order(ByteOrder.LITTLE_ENDIAN);
                if (b.getInt(0) != reqId) return;
                int idx = b.getInt(4); expected[0] = b.getInt(8);
                parts.put(idx, Arrays.copyOfRange(v, 12, v.length));
                if (expected[0] > 0 && parts.size() >= expected[0]) {
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    for (int i = 0; i < expected[0]; i++) { byte[] p = parts.get(i); if (p != null) out.write(p, 0, p.length); }
                    future.complete(out.toByteArray());
                    g.close();
                }
            }
        });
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
            if (q >= 0) { query = path.substring(q + 1); path = path.substring(0, q); }
            String rel = path.replaceFirst("^/+", "");
            if (rel.isEmpty()) rel = "index.html";

            if (rel.equals("api/state")) {
                mimeOut[0] = "application/json";
                StringBuilder sb = new StringBuilder("{\"nodeId\":\"" + nodeId + "\",\"domain\":\"" + localDomain + "\",\"routes\":[");
                boolean f = true;
                for (Route r : routes.values()) {
                    if (!f) sb.append(","); f = false;
                    sb.append("{\"domain\":\"").append(esc(r.domain)).append("\",\"hops\":").append(r.hops).append(",\"rssi\":").append(r.rssi).append("}");
                }
                sb.append("],\"messages\":[").append(String.join(",", shouts)).append("],\"media\":[");
                File[] mf = new File(siteRoot, "media").listFiles();
                f = true;
                if (mf != null) for (File x : mf) { if (!f) sb.append(","); f = false; sb.append("\"").append(esc(x.getName())).append("\""); }
                sb.append("]}");
                return sb.toString().getBytes(StandardCharsets.UTF_8);
            }
            if (rel.startsWith("_bluedb/")) {
                mimeOut[0] = "application/json";
                String col = rel.substring(8).replaceAll("[^a-zA-Z0-9_-]", "");
                File db = new File(new File(siteRoot, "_db"), col + ".json");
                if ("POST".equals(method)) {
                    String rec = new String(body, StandardCharsets.UTF_8).trim();
                    String cur = db.exists() ? new String(readBytes(new FileInputStream(db)), StandardCharsets.UTF_8).trim() : "[]";
                    cur = (cur.equals("[]") || !cur.startsWith("[")) ? "[" + rec + "]" : cur.substring(0, cur.length() - 1) + "," + rec + "]";
                    try (FileOutputStream fos = new FileOutputStream(db)) { fos.write(cur.getBytes(StandardCharsets.UTF_8)); }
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
                try (FileOutputStream fos = new FileOutputStream(new File(dir, name))) { fos.write(body); }
                return "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            }
            File target = new File(siteRoot, rel.replace("..", ""));
            if (target.exists() && target.isFile()) {
                mimeOut[0] = rel.endsWith(".mp4") ? "video/mp4" : rel.endsWith(".json") ? "application/json" : "text/html; charset=utf-8";
                return readBytes(new FileInputStream(target));
            }
        } catch (Exception ignored) {}
        mimeOut[0] = "text/html";
        return "<h2>404 on Android BlueNet Node</h2>".getBytes(StandardCharsets.UTF_8);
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
                if (prev == '\r' && b == '\n' && hdrBuf.toString().endsWith("\r\n\r\n")) break;
                prev = b;
            }
            String[] lines = hdrBuf.toString("UTF-8").split("\r\n");
            if (lines.length == 0) return;
            String[] reqLine = lines[0].split(" ");
            String method = reqLine[0], url = reqLine[1];
            for (String h : lines) if (h.toLowerCase().startsWith("content-length:")) cLen = Integer.parseInt(h.split(":")[1].trim());
            byte[] body = new byte[cLen];
            int read = 0;
            while (read < cLen) { int r = in.read(body, read, cLen - read); if (r <= 0) break; read += r; }

            String[] mime = new String[]{"text/html"};
            byte[] resp;
            if (url.startsWith("/api/domain") && "POST".equals(method)) {
                String d = new String(body, StandardCharsets.UTF_8).trim().toLowerCase().replaceAll("[^a-z0-9.-]", "");
                if (!d.endsWith(".blue")) d += ".blue";
                localDomain = d; saveIdentity();
                mime[0] = "application/json"; resp = ("{\"domain\":\"" + localDomain + "\"}").getBytes(StandardCharsets.UTF_8);
            } else if (url.startsWith("/api/broadcast") && "POST".equals(method)) {
                String txt = new String(body, StandardCharsets.UTF_8).trim();
                int id = new Random().nextInt(99999999); seenBeacons.add(id);
                broadcastBeacon(id, (byte) 7, (byte) 0x01, (byte) 0, txt);
                shouts.add("{\"sender\":\"" + localDomain + "\",\"text\":\"" + esc(txt) + "\",\"hops\":0}");
                mime[0] = "application/json"; resp = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            } else if (url.startsWith("/surf/")) {
                String rest = url.substring(6);
                int sl = rest.indexOf('/');
                String dom = (sl >= 0 ? rest.substring(0, sl) : rest).toLowerCase();
                String sub = (sl >= 0 ? rest.substring(sl) : "/index.html");
                if (dom.equals(localDomain)) resp = execLocal(method, sub, body, mime);
                else {
                    Route r = routes.get(dom);
                    resp = (r == null) ? "<h2>Domain not reachable</h2>".getBytes() : forwardGatt(r.device, dom, method, sub, body, mime);
                }
            } else {
                resp = execLocal(method, url, body, mime);
            }
            String httpHdr = "HTTP/1.1 200 OK\r\nContent-Type: " + mime[0] + "\r\nContent-Length: " + resp.length + "\r\nConnection: close\r\n\r\n";
            out.write(httpHdr.getBytes(StandardCharsets.UTF_8));
            out.write(resp);
        } catch (Exception ignored) {}
    }

    private void ensureDefaultSite() {
        File idx = new File(siteRoot, "index.html");
        if (idx.exists()) return;
        String html = "<!DOCTYPE html><html><head><meta name='viewport' content='width=device-width,initial-scale=1'>" +
                "<style>body{background:#070b12;color:#e6edf3;font-family:sans-serif;padding:16px}" +
                "input,textarea{width:100%;background:#0d1117;border:1px solid #30363d;color:#fff;padding:10px;border-radius:14px;margin:6px 0;box-sizing:border-box}" +
                ".pill{display:inline-block;padding:9px 18px;border-radius:999px;background:rgba(56,139,253,.2);border:1px solid #58a6ff;color:#58a6ff;margin:4px;text-decoration:none}" +
                ".card{background:#161b22;border-radius:18px;padding:14px;margin-top:12px}</style></head><body>" +
                "<h3>BlueNet Android &bull; Bluetooth Web</h3>" +
                "<input id='u' placeholder='Surf any .blue site (e.g. sanchar.blue/social.html)'>" +
                "<div class='pill' onclick=\"location.href='/surf/'+u.value+(u.value.includes('/')?'':'/index.html')\">Surf &rarr;</div>" +
                "<div class='card'><b>Your Domain:</b> <span id='dom'></span>" +
                "<input id='nd' placeholder='Claim custom .blue name'><div class='pill' onclick='claim()'>Claim</div></div>" +
                "<div class='card'><b>Reachable .blue Sites (Multi-Hop)</b><div id='rt'></div></div>" +
                "<div class='card'><b>Publish Custom Platform / Web App</b><input id='fn' value='app.html'><textarea id='cd' rows='6'><h2>Live from Android BlueNet!</h2></textarea>" +
                "<div class='pill' onclick='pub()'>Publish</div></div>" +
                "<script>async function claim(){await fetch('/api/domain',{method:'POST',body:nd.value});load();}" +
                "async function pub(){await fetch('/_upload?name='+encodeURIComponent(fn.value),{method:'POST',body:cd.value});alert('Published!');}" +
                "async function load(){const d=await(await fetch('/api/state')).json();dom.textContent=d.domain;" +
                "rt.innerHTML=d.routes.map(r=>`<div style='margin:8px 0'><b>${r.domain}</b> (${r.hops} jumps) <a class='pill' href='/surf/${r.domain}/index.html'>Open</a> <a class='pill' href='/surf/${r.domain}/social.html'>Social</a> <a class='pill' href='/surf/${r.domain}/bluetube.html'>Videos</a></div>`).join('');}" +
                "setInterval(load,2500);load();</script></body></html>";
        try (FileOutputStream fos = new FileOutputStream(idx)) { fos.write(html.getBytes(StandardCharsets.UTF_8)); }
    }

    private static byte[] readBytes(InputStream is) throws IOException {
        ByteArrayOutputStream b = new ByteArrayOutputStream();
        byte[] buf = new byte[4096]; int n;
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
    private static String esc(String s) { return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", " "); }
}
