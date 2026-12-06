package com.bluenet.mesh;

import android.Manifest;
import android.app.Activity;
import android.bluetooth.BluetoothAdapter;
import android.bluetooth.BluetoothManager;
import android.bluetooth.le.*;
import android.content.Context;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.os.Build;
import android.os.Bundle;
import android.os.ParcelUuid;
import android.view.View;
import android.widget.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class MainActivity extends Activity {
    private static final int COMPANY_ID = 0xFFFF;
    private BluetoothLeScanner scanner;
    private BluetoothLeAdvertiser advertiser;
    private TextView logView;
    private EditText inputBox;
    private final Set<Integer> seenIds = Collections.synchronizedSet(new HashSet<>());
    private final String nodeId = Integer.toHexString(new Random().nextInt(0xFFFF)).toUpperCase();

    private final AdvertiseCallback advCallback = new AdvertiseCallback() {
        @Override public void onStartFailure(int err) { log("[ERR] Advertise failed: " + err); }
    };

    private final ScanCallback scanCallback = new ScanCallback() {
        @Override
        public void onScanResult(int callbackType, ScanResult result) {
            ScanRecord rec = result.getScanRecord();
            if (rec == null) return;
            byte[] data = rec.getManufacturerSpecificData(COMPANY_ID);
            if (data == null || data.length < 8) return;
            if (data[0] != 0x53 || data[1] != 0x4B) return;

            ByteBuffer buf = ByteBuffer.wrap(data).order(ByteOrder.LITTLE_ENDIAN);
            int msgId = buf.getInt(2);
            byte ttl = data[6];
            byte type = data[7];
            String text = new String(data, 8, data.length - 8, StandardCharsets.UTF_8);

            if (seenIds.add(msgId)) {
                log("[RX | ID:" + msgId + " | TTL:" + ttl + " | " + result.getRssi() + "dBm] " + text);
                if (ttl > 1) {
                    broadcastPacket(msgId, (byte) (ttl - 1), type, text);
                }
            }
        }
    };

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);

        LinearLayout root = new LinearLayout(this);
        root.setOrientation(LinearLayout.VERTICAL);
        root.setBackgroundColor(Color.parseColor("#0D1117"));
        root.setPadding(36, 48, 36, 36);

        TextView header = new TextView(this);
        header.setText("BLUENET MESH NODE  |  ID: " + nodeId);
        header.setTextColor(Color.parseColor("#58A6FF"));
        header.setTextSize(18f);
        root.addView(header);

        ScrollView scroll = new ScrollView(this);
        LinearLayout.LayoutParams scrollParams = new LinearLayout.LayoutParams(-1, 0, 1f);
        scrollParams.setMargins(0, 24, 0, 24);
        logView = new TextView(this);
        logView.setTextColor(Color.parseColor("#3FB950"));
        logView.setTextSize(14f);
        scroll.addView(logView);
        root.addView(scroll, scrollParams);

        LinearLayout bar = new LinearLayout(this);
        bar.setOrientation(LinearLayout.HORIZONTAL);
        inputBox = new EditText(this);
        inputBox.setHint("Message (max 16 bytes)...");
        inputBox.setHintTextColor(Color.GRAY);
        inputBox.setTextColor(Color.WHITE);
        bar.addView(inputBox, new LinearLayout.LayoutParams(0, -2, 1f));

        Button sendBtn = new Button(this);
        sendBtn.setText("SEND");
        sendBtn.setOnClickListener(v -> {
            String msg = inputBox.getText().toString().trim();
            if (!msg.isEmpty()) {
                int id = new Random().nextInt(99999999);
                seenIds.add(id);
                broadcastPacket(id, (byte) 4, (byte) 0x01, msg);
                log("[TX | ID:" + id + " | TTL:4] " + msg);
                inputBox.setText("");
            }
        });
        bar.addView(sendBtn);
        root.addView(bar);
        setContentView(root);

        requestBlePermissions();
    }

    private void requestBlePermissions() {
        List<String> perms = new ArrayList<>();
        if (Build.VERSION.SDK_INT >= 31) {
            perms.add(Manifest.permission.BLUETOOTH_SCAN);
            perms.add(Manifest.permission.BLUETOOTH_ADVERTISE);
            perms.add(Manifest.permission.BLUETOOTH_CONNECT);
        }
        perms.add(Manifest.permission.ACCESS_FINE_LOCATION);
        requestPermissions(perms.toArray(new String[0]), 101);
    }

    @Override
    public void onRequestPermissionsResult(int req, String[] perms, int[] res) {
        startMesh();
    }

    private void startMesh() {
        BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
        BluetoothAdapter adapter = bm.getAdapter();
        if (adapter == null || !adapter.isEnabled()) {
            log("[!] Turn on Bluetooth and restart app.");
            return;
        }
        scanner = adapter.getBluetoothLeScanner();
        advertiser = adapter.getBluetoothLeAdvertiser();

        ScanSettings settings = new ScanSettings.Builder()
                .setScanMode(ScanSettings.SCAN_MODE_LOW_LATENCY).build();
        ScanFilter filter = new ScanFilter.Builder()
                .setManufacturerData(COMPANY_ID, new byte[]{0x53, 0x4B}).build();

        try {
            scanner.startScan(Collections.singletonList(filter), settings, scanCallback);
            log("[OK] Mesh scanner active.");
            int initId = new Random().nextInt(99999999);
            seenIds.add(initId);
            broadcastPacket(initId, (byte) 3, (byte) 0x01, "NODE:" + nodeId);
        } catch (SecurityException e) {
            log("[ERR] Missing Bluetooth permission.");
        }
    }

    private void broadcastPacket(int msgId, byte ttl, byte type, String text) {
        if (advertiser == null) return;
        byte[] raw = text.getBytes(StandardCharsets.UTF_8);
        if (raw.length > 16) raw = Arrays.copyOf(raw, 16);

        ByteBuffer buf = ByteBuffer.allocate(8 + raw.length).order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 0x53);
        buf.put((byte) 0x4B);
        buf.putInt(msgId);
        buf.put(ttl);
        buf.put(type);
        buf.put(raw);

        AdvertiseSettings advSettings = new AdvertiseSettings.Builder()
                .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
                .setTxPowerLevel(AdvertiseSettings.ADVERTISE_TX_POWER_HIGH)
                .setConnectable(false).build();

        AdvertiseData advData = new AdvertiseData.Builder()
                .addManufacturerData(COMPANY_ID, buf.array()).build();

        try {
            advertiser.stopAdvertising(advCallback);
            advertiser.startAdvertising(advSettings, advData, advCallback);
        } catch (SecurityException ignored) {}
    }

    private void log(String line) {
        runOnUiThread(() -> logView.append(line + "\n"));
    }
}
