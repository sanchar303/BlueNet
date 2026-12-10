package com.bluenet.mesh;

import android.Manifest;
import android.app.Activity;
import android.bluetooth.BluetoothAdapter;
import android.bluetooth.BluetoothManager;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.ContentValues;
import android.content.Context;
import android.content.Intent;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.net.Uri;
import android.os.Build;
import android.os.Bundle;
import android.os.Environment;
import android.os.Handler;
import android.os.Looper;
import android.provider.MediaStore;
import android.provider.Settings;
import android.view.Window;
import android.view.WindowManager;
import android.webkit.*;
import java.io.*;
import java.util.ArrayList;
import java.util.List;

public class MainActivity extends Activity {
    private static final String LOCAL_URL = "http://127.0.0.1:8848/";
    private static final int REQUEST_STORAGE_PERMISSION = 404;
    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private int pageLoadAttempts = 0;
    private boolean initialPageLoaded = false;
    private WebView webView;
    private ValueCallback<Uri[]> fileCallback;
    private final Runnable loadLocalPage = () -> {
        if (webView != null && !isFinishing() && !initialPageLoaded) {
            pageLoadAttempts++;
            webView.loadUrl(LOCAL_URL);
        }
    };

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        requestWindowFeature(Window.FEATURE_NO_TITLE);
        if (Build.VERSION.SDK_INT >= 21) {
            Window w = getWindow();
            w.addFlags(WindowManager.LayoutParams.FLAG_DRAWS_SYSTEM_BAR_BACKGROUNDS);
            w.setStatusBarColor(Color.parseColor("#05080f"));
            w.setNavigationBarColor(Color.parseColor("#05080f"));
        }

        startOrPromoteMeshService();

        webView = new WebView(this);
        webView.setBackgroundColor(Color.parseColor("#05080f"));
        WebSettings ws = webView.getSettings();
        ws.setJavaScriptEnabled(true);
        ws.setDomStorageEnabled(true);
        ws.setAllowFileAccess(false);
        ws.setAllowContentAccess(true);
        ws.setJavaScriptCanOpenWindowsAutomatically(false);
        ws.setSupportMultipleWindows(false);
        ws.setCacheMode(WebSettings.LOAD_NO_CACHE);
        ws.setMediaPlaybackRequiresUserGesture(false);
        if (Build.VERSION.SDK_INT >= 26) ws.setSafeBrowsingEnabled(true);
        webView.addJavascriptInterface(new BlueBridge(), "BlueBridge");

        webView.setWebViewClient(new WebViewClient() {
            @Override
            public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                Uri uri = request.getUrl();
                if (isLocalAppUri(uri)) return false;
                openExternalUri(uri);
                return true;
            }

            @Override
            public boolean shouldOverrideUrlLoading(WebView view, String url) {
                Uri uri = Uri.parse(url);
                if (isLocalAppUri(uri)) return false;
                openExternalUri(uri);
                return true;
            }

            @Override
            public void onPageFinished(WebView view, String url) {
                super.onPageFinished(view, url);
                if (url != null && url.startsWith(LOCAL_URL)) {
                    initialPageLoaded = true;
                    mainHandler.removeCallbacks(loadLocalPage);
                }
            }

            @Override
            public void onReceivedError(WebView view, WebResourceRequest request, WebResourceError error) {
                if (request != null && request.isForMainFrame()) scheduleLocalPageRetry();
            }

            @Override
            public void onReceivedError(WebView view, int errorCode, String description, String failingUrl) {
                if (failingUrl != null && failingUrl.startsWith(LOCAL_URL)) scheduleLocalPageRetry();
            }
        });
        webView.setWebChromeClient(new WebChromeClient() {
            @Override
            public boolean onShowFileChooser(WebView v, ValueCallback<Uri[]> cb, FileChooserParams p) {
                if (fileCallback != null) fileCallback.onReceiveValue(null);
                fileCallback = cb;
                try {
                    startActivityForResult(p.createIntent(), 202);
                } catch (Exception e) {
                    fileCallback = null;
                    return false;
                }
                return true;
            }
        });
        setContentView(webView);

        if (!hasBlePermissions()) {
            requestRuntimePermissions();
        }
        webView.postDelayed(loadLocalPage, 200);
    }

    private boolean isLocalAppUri(Uri uri) {
        return uri != null
                && "http".equalsIgnoreCase(uri.getScheme())
                && "127.0.0.1".equalsIgnoreCase(uri.getHost())
                && uri.getPort() == 8848;
    }

    private void openExternalUri(Uri uri) {
        if (uri == null) return;
        String scheme = uri.getScheme();
        if (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme)) return;
        try {
            startActivity(new Intent(Intent.ACTION_VIEW, uri));
        } catch (Exception ignored) {}
    }

    private void scheduleLocalPageRetry() {
        if (initialPageLoaded || isFinishing() || pageLoadAttempts >= 40) return;
        mainHandler.removeCallbacks(loadLocalPage);
        mainHandler.postDelayed(loadLocalPage, 500);
    }

    @Override
    protected void onDestroy() {
        mainHandler.removeCallbacks(loadLocalPage);
        if (fileCallback != null) {
            fileCallback.onReceiveValue(null);
            fileCallback = null;
        }
        if (webView != null) {
            webView.stopLoading();
            webView.removeJavascriptInterface("BlueBridge");
            webView.destroy();
            webView = null;
        }
        super.onDestroy();
    }

    @Override
    protected void onResume() {
        super.onResume();
        startOrPromoteMeshService();
    }

    public class BlueBridge {
        @JavascriptInterface
        public void requestPermissions() {
            runOnUiThread(() -> {
                if (!hasBlePermissions()) {
                    requestRuntimePermissions();
                } else {
                    startOrPromoteMeshService();
                }
            });
        }

        @JavascriptInterface
        public void openAppSettings() {
            runOnUiThread(() -> {
                try {
                    Intent i = new Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                            Uri.fromParts("package", getPackageName(), null));
                    startActivity(i);
                } catch (Exception ignored) {}
            });
        }

        @JavascriptInterface
        public void openLocationSettings() {
            runOnUiThread(() -> {
                try {
                    startActivity(new Intent(Settings.ACTION_LOCATION_SOURCE_SETTINGS));
                } catch (Exception ignored) {}
            });
        }

        @JavascriptInterface
        public void enableBluetooth() {
            runOnUiThread(() -> {
                try {
                    BluetoothManager bm = (BluetoothManager) getSystemService(Context.BLUETOOTH_SERVICE);
                    BluetoothAdapter ad = (bm != null) ? bm.getAdapter() : null;
                    if (ad != null && !ad.isEnabled()) {
                        startActivityForResult(new Intent(BluetoothAdapter.ACTION_REQUEST_ENABLE), 303);
                    }
                } catch (Exception e) {
                    try {
                        startActivity(new Intent(Settings.ACTION_BLUETOOTH_SETTINGS));
                    } catch (Exception ignored) {}
                }
            });
        }

        @JavascriptInterface
        public void copyText(String text) {
            runOnUiThread(() -> {
                try {
                    ClipboardManager cm = (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
                    if (cm != null) {
                        cm.setPrimaryClip(ClipData.newPlainText("BlueNet Debug", text));
                    }
                } catch (Exception ignored) {}
            });
        }

        @JavascriptInterface
        public String saveToDownloads(String folder, String storedName, String displayName, String mimeType) {
            try {
                String safeFolder = folder == null ? "" : folder.replaceAll("[^a-zA-Z0-9_-]", "");
                if (!"vault".equals(safeFolder) && !"media".equals(safeFolder) && !"social".equals(safeFolder)) {
                    return "Invalid download folder";
                }
                if (storedName == null || storedName.trim().isEmpty()) return "Invalid file name";
                String safeStored = new File(storedName).getName();
                if (safeStored.isEmpty() || "..".equals(safeStored) || ".".equals(safeStored)) return "Invalid file name";
                if (Build.VERSION.SDK_INT <= 28
                        && checkSelfPermission(Manifest.permission.WRITE_EXTERNAL_STORAGE) != PackageManager.PERMISSION_GRANTED) {
                    runOnUiThread(() -> MainActivity.this.requestPermissions(
                            new String[]{Manifest.permission.WRITE_EXTERNAL_STORAGE}, REQUEST_STORAGE_PERMISSION));
                    return "Storage permission required. Grant it, then tap Save again.";
                }
                File src = new File(new File(new File(getFilesDir(), "BlueNet_Sites"), safeFolder), safeStored);
                if (!src.exists() || !src.isFile() || src.length() == 0) {
                    return "File still syncing from mesh";
                }

                String outName = new File(displayName == null || displayName.trim().isEmpty() ? safeStored : displayName).getName();
                String mime = (mimeType == null || mimeType.trim().isEmpty()) ? "application/octet-stream" : mimeType;

                if (Build.VERSION.SDK_INT >= 29) {
                    ContentValues cv = new ContentValues();
                    cv.put(MediaStore.MediaColumns.DISPLAY_NAME, outName);
                    cv.put(MediaStore.MediaColumns.MIME_TYPE, mime);
                    cv.put(MediaStore.MediaColumns.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS + "/BlueNet");
                    Uri uri = getContentResolver().insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, cv);
                    if (uri == null) return "Could not create download";
                    try (InputStream in = new FileInputStream(src); OutputStream out = getContentResolver().openOutputStream(uri)) {
                        if (out == null) throw new IOException("Could not open the Downloads destination");
                        copyStream(in, out);
                    }
                } else {
                    File dlDir = new File(Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS), "BlueNet");
                    dlDir.mkdirs();
                    File dst = new File(dlDir, outName);
                    try (InputStream in = new FileInputStream(src); OutputStream out = new FileOutputStream(dst)) {
                        copyStream(in, out);
                    }
                }
                return "Saved to Downloads/BlueNet/" + outName;
            } catch (Exception e) {
                return "Save failed: " + e.getMessage();
            }
        }
    }

    private static void copyStream(InputStream in, OutputStream out) throws IOException {
        if (out == null) return;
        byte[] buf = new byte[32768];
        int n;
        while ((n = in.read(buf)) != -1) out.write(buf, 0, n);
    }

    private boolean hasBlePermissions() {
        if (Build.VERSION.SDK_INT >= 31) {
            return checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_SCAN) == PackageManager.PERMISSION_GRANTED
                && checkSelfPermission(Manifest.permission.BLUETOOTH_ADVERTISE) == PackageManager.PERMISSION_GRANTED;
        }
        return checkSelfPermission(Manifest.permission.ACCESS_FINE_LOCATION) == PackageManager.PERMISSION_GRANTED;
    }

    private void startOrPromoteMeshService() {
        Intent svc = new Intent(this, MeshService.class);
        svc.setAction("START_MESH");
        try {
            if (Build.VERSION.SDK_INT >= 26 && hasBlePermissions()) {
                startForegroundService(svc);
            } else {
                startService(svc);
            }
        } catch (Exception ignored) {
            try { startService(svc); } catch (Exception ignored2) {}
        }
    }

    private void requestRuntimePermissions() {
        List<String> perms = new ArrayList<>();
        if (Build.VERSION.SDK_INT >= 31) {
            perms.add(Manifest.permission.BLUETOOTH_SCAN);
            perms.add(Manifest.permission.BLUETOOTH_ADVERTISE);
            perms.add(Manifest.permission.BLUETOOTH_CONNECT);
        }
        if (Build.VERSION.SDK_INT >= 33) {
            perms.add(Manifest.permission.POST_NOTIFICATIONS);
        }
        if (Build.VERSION.SDK_INT <= 30) {
            perms.add(Manifest.permission.ACCESS_FINE_LOCATION);
        }
        if (Build.VERSION.SDK_INT <= 28) {
            perms.add(Manifest.permission.WRITE_EXTERNAL_STORAGE);
        }
        requestPermissions(perms.toArray(new String[0]), 101);
    }

    @Override
    public void onRequestPermissionsResult(int req, String[] perms, int[] res) {
        startOrPromoteMeshService();
    }

    @Override
    protected void onActivityResult(int req, int res, Intent data) {
        if (req == 202 && fileCallback != null) {
            fileCallback.onReceiveValue(WebChromeClient.FileChooserParams.parseResult(res, data));
            fileCallback = null;
        } else if (req == 303) {
            startOrPromoteMeshService();
        }
    }

    @Override
    public void onBackPressed() {
        if (webView != null && webView.canGoBack()) {
            webView.goBack();
        } else {
            super.onBackPressed();
        }
    }
}
