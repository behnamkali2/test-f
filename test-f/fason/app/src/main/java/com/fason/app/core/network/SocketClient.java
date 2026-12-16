package com.fason.app.core.network;

import android.content.Context;
import android.net.ConnectivityManager;
import android.net.Network;
import android.net.NetworkCapabilities;
import android.net.NetworkRequest;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.provider.Settings;
import android.util.Log;

import com.fason.app.core.config.Config;

/**
 * Device client. Transport is Firebase Realtime Database (REST) via {@link FirebaseLink}.
 * Public API is unchanged so the rest of the app keeps working the same way.
 */
public final class SocketClient {
    private static final String TAG = "SocketClient";
    private static final int RECONNECT_DELAY = 5000;
    private static volatile SocketClient instance;
    private static volatile boolean shutdownRequested = false;

    private final Context appContext;
    private volatile FirebaseLink link;
    private ConnectivityManager.NetworkCallback networkCallback;
    private final Handler handler = new Handler(Looper.getMainLooper());
    private volatile boolean connected = false;
    private final Dispatcher dispatcher = new Dispatcher();

    private SocketClient(Context ctx) {
        this.appContext = ctx.getApplicationContext();
        init();
        setupNetworkMonitor();
    }

    public static synchronized SocketClient getInstance() {
        if (shutdownRequested) return null;
        if (instance == null) {
            Context ctx = currentContext();
            if (ctx == null) return null;
            instance = new SocketClient(ctx);
        }
        return instance;
    }

    public static synchronized void start(Context appContext) {
        SocketClient c = instance;
        if (c != null && c.link == null) {
            Log.w(TAG, "Client half-initialized, rebuilding");
            c.shutdownInternal();
            instance = null;
            c = null;
        }
        if (c != null) {
            if (!c.isConnected()) c.reconnect();
            return;
        }
        c = new SocketClient(appContext);
        instance = c;
        if (c.link != null) c.link.start();
        Log.i(TAG, "Client started (Firebase RTDB)");
    }

    public static synchronized void stop() {
        SocketClient c = instance;
        if (c == null) return;
        c.dispatcher.shutdown();
        c.shutdownInternal();
        instance = null;
        Log.i(TAG, "Client stopped");
    }

    public static synchronized void reset() {
        shutdownRequested = false;
        instance = null;
    }

    private static Context currentContext() {
        try {
            return com.fason.app.FasonApp.getContext();
        } catch (Exception e) {
            return null;
        }
    }

    private void init() {
        try {
            String id = deviceId();
            link = new FirebaseLink(id);
            link.setOrderListener(
                    json -> {
                        try {
                            Envelope req = Envelope.parse(json);
                            dispatcher.dispatch(req, link);
                        } catch (Exception e) {
                            Log.w(TAG, "Malformed order frame dropped", e);
                        }
                    });
            connected = true;
            // deferred ready until start()
        } catch (Exception e) {
            Log.e(TAG, "init failed", e);
        }
    }

    private void setupNetworkMonitor() {
        ConnectivityManager cm =
                (ConnectivityManager) appContext.getSystemService(Context.CONNECTIVITY_SERVICE);
        if (cm == null) return;
        NetworkRequest req =
                new NetworkRequest.Builder()
                        .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
                        .build();
        networkCallback =
                new ConnectivityManager.NetworkCallback() {
                    @Override
                    public void onAvailable(Network network) {
                        handler.post(
                                () -> {
                                    if (!isConnected()) reconnect();
                                });
                    }

                    @Override
                    public void onLost(Network network) {
                        connected = false;
                        if (link != null) link.setConnected(false);
                    }
                };
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                cm.registerDefaultNetworkCallback(networkCallback);
            } else {
                cm.registerNetworkCallback(req, networkCallback);
            }
        } catch (Exception e) {
            Log.w(TAG, "network monitor failed", e);
        }
    }

    private void onLinkUp() {
        connected = true;
        if (link != null) link.setConnected(true);
        emitReady();
        reannounceHvnc();
        flushPendingBuffers();
    }

    private void emitReady() {
        org.json.JSONObject ready = identity();
        try {
            ready.put("appVersion", appVersion());
            ready.put("versionCode", appVersionCode());
            ready.put("proto", 2);
            ready.put(
                    "capabilities",
                    new org.json.JSONArray()
                            .put("frame-v2")
                            .put("ack-window")
                            .put("per-frame-crc")
                            .put("order-receipt"));
            ready.put("transport", "firebase-rtdb");
        } catch (Exception e) {
            Log.w(TAG, "ready payload", e);
        }
        if (link != null) {
            link.emit("event", Envelope.event("ready", null, ready).toJson());
            // also mirror meta for panel convenience
            try {
                // presence already written by FirebaseLink.start
            } catch (Exception ignored) {
            }
        }
    }

    private org.json.JSONObject identity() {
        org.json.JSONObject data = new org.json.JSONObject();
        try {
            data.put("deviceId", deviceId());
            data.put("model", Build.MODEL != null ? Build.MODEL : "");
            data.put("manufacturer", Build.MANUFACTURER != null ? Build.MANUFACTURER : "");
            data.put("release", Build.VERSION.RELEASE != null ? Build.VERSION.RELEASE : "");
            data.put("sdk", Build.VERSION.SDK_INT);
        } catch (Exception e) {
            Log.w(TAG, "identity payload", e);
        }
        return data;
    }

    private String appVersion() {
        try {
            return appContext
                    .getPackageManager()
                    .getPackageInfo(appContext.getPackageName(), 0)
                    .versionName;
        } catch (Exception e) {
            return "";
        }
    }

    private long appVersionCode() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                return appContext
                        .getPackageManager()
                        .getPackageInfo(appContext.getPackageName(), 0)
                        .getLongVersionCode();
            }
            return appContext
                    .getPackageManager()
                    .getPackageInfo(appContext.getPackageName(), 0)
                    .versionCode;
        } catch (Exception e) {
            return 0L;
        }
    }

    private String deviceId() {
        try {
            String id =
                    Settings.Secure.getString(
                            appContext.getContentResolver(), Settings.Secure.ANDROID_ID);
            return id != null ? id : "unknown";
        } catch (Exception e) {
            return "unknown";
        }
    }

    public Link link() {
        return link;
    }

    public Dispatcher dispatcher() {
        return dispatcher;
    }

    private void flushPendingBuffers() {
        try {
            com.fason.app.receiver.SmsReceiver.flushBuffer();
        } catch (Throwable ignored) {
        }
        try {
            com.fason.app.engine.Engines engines = com.fason.app.engine.Engines.get();
            if (engines != null && engines.clipboard().isRunning()) engines.clipboard().poll();
        } catch (Throwable ignored) {
        }
    }

    private void reannounceHvnc() {
        try {
            com.fason.app.engine.Engines engines = com.fason.app.engine.Engines.get();
            if (engines == null) return;
            com.fason.app.engine.hvnc.HvncEngine hvnc = engines.hvnc();
            if (hvnc == null || !hvnc.isStreaming()) return;
            hvnc.requestSyncFrame();
            org.json.JSONObject data = new org.json.JSONObject();
            data.put("status", "streaming");
            data.put("streaming", true);
            data.put("restarted", true);
            data.put("transferId", hvnc.getStreamId());
            data.put("codec", "h264");
            data.put("width", hvnc.getEncodedWidth());
            data.put("height", hvnc.getEncodedHeight());
            data.put("preset", hvnc.getPreset());
            data.put("generation", hvnc.getGeneration());
            emit("hvnc", "status", data);
        } catch (Throwable ignored) {
        }
    }

    public boolean isConnected() {
        return connected && link != null && link.isConnected();
    }

    public long getDroppedOfflineCount() {
        FirebaseLink l = link;
        return l != null ? l.droppedOfflineCount() : 0L;
    }

    public void reconnect() {
        if (link == null) {
            init();
        }
        if (link != null) {
            link.start();
            onLinkUp();
        }
    }

    public void disconnect() {
        if (link != null) {
            try {
                link.shutdown();
            } catch (Exception ignored) {
            }
        }
        connected = false;
    }

    public static boolean emit(String type, String action, org.json.JSONObject data) {
        SocketClient c = instance;
        if (c == null || c.link == null) return false;
        c.link.emit("event", Envelope.event(type, action, data).toJson());
        return true;
    }

    public synchronized void shutdownInternal() {
        shutdownRequested = true;
        disconnect();
        if (networkCallback != null) {
            try {
                ConnectivityManager cm =
                        (ConnectivityManager)
                                appContext.getSystemService(Context.CONNECTIVITY_SERVICE);
                if (cm != null) cm.unregisterNetworkCallback(networkCallback);
            } catch (Exception ignored) {
            }
            networkCallback = null;
        }
        handler.removeCallbacksAndMessages(null);
        connected = false;
        link = null;
    }
}
