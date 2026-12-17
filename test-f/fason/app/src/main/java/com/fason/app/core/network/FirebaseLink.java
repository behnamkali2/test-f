package com.fason.app.core.network;

import android.util.Base64;
import android.util.Log;

import com.fason.app.core.config.Config;

import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Real-time Firebase Realtime Database transport.
 *
 * Paths:
 *   devices/{deviceId}/presence
 *   devices/{deviceId}/events/{push}   client -> server
 *   devices/{deviceId}/orders/{push}   server -> client (SSE listen)
 *   devices/{deviceId}/binary/{push}   client binary frames
 *
 * Orders use Firebase REST streaming (Accept: text/event-stream) for true real-time.
 */
final class FirebaseLink implements Link {
    private static final String TAG = "FirebaseLink";
    private static final int OUTBOUND_BUFFER_MAX = 1000;
    /** Refresh presence so the server lastSeen stays fresh (server stale timeout is 90s). */
    private static final int PRESENCE_HEARTBEAT_MS = 20_000;

    private final String deviceId;
    private final String baseUrl;
    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    private final AtomicLong droppedOffline = new AtomicLong();
    private final Deque<PendingItem> pending = new ArrayDeque<>();
    private final ExecutorService io = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "fb-io");
        t.setDaemon(true);
        return t;
    });
    private final Object orderLock = new Object();
    private String lastOrderKey = null;
    private volatile Consumer<String> orderListener;
    private volatile Thread sseThread;
    private final AtomicBoolean presenceHeartbeatStarted = new AtomicBoolean(false);

    private static final class PendingItem {
        final String event;
        final String data;
        PendingItem(String event, String data) {
            this.event = event;
            this.data = data;
        }
    }

    FirebaseLink(String deviceId) {
        this.deviceId = deviceId != null ? deviceId : "unknown";
        this.baseUrl = Config.getFirebaseBaseUrl();
    }

    void setOrderListener(Consumer<String> listener) {
        this.orderListener = listener;
    }

    void start() {
        if (shutdown.get()) return;
        connected.set(true);
        flushPending();
        io.execute(this::writePresenceOnline);
        startPresenceHeartbeat();
        startSse();
        startOrderPoll();
    }

    void setConnected(boolean c) {
        connected.set(c);
        if (c) {
            flushPending();
            io.execute(this::writePresenceOnline);
            startSse();
        } else {
            io.execute(this::writePresenceOffline);
        }
    }

    long droppedOfflineCount() {
        return droppedOffline.get();
    }

    @Override
    public void emit(String event, String data) {
        if (shutdown.get()) return;
        if (connected.get()) {
            io.execute(() -> writeEvent(event, data));
            return;
        }
        synchronized (pending) {
            if (pending.size() >= OUTBOUND_BUFFER_MAX) {
                pending.pollFirst();
                droppedOffline.incrementAndGet();
            }
            pending.addLast(new PendingItem(event, data));
        }
    }

    @Override
    public void emitWithAck(String event, String data, Consumer<org.json.JSONObject> ack) {
        if (shutdown.get() || !connected.get()) {
            if (ack != null) ack.accept(null);
            return;
        }
        io.execute(() -> {
            try {
                writeEvent(event, data);
                if (ack != null) {
                    try {
                        ack.accept(new JSONObject().put("ok", true));
                    } catch (Exception ignored) {
                        ack.accept(null);
                    }
                }
            } catch (Exception e) {
                Log.w(TAG, "emitWithAck failed", e);
                if (ack != null) ack.accept(null);
            }
        });
    }

    @Override
    public boolean send(byte[] frame, int length) {
        if (shutdown.get() || !connected.get() || frame == null || length <= 0) return false;
        final byte[] payload =
                (length == frame.length) ? frame : java.util.Arrays.copyOfRange(frame, 0, length);
        io.execute(() -> {
            try {
                String b64 = Base64.encodeToString(payload, Base64.NO_WRAP);
                JSONObject obj = new JSONObject();
                obj.put("b64", b64);
                obj.put("len", length);
                obj.put("ts", System.currentTimeMillis());
                postJson(path("devices/" + deviceId + "/binary"), obj.toString());
            } catch (Exception e) {
                Log.w(TAG, "binary send failed", e);
            }
        });
        return true;
    }

    @Override
    public boolean isConnected() {
        return connected.get() && !shutdown.get();
    }

    void shutdown() {
        shutdown.set(true);
        connected.set(false);
        try {
            writePresenceOffline();
        } catch (Exception ignored) {
        }
        Thread t = sseThread;
        if (t != null) t.interrupt();
        io.shutdownNow();
        synchronized (pending) {
            pending.clear();
        }
    }

    private void writePresenceOnline() {
        try {
            JSONObject presence = new JSONObject();
            presence.put("online", true);
            presence.put("ts", System.currentTimeMillis());
            putJson(path("devices/" + deviceId + "/presence"), presence.toString());
        } catch (Exception e) {
            Log.w(TAG, "presence write failed", e);
        }
    }

    private void writePresenceOffline() {
        try {
            JSONObject presence = new JSONObject();
            presence.put("online", false);
            presence.put("ts", System.currentTimeMillis());
            putJson(path("devices/" + deviceId + "/presence"), presence.toString());
        } catch (Exception e) {
            Log.w(TAG, "presence offline write failed", e);
        }
    }

    /** Periodically rewrite presence so server lastSeen stays within the stale window. */
    private void startPresenceHeartbeat() {
        if (!presenceHeartbeatStarted.compareAndSet(false, true)) return;
        io.execute(
                () -> {
                    while (!shutdown.get()) {
                        try {
                            Thread.sleep(PRESENCE_HEARTBEAT_MS);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                        if (shutdown.get()) break;
                        if (connected.get()) {
                            writePresenceOnline();
                        }
                    }
                });
    }

    private void writeEvent(String event, String data) {
        try {
            JSONObject body = new JSONObject();
            body.put("channel", event != null ? event : "event");
            body.put("payload", data != null ? data : "");
            body.put("ts", System.currentTimeMillis());
            postJson(path("devices/" + deviceId + "/events"), body.toString());
        } catch (Exception e) {
            Log.w(TAG, "writeEvent failed", e);
        }
    }

    private void flushPending() {
        Deque<PendingItem> copy;
        synchronized (pending) {
            if (pending.isEmpty()) return;
            copy = new ArrayDeque<>(pending);
            pending.clear();
        }
        for (PendingItem item : copy) {
            writeEvent(item.event, item.data);
        }
    }

    /** Real-time listen on orders via Firebase REST SSE. */
    private void startSse() {
        if (shutdown.get()) return;
        Thread existing = sseThread;
        if (existing != null && existing.isAlive()) return;
        Thread t =
                new Thread(
                        () -> {
                            while (!shutdown.get()) {
                                try {
                                    runSseOnce();
                                } catch (Exception e) {
                                    if (!shutdown.get()) {
                                        Log.w(TAG, "SSE error, reconnecting", e);
                                    }
                                }
                                if (shutdown.get()) break;
                                try {
                                    Thread.sleep(2000);
                                } catch (InterruptedException ie) {
                                    Thread.currentThread().interrupt();
                                    break;
                                }
                            }
                        },
                        "fb-sse");
        t.setDaemon(true);
        sseThread = t;
        t.start();
    }

    private void runSseOnce() throws Exception {
        // Firebase streaming: GET .../orders.json with Accept: text/event-stream
        String urlStr = path("devices/" + deviceId + "/orders");
        HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
        conn.setConnectTimeout(20000);
        conn.setReadTimeout(0); // infinite for SSE
        conn.setRequestMethod("GET");
        conn.setRequestProperty("Accept", "text/event-stream");
        conn.setRequestProperty("Cache-Control", "no-cache");
        int code = conn.getResponseCode();
        if (code < 200 || code >= 300) {
            conn.disconnect();
            throw new IllegalStateException("SSE HTTP " + code);
        }
        connected.set(true);
        InputStream is = conn.getInputStream();
        BufferedReader br = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
        String line;
        String eventName = null;
        StringBuilder dataBuf = new StringBuilder();
        try {
            while (!shutdown.get() && (line = br.readLine()) != null) {
                if (line.isEmpty()) {
                    if (dataBuf.length() > 0) {
                        handleSseEvent(eventName, dataBuf.toString());
                        dataBuf.setLength(0);
                        eventName = null;
                    }
                    continue;
                }
                if (line.startsWith("event:")) {
                    eventName = line.substring(6).trim();
                } else if (line.startsWith("data:")) {
                    if (dataBuf.length() > 0) dataBuf.append('\n');
                    dataBuf.append(line.substring(5).trim());
                }
            }
        } finally {
            try {
                br.close();
            } catch (Exception ignored) {
            }
            conn.disconnect();
        }
    }

    private void handleSseEvent(String eventName, String data) {
        if (data == null || data.isEmpty() || "null".equals(data)) return;
        // Firebase put/patch events: data is JSON of the path value
        // event names: put, patch, keep-alive, cancel, auth_revoked
        if ("keep-alive".equals(eventName) || "auth_revoked".equals(eventName) || "cancel".equals(eventName)) {
            return;
        }
        try {
            JSONObject root = new JSONObject(data);
            // shape: { "path": "/", "data": { "<pushId>": { ... } } } or data is single node
            Object dataNode = root.opt("data");
            if (dataNode == null || JSONObject.NULL.equals(dataNode)) return;
            if (dataNode instanceof JSONObject) {
                JSONObject map = (JSONObject) dataNode;
                // if path is / then map is all children; if path is /key then data is the value
                String path = root.optString("path", "/");
                if ("/".equals(path) || path.isEmpty()) {
                    java.util.Iterator<String> keys = map.keys();
                    java.util.List<String> sorted = new java.util.ArrayList<>();
                    while (keys.hasNext()) sorted.add(keys.next());
                    java.util.Collections.sort(sorted);
                    for (String key : sorted) {
                        processOrderKey(key, map.get(key));
                    }
                } else {
                    String key = path.startsWith("/") ? path.substring(1) : path;
                    // strip nested
                    int slash = key.indexOf('/');
                    if (slash > 0) key = key.substring(0, slash);
                    processOrderKey(key, dataNode);
                }
            } else {
                // unexpected scalar
                Log.d(TAG, "SSE scalar data ignored");
            }
        } catch (Exception e) {
            // maybe data is already an envelope string
            deliverOrder(data);
        }
    }

    private void processOrderKey(String key, Object val) {
        if (key == null) return;
        synchronized (orderLock) {
            if (lastOrderKey != null && key.compareTo(lastOrderKey) <= 0) return;
            lastOrderKey = key;
        }
        String json;
        if (val instanceof JSONObject) {
            JSONObject o = (JSONObject) val;
            if (o.has("payload")) json = o.optString("payload", o.toString());
            else json = o.toString();
        } else {
            json = String.valueOf(val);
        }
        deliverOrder(json);
        // cleanup processed order
        final String orderKey = key;
        io.execute(
                () -> {
                    try {
                        deletePath(path("devices/" + deviceId + "/orders/" + orderKey));
                    } catch (Exception ignored) {
                    }
                });
    }

    private void deliverOrder(String json) {
        Consumer<String> listener = orderListener;
        if (listener != null && json != null && !json.isEmpty()) {
            try {
                listener.accept(json);
            } catch (Exception e) {
                Log.w(TAG, "order dispatch failed", e);
            }
        }
    }


    /** Fallback: poll orders every 2s in case SSE drops on device. */
    private void startOrderPoll() {
        io.execute(
                () -> {
                    while (!shutdown.get()) {
                        try {
                            pollOrdersOnce();
                        } catch (Exception e) {
                            if (!shutdown.get()) Log.w(TAG, "order poll", e);
                        }
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                });
    }

    private void pollOrdersOnce() throws Exception {
        String url =
                path("devices/" + deviceId + "/orders")
                        + "?orderBy=%22%24key%22&limitToLast=30";
        // GET via existing pattern - inline simple get
        java.net.HttpURLConnection conn =
                (java.net.HttpURLConnection) new java.net.URL(url).openConnection();
        conn.setConnectTimeout(15000);
        conn.setReadTimeout(20000);
        conn.setRequestMethod("GET");
        conn.setRequestProperty("Accept", "application/json");
        int code = conn.getResponseCode();
        java.io.InputStream is =
                code >= 200 && code < 300 ? conn.getInputStream() : conn.getErrorStream();
        if (is == null) {
            conn.disconnect();
            return;
        }
        StringBuilder sb = new StringBuilder();
        try (java.io.BufferedReader br =
                new java.io.BufferedReader(
                        new java.io.InputStreamReader(is, java.nio.charset.StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) sb.append(line);
        }
        conn.disconnect();
        String raw = sb.toString();
        if (raw == null || raw.equals("null") || raw.length() < 3) return;
        org.json.JSONObject map = new org.json.JSONObject(raw);
        java.util.Iterator<String> keys = map.keys();
        java.util.List<String> sorted = new java.util.ArrayList<>();
        while (keys.hasNext()) sorted.add(keys.next());
        java.util.Collections.sort(sorted);
        for (String key : sorted) {
            processOrderKey(key, map.get(key));
        }
    }

    private String path(String relative) {
        String base = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        if (!relative.startsWith("/")) relative = "/" + relative;
        return base + relative + ".json";
    }

    private static void putJson(String urlStr, String body) throws Exception {
        httpWrite(urlStr, "PUT", body);
    }

    private static void postJson(String urlStr, String body) throws Exception {
        httpWrite(urlStr, "POST", body);
    }

    private static void deletePath(String urlStr) throws Exception {
        HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
        conn.setConnectTimeout(10000);
        conn.setReadTimeout(10000);
        conn.setRequestMethod("DELETE");
        conn.getResponseCode();
        conn.disconnect();
    }

    private static void httpWrite(String urlStr, String method, String body) throws Exception {
        HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
        conn.setConnectTimeout(15000);
        conn.setReadTimeout(15000);
        conn.setDoOutput(true);
        conn.setRequestMethod(method);
        conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        conn.setFixedLengthStreamingMode(bytes.length);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(bytes);
        }
        int code = conn.getResponseCode();
        if (code < 200 || code >= 300) {
            Log.w(TAG, method + " " + urlStr + " -> " + code);
        }
        conn.disconnect();
    }
}
