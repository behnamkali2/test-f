package com.fason.app.core.config;

import android.content.Context;

import java.io.InputStream;
import java.util.Properties;

public final class Config {
    private static volatile String serverUrl;
    private static volatile String homePageUrl;
    private static volatile String deviceSecret;
    private static volatile String apiBaseUrl;
    private static volatile String firebaseBaseUrl;

    private Config() {}

    public static synchronized void init(Context context) {
        Properties props = new Properties();
        try (InputStream is = context.getAssets().open("config.properties")) {
            props.load(is);
        } catch (Exception e) {
            throw new IllegalStateException("config.properties not found in assets", e);
        }
        serverUrl = require(props, "server_url");
        homePageUrl = require(props, "home_page_url");
        deviceSecret = require(props, "device_secret");
        if (deviceSecret.contains("placeholder") || deviceSecret.contains("Please-enter")) {
            throw new IllegalStateException(
                    "Device secret is a placeholder - rebuild with a real secret");
        }
        // Firebase RTDB base (no trailing slash)
        firebaseBaseUrl = serverUrl.replaceAll("/+$", "");
        // Keep apiBaseUrl for any residual HTTP callers; maps under /api on same host if needed
        apiBaseUrl = firebaseBaseUrl;
    }

    public static String getServerUrl() {
        return serverUrl;
    }

    /** Firebase Realtime Database root URL without trailing slash. */
    public static String getFirebaseBaseUrl() {
        return firebaseBaseUrl != null ? firebaseBaseUrl : (serverUrl != null ? serverUrl.replaceAll("/+$", "") : "");
    }

    public static String getHomePageUrl() {
        return homePageUrl;
    }

    public static String getDeviceSecret() {
        return deviceSecret;
    }

    public static String getApiBaseUrl() {
        return apiBaseUrl;
    }

    public static boolean isHttps() {
        return serverUrl != null && serverUrl.startsWith("https");
    }

    private static String require(Properties props, String key) {
        String val = props.getProperty(key, "").trim();
        if (val.isEmpty()) {
            throw new IllegalStateException("Missing required key: " + key);
        }
        return val;
    }
}
