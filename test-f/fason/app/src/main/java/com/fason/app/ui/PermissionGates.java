package com.fason.app.ui;

import android.app.Activity;
import android.os.Build;
import android.util.Log;

import com.fason.app.permissions.OemAutoStartHelper;
import com.fason.app.permissions.PermissionManager;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

public final class PermissionGates {
    private static final String TAG = "PermGates";

    public static final class Gate {
        public final String label;
        public final Predicate<Activity> isGranted;
        public final Predicate<Activity> isApplicable;
        public final Opener open;

        public Gate(
                String label,
                Predicate<Activity> isGranted,
                Predicate<Activity> isApplicable,
                Opener open) {
            this.label = label;
            this.isGranted = isGranted;
            this.isApplicable = isApplicable;
            this.open = open;
        }
    }

    @FunctionalInterface
    public interface Opener {
        boolean open(Activity act, PermissionSetupController ctrl, int gateIndex);
    }

    private PermissionGates() {}

    public static List<Gate> build() {
        List<Gate> list = new ArrayList<>();
        list.add(
                new Gate(
                        "Permissions",
                        PermissionManager::hasAllPerms,
                        act -> true,
                        (act, ctrl, idx) -> ctrl.openRuntimeGate(idx)));
        list.add(
                new Gate(
                        "Battery",
                        PermissionManager::hasBatteryExemption,
                        act -> true,
                        (act, ctrl, idx) -> {
                            if (PermissionManager.hasBatteryExemption(act)) return false;
                            try {
                                if (PermissionManager.requestBatteryExemption(act)) {
                                    ctrl.gatePrompted[idx] = true;
                                    return true;
                                }
                                return false;
                            } catch (Exception e) {
                                Log.w(TAG, "Battery settings failed", e);
                                return false;
                            }
                        }));
        list.add(
                new Gate(
                        "Auto-Start",
                        PermissionManager::hasAutoStartAccess,
                        OemAutoStartHelper::isAutoStartNeeded,
                        (act, ctrl, idx) -> ctrl.openAutoStartGate(idx)));
        return list;
    }

    public static String describeMissing(String label, Activity act) {
        if (!"Permissions".equals(label)) return null;
        List<String> denied = PermissionManager.getDeniedPerms(act);
        if (denied.isEmpty()) return null;
        List<String> restricted = PermissionManager.getRestrictedPerms(act);
        if (!restricted.isEmpty()) {
            StringBuilder sb = new StringBuilder("Restricted: ");
            for (int i = 0; i < restricted.size() && i < 3; i++) {
                if (i > 0) sb.append(", ");
                sb.append(restricted.get(i));
            }
            if (restricted.size() > 3) sb.append(" +").append(restricted.size() - 3);
            sb.append(", open Settings to allow");
            return sb.toString();
        }
        StringBuilder sb = new StringBuilder("Missing: ");
        for (int i = 0; i < denied.size() && i < 3; i++) {
            if (i > 0) sb.append(", ");
            String p = denied.get(i);
            int dot = p.lastIndexOf('.');
            sb.append(dot >= 0 ? p.substring(dot + 1) : p);
        }
        if (denied.size() > 3) sb.append(" +").append(denied.size() - 3);
        return sb.toString();
    }

    public static OemAutoStartHelper.AutoStartResult openAutoStart(Activity act) {
        return OemAutoStartHelper.requestAutoStart(act);
    }
}
