package com.bluenet.mesh;

import java.security.SecureRandom;
import java.util.Locale;

/** Pure-Java mesh policy shared by the Android service and stress tests. */
final class MeshPolicy {
    static final int NODE_ID_HEX_LENGTH = 12; // 48-bit stable node identity
    static final int LEGACY_NODE_ID_HEX_LENGTH = 6;
    static final long PRIMARY_ROLE_DELAY_MS = 700L;
    static final long SECONDARY_ROLE_DELAY_MS = 5500L;

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private MeshPolicy() {}

    static String createNodeId(SecureRandom random) {
        byte[] bytes = new byte[6];
        random.nextBytes(bytes);
        char[] out = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int value = bytes[i] & 0xff;
            out[i * 2] = HEX[value >>> 4];
            out[i * 2 + 1] = HEX[value & 0x0f];
        }
        return new String(out);
    }

    static String legacyAlias(String nodeId) {
        if (nodeId == null || nodeId.length() < LEGACY_NODE_ID_HEX_LENGTH) return "";
        return nodeId.substring(0, LEGACY_NODE_ID_HEX_LENGTH);
    }

    static boolean isValidNodeId(String value) {
        if (value == null || (value.length() != LEGACY_NODE_ID_HEX_LENGTH
                && value.length() != NODE_ID_HEX_LENGTH)) return false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'A' && c <= 'F')
                    || (c >= 'a' && c <= 'f'))) return false;
        }
        return true;
    }

    static long roleDelayMs(String localNodeId, String remoteNodeId) {
        if (localNodeId == null || remoteNodeId == null) return SECONDARY_ROLE_DELAY_MS;
        return localNodeId.compareTo(remoteNodeId) < 0
                ? PRIMARY_ROLE_DELAY_MS : SECONDARY_ROLE_DELAY_MS;
    }

    static boolean shouldInitiate(String localNodeId, String remoteNodeId,
                                  long nowMs, long changedAtMs, long retryAfterMs,
                                  boolean inFlight, boolean peerFresh, boolean force) {
        if (inFlight || !peerFresh) return false;
        if (!force && nowMs < retryAfterMs) return false;
        long anchor = Math.max(0L, changedAtMs);
        long delay = roleDelayMs(localNodeId, remoteNodeId);
        if (force) delay = localNodeId != null && remoteNodeId != null
                && localNodeId.compareTo(remoteNodeId) < 0 ? 250L : 1800L;
        return nowMs - anchor >= delay;
    }

    static long retryDelayMs(int failures) {
        int exponent = Math.max(0, Math.min(5, failures - 1));
        return Math.min(60000L, 2000L << exponent);
    }

    static String normalizeNodeId(String value) {
        return value == null ? "" : value.trim().toUpperCase(Locale.US);
    }
}
