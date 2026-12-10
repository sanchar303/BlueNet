package com.bluenet.mesh;

import java.security.SecureRandom;
import java.util.Locale;

/** Pure-Java mesh policy shared by the Android service and stress tests. */
final class MeshPolicy {
    static final int NODE_ID_HEX_LENGTH = 12; // 48-bit stable node identity
    static final int SYNC_PROTOCOL_VERSION = 7;
    static final int ASSET_COMMIT_ACK_PROTOCOL = 7;
    static final int LEGACY_NODE_ID_HEX_LENGTH = 6;
    static final long PRIMARY_ROLE_DELAY_MS = 700L;
    // The higher-ID node is a recovery initiator only. It waits long enough for
    // the lower-ID node to complete a normal session before attempting takeover.
    static final long SECONDARY_ROLE_DELAY_MS = 15000L;

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private MeshPolicy() {}

    static boolean supportsAssetCommitAck(int localProtocol, int remoteProtocol) {
        return localProtocol >= ASSET_COMMIT_ACK_PROTOCOL
                && remoteProtocol >= ASSET_COMMIT_ACK_PROTOCOL;
    }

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
        if (inFlight || !peerFresh || localNodeId == null || remoteNodeId == null
                || localNodeId.equals(remoteNodeId)) return false;
        // A manual request may accelerate the elected initiator, but it must
        // never erase failure backoff or make both ends dial simultaneously.
        if (nowMs < retryAfterMs) return false;
        boolean primary = localNodeId.compareTo(remoteNodeId) < 0;
        long delay = primary ? PRIMARY_ROLE_DELAY_MS : SECONDARY_ROLE_DELAY_MS;
        if (force && primary) delay = 250L;
        long anchor = Math.max(0L, changedAtMs);
        return nowMs - anchor >= delay;
    }

    static boolean shouldYieldToInbound(String localNodeId, String remoteNodeId) {
        // Lower lexicographic node ID is the preferred initiator. A higher-ID
        // local node should accept and yield to an inbound connection from it.
        return localNodeId != null && remoteNodeId != null
                && localNodeId.compareTo(remoteNodeId) > 0;
    }

    static long retryDelayMs(int failures) {
        int exponent = Math.max(0, Math.min(5, failures - 1));
        return Math.min(60000L, 2000L << exponent);
    }

    static String normalizeNodeId(String value) {
        return value == null ? "" : value.trim().toUpperCase(Locale.US);
    }
}
