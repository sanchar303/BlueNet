package com.bluenet.mesh;

import java.security.SecureRandom;
import java.util.HashSet;
import java.util.Set;

public final class MeshPolicyTest {
    public static void main(String[] args) {
        SecureRandom random = new SecureRandom();
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            String id = MeshPolicy.createNodeId(random);
            check(id.length() == 12, "node ID must be 48-bit hex");
            check(MeshPolicy.isValidNodeId(id), "generated node ID must validate");
            check(ids.add(id), "duplicate generated ID in 10,000 samples");
            check(MeshPolicy.legacyAlias(id).equals(id.substring(0, 6)), "legacy alias must be first 6 characters");
        }
        check(MeshPolicy.isValidNodeId("ABC123"), "legacy 24-bit IDs remain readable");
        check(!MeshPolicy.isValidNodeId("ABC12Z"), "invalid hex IDs must be rejected");
        check(!MeshPolicy.isValidNodeId("12345"), "short IDs must be rejected");

        String low = "000000000001";
        String high = "FFFFFFFFFFFF";
        long change = 1000L;
        check(MeshPolicy.shouldInitiate(low, high, change + 1000L, change, 0L, false, true, false),
                "primary node should initiate after short role delay");
        check(!MeshPolicy.shouldInitiate(high, low, change + 1000L, change, 0L, false, true, false),
                "secondary should not race the primary");
        check(!MeshPolicy.shouldInitiate(high, low, change + MeshPolicy.SECONDARY_ROLE_DELAY_MS - 1L,
                change, 0L, false, true, false), "secondary must wait for the primary election window");
        check(MeshPolicy.shouldInitiate(high, low, change + MeshPolicy.SECONDARY_ROLE_DELAY_MS + 1L,
                change, 0L, false, true, false), "secondary should provide a delayed recovery fallback");
        check(MeshPolicy.shouldYieldToInbound(high, low), "higher ID must yield to lower-ID inbound initiator");
        check(!MeshPolicy.shouldYieldToInbound(low, high), "lower ID keeps initiator role");
        check(!MeshPolicy.shouldInitiate(low, high, change + 1000L, change, 0L, true, true, true),
                "in-flight peers must never be scheduled twice");
        check(!MeshPolicy.shouldInitiate(low, high, change + 1000L, change, 0L, false, false, true),
                "stale peers must not be dialed");
        check(!MeshPolicy.shouldInitiate(low, high, change + 1000L, change, 5000L, false, true, false),
                "retry backoff must be respected");
        check(!MeshPolicy.shouldInitiate(low, high, change + 300L, change, 5000L, false, true, true),
                "manual sync must not erase retry backoff");
        check(MeshPolicy.shouldInitiate(low, high, change + 300L, change, 0L, false, true, true),
                "manual sync may accelerate only the elected primary");
        check(!MeshPolicy.shouldInitiate(high, low, change + 1000L, change, 0L, false, true, true),
                "manual sync must not promote the secondary into a simultaneous initiator");

        check(MeshPolicy.retryDelayMs(1) == 2000L, "first retry delay");
        check(MeshPolicy.retryDelayMs(2) == 4000L, "second retry delay");
        check(MeshPolicy.retryDelayMs(10) <= 60000L, "retry delay cap");
        check(!MeshPolicy.supportsAssetCommitAck(7, 6), "v7 must not wait for ACK from v6 peer");
        check(!MeshPolicy.supportsAssetCommitAck(6, 7), "v6 peer must not be expected to send v7 ACK");
        check(MeshPolicy.supportsAssetCommitAck(7, 7), "v7 peers negotiate asset commit ACK");
        check(MeshPolicy.supportsAssetCommitAck(8, 7), "future peer remains compatible with v7 ACK");
        System.out.println("MeshPolicyTest: PASS (10,000 IDs and scheduler cases)");
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
