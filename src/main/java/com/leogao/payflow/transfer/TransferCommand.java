package com.leogao.payflow.transfer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

/**
 * A validated request to move {@code amount} minor units from one account to another.
 */
public record TransferCommand(UUID sourceAccount, UUID targetAccount, long amount, String currency,
                              String description) {

    /**
     * Fingerprint of the request body. Re-using an Idempotency-Key with a different body
     * is a client bug and is rejected rather than silently replayed.
     */
    public String fingerprint() {
        String canonical = String.join("|",
                sourceAccount.toString(), targetAccount.toString(), Long.toString(amount),
                currency, description == null ? "" : description);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
