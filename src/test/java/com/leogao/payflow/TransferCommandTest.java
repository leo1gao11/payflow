package com.leogao.payflow;

import com.leogao.payflow.transfer.TransferCommand;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TransferCommandTest {

    private final UUID a = UUID.randomUUID();
    private final UUID b = UUID.randomUUID();

    @Test
    void identicalRequestsHaveTheSameFingerprint() {
        assertThat(new TransferCommand(a, b, 100, "USD", "x").fingerprint())
                .isEqualTo(new TransferCommand(a, b, 100, "USD", "x").fingerprint())
                .hasSize(64);
    }

    @Test
    void anyFieldChangeChangesTheFingerprint() {
        String base = new TransferCommand(a, b, 100, "USD", "x").fingerprint();
        assertThat(new TransferCommand(b, a, 100, "USD", "x").fingerprint()).isNotEqualTo(base);
        assertThat(new TransferCommand(a, b, 101, "USD", "x").fingerprint()).isNotEqualTo(base);
        assertThat(new TransferCommand(a, b, 100, "EUR", "x").fingerprint()).isNotEqualTo(base);
        assertThat(new TransferCommand(a, b, 100, "USD", "y").fingerprint()).isNotEqualTo(base);
    }
}
