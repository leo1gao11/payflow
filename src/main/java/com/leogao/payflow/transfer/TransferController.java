package com.leogao.payflow.transfer;

import com.leogao.payflow.common.ApiException;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/transfers")
public class TransferController {

    static final String IDEMPOTENCY_HEADER = "Idempotency-Key";

    private final TransferService service;
    private final TransferRepository transfers;

    public TransferController(TransferService service, TransferRepository transfers) {
        this.service = service;
        this.transfers = transfers;
    }

    public record CreateTransferRequest(
            @NotNull UUID sourceAccount,
            @NotNull UUID targetAccount,
            @Positive long amount,
            @NotNull @Pattern(regexp = "[A-Z]{3}") String currency,
            @Size(max = 500) String description) {}

    public record TransferResponse(UUID id, UUID sourceAccount, UUID targetAccount, long amount,
                                   String currency, String description, Instant createdAt) {
        static TransferResponse of(Transfer t) {
            return new TransferResponse(t.getId(), t.getSourceAccount(), t.getTargetAccount(),
                    t.getAmount(), t.getCurrency(), t.getDescription(), t.getCreatedAt());
        }
    }

    /**
     * Returns 201 on first execution and 200 with the original body when the same
     * Idempotency-Key is replayed. The {@code Idempotent-Replayed} header tells them apart.
     */
    @PostMapping
    public ResponseEntity<TransferResponse> create(
            @RequestHeader(IDEMPOTENCY_HEADER) @Size(min = 1, max = 100) String idempotencyKey,
            @Valid @RequestBody CreateTransferRequest req) {
        TransferService.Result result = service.transfer(idempotencyKey, new TransferCommand(
                req.sourceAccount(), req.targetAccount(), req.amount(), req.currency(), req.description()));
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED)
                .header("Idempotent-Replayed", String.valueOf(result.replayed()))
                .body(TransferResponse.of(result.transfer()));
    }

    @GetMapping("/{id}")
    public TransferResponse get(@PathVariable UUID id) {
        return transfers.findById(id)
                .map(TransferResponse::of)
                .orElseThrow(() -> ApiException.notFound("Transfer " + id));
    }
}
