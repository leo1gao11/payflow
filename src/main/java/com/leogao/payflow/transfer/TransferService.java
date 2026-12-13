package com.leogao.payflow.transfer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.leogao.payflow.account.Account;
import com.leogao.payflow.account.AccountRepository;
import com.leogao.payflow.common.ApiException;
import com.leogao.payflow.outbox.OutboxEvent;
import com.leogao.payflow.outbox.OutboxRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Moves money between accounts.
 *
 * <p>Guarantees:
 * <ul>
 *   <li><b>Atomicity</b> – balance updates, the two ledger entries and the outbox event
 *       commit or roll back together.</li>
 *   <li><b>No lost updates</b> – both accounts are row-locked (SELECT ... FOR UPDATE) in a
 *       fixed id order, so concurrent transfers serialize and cannot deadlock.</li>
 *   <li><b>Exactly-once effect per Idempotency-Key</b> – the key has a UNIQUE constraint.
 *       A retry returns the original transfer; a racing duplicate loses on the constraint,
 *       its transaction rolls back, and it also returns the original.</li>
 * </ul>
 */
@Service
public class TransferService {

    public static final String EVENT_TRANSFER_COMPLETED = "TransferCompleted";

    private final AccountRepository accounts;
    private final TransferRepository transfers;
    private final LedgerEntryRepository ledger;
    private final OutboxRepository outbox;
    private final ObjectMapper json;
    private final TransactionTemplate tx;

    public TransferService(AccountRepository accounts, TransferRepository transfers,
                           LedgerEntryRepository ledger, OutboxRepository outbox,
                           ObjectMapper json, PlatformTransactionManager txManager) {
        this.accounts = accounts;
        this.transfers = transfers;
        this.ledger = ledger;
        this.outbox = outbox;
        this.json = json;
        this.tx = new TransactionTemplate(txManager);
    }

    public record Result(Transfer transfer, boolean replayed) {}

    public Result transfer(String idempotencyKey, TransferCommand cmd) {
        String fingerprint = cmd.fingerprint();

        Optional<Transfer> existing = transfers.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) {
            return replay(existing.get(), fingerprint);
        }

        try {
            Transfer created = tx.execute(status -> execute(idempotencyKey, fingerprint, cmd));
            return new Result(created, false);
        } catch (DataIntegrityViolationException e) {
            // A concurrent request with the same key committed first.
            Transfer winner = transfers.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
            return replay(winner, fingerprint);
        }
    }

    private Result replay(Transfer original, String fingerprint) {
        if (!original.getRequestHash().equals(fingerprint)) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key was already used with a different request body");
        }
        return new Result(original, true);
    }

    private Transfer execute(String idempotencyKey, String fingerprint, TransferCommand cmd) {
        if (cmd.sourceAccount().equals(cmd.targetAccount())) {
            throw ApiException.unprocessable("SAME_ACCOUNT", "Source and target must differ");
        }

        List<Account> locked = accounts.lockAllByIdOrdered(Set.of(cmd.sourceAccount(), cmd.targetAccount()));
        Account source = find(locked, cmd.sourceAccount());
        Account target = find(locked, cmd.targetAccount());

        if (!source.getCurrency().equals(cmd.currency()) || !target.getCurrency().equals(cmd.currency())) {
            throw ApiException.unprocessable("CURRENCY_MISMATCH",
                    "Both accounts must be in " + cmd.currency());
        }

        Transfer transfer = transfers.saveAndFlush(new Transfer(idempotencyKey, fingerprint,
                source.getId(), target.getId(), cmd.amount(), cmd.currency(), cmd.description()));

        source.apply(-cmd.amount());
        target.apply(cmd.amount());

        ledger.save(new LedgerEntry(transfer.getId(), source.getId(), -cmd.amount()));
        ledger.save(new LedgerEntry(transfer.getId(), target.getId(), cmd.amount()));

        outbox.save(new OutboxEvent("Transfer", transfer.getId(), EVENT_TRANSFER_COMPLETED,
                toJson(transfer)));

        return transfer;
    }

    private static Account find(List<Account> locked, UUID id) {
        return locked.stream()
                .filter(a -> a.getId().equals(id))
                .findFirst()
                .orElseThrow(() -> ApiException.notFound("Account " + id));
    }

    private String toJson(Transfer t) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("type", EVENT_TRANSFER_COMPLETED);
        body.put("transferId", t.getId());
        body.put("sourceAccount", t.getSourceAccount());
        body.put("targetAccount", t.getTargetAccount());
        body.put("amount", t.getAmount());
        body.put("currency", t.getCurrency());
        body.put("occurredAt", t.getCreatedAt().toString());
        try {
            return json.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
