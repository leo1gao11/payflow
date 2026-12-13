package com.leogao.payflow.account;

import com.leogao.payflow.transfer.LedgerEntry;
import com.leogao.payflow.transfer.LedgerEntryRepository;
import com.leogao.payflow.transfer.TransferCommand;
import com.leogao.payflow.transfer.TransferService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/accounts")
public class AccountController {

    private final AccountService accounts;
    private final TransferService transfers;
    private final LedgerEntryRepository ledger;

    public AccountController(AccountService accounts, TransferService transfers, LedgerEntryRepository ledger) {
        this.accounts = accounts;
        this.transfers = transfers;
        this.ledger = ledger;
    }

    public record OpenAccountRequest(@NotBlank @Size(max = 200) String ownerName,
                                     @NotBlank @Size(min = 3, max = 3) String currency) {}

    public record DepositRequest(@Positive long amount) {}

    public record AccountResponse(UUID id, String ownerName, String currency, long balance, Instant createdAt) {
        static AccountResponse of(Account a) {
            return new AccountResponse(a.getId(), a.getOwnerName(), a.getCurrency(), a.getBalance(), a.getCreatedAt());
        }
    }

    public record EntryResponse(long id, UUID transferId, long amount, Instant createdAt) {
        static EntryResponse of(LedgerEntry e) {
            return new EntryResponse(e.getId(), e.getTransferId(), e.getAmount(), e.getCreatedAt());
        }
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public AccountResponse open(@Valid @RequestBody OpenAccountRequest req) {
        return AccountResponse.of(accounts.open(req.ownerName(), req.currency()));
    }

    @GetMapping("/{id}")
    public AccountResponse get(@PathVariable UUID id) {
        return AccountResponse.of(accounts.get(id));
    }

    /** Funds an account from the currency's treasury. Same idempotency rules as transfers. */
    @PostMapping("/{id}/deposits")
    public ResponseEntity<AccountResponse> deposit(@PathVariable UUID id,
                                                   @RequestHeader("Idempotency-Key") @Size(min = 1, max = 100) String key,
                                                   @Valid @RequestBody DepositRequest req) {
        Account account = accounts.get(id);
        TransferService.Result result = transfers.transfer(key, new TransferCommand(
                AccountService.treasuryFor(account.getCurrency()), id, req.amount(),
                account.getCurrency(), "deposit"));
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED)
                .header("Idempotent-Replayed", String.valueOf(result.replayed()))
                .body(AccountResponse.of(accounts.get(id)));
    }

    @GetMapping("/{id}/entries")
    public List<EntryResponse> entries(@PathVariable UUID id,
                                       @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        accounts.get(id); // 404 if missing
        return ledger.findByAccountIdOrderByIdDesc(id, PageRequest.of(0, limit)).stream()
                .map(EntryResponse::of)
                .toList();
    }
}
