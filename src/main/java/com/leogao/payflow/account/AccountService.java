package com.leogao.payflow.account;

import com.leogao.payflow.common.ApiException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Service
public class AccountService {

    /** Treasury account per currency, seeded by the V1 migration. */
    public static final Map<String, UUID> TREASURY = Map.of(
            "USD", UUID.fromString("00000000-0000-0000-0000-000000000840"),
            "EUR", UUID.fromString("00000000-0000-0000-0000-000000000978"),
            "CNY", UUID.fromString("00000000-0000-0000-0000-000000000156"));

    public static final Set<String> SUPPORTED_CURRENCIES = TREASURY.keySet();

    private final AccountRepository accounts;

    public AccountService(AccountRepository accounts) {
        this.accounts = accounts;
    }

    @Transactional
    public Account open(String ownerName, String currency) {
        String ccy = currency.toUpperCase();
        if (!SUPPORTED_CURRENCIES.contains(ccy)) {
            throw ApiException.unprocessable("UNSUPPORTED_CURRENCY",
                    "Currency must be one of " + SUPPORTED_CURRENCIES);
        }
        return accounts.save(new Account(ownerName, ccy));
    }

    @Transactional(readOnly = true)
    public Account get(UUID id) {
        return accounts.findById(id).orElseThrow(() -> ApiException.notFound("Account " + id));
    }

    public static UUID treasuryFor(String currency) {
        UUID id = TREASURY.get(currency);
        if (id == null) {
            throw ApiException.unprocessable("UNSUPPORTED_CURRENCY", "No treasury for " + currency);
        }
        return id;
    }
}
