package com.leogao.payflow.account;

import com.leogao.payflow.common.ApiException;
import org.springframework.http.HttpStatus;

import java.util.UUID;

public class InsufficientFundsException extends ApiException {

    public InsufficientFundsException(UUID accountId, long balance, long requested) {
        super(HttpStatus.UNPROCESSABLE_ENTITY, "INSUFFICIENT_FUNDS",
                "Account %s has balance %d, cannot debit %d".formatted(accountId, balance, requested));
    }
}
