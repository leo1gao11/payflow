-- Accounts hold a cached balance in minor units (e.g. cents).
-- The ledger_entry table is the source of truth; the balance column is
-- kept in sync inside the same transaction and can be audited against it.
CREATE TABLE account (
    id             UUID PRIMARY KEY,
    owner_name     VARCHAR(200) NOT NULL,
    currency       VARCHAR(3)     NOT NULL,
    balance        BIGINT       NOT NULL DEFAULT 0,
    allow_negative BOOLEAN      NOT NULL DEFAULT FALSE,
    version        BIGINT       NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT balance_non_negative CHECK (allow_negative OR balance >= 0)
);

CREATE TABLE transfer (
    id               UUID PRIMARY KEY,
    idempotency_key  VARCHAR(100) NOT NULL,
    request_hash     VARCHAR(64)  NOT NULL,
    source_account   UUID         NOT NULL REFERENCES account (id),
    target_account   UUID         NOT NULL REFERENCES account (id),
    amount           BIGINT       NOT NULL CHECK (amount > 0),
    currency         VARCHAR(3)     NOT NULL,
    description      VARCHAR(500),
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_transfer_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT different_accounts CHECK (source_account <> target_account)
);

-- Double-entry: every transfer produces exactly one debit (negative)
-- and one credit (positive) entry. SUM(amount) over all rows is always 0.
CREATE TABLE ledger_entry (
    id          BIGSERIAL PRIMARY KEY,
    transfer_id UUID        NOT NULL REFERENCES transfer (id),
    account_id  UUID        NOT NULL REFERENCES account (id),
    amount      BIGINT      NOT NULL CHECK (amount <> 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_ledger_entry_account ON ledger_entry (account_id, id DESC);

-- Transactional outbox: written in the same DB transaction as the
-- business change, relayed to Kafka asynchronously.
CREATE TABLE outbox_event (
    id             BIGSERIAL PRIMARY KEY,
    aggregate_type VARCHAR(50)  NOT NULL,
    aggregate_id   UUID         NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_event (id) WHERE published_at IS NULL;

-- System "treasury" accounts used to fund user accounts (deposits come
-- from here), one per supported currency. They may go negative.
INSERT INTO account (id, owner_name, currency, allow_negative) VALUES
    ('00000000-0000-0000-0000-000000000840', 'TREASURY', 'USD', TRUE),
    ('00000000-0000-0000-0000-000000000978', 'TREASURY', 'EUR', TRUE),
    ('00000000-0000-0000-0000-000000000156', 'TREASURY', 'CNY', TRUE);
