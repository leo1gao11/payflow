# PayFlow

![CI](../../actions/workflows/ci.yml/badge.svg)

A payment transfer service built on a **double-entry ledger**, with **idempotent APIs**, **safe concurrency**, and a **transactional outbox** that publishes events to Kafka.

It focuses on the problems every real payments backend has to solve: a retried request must never charge twice, two concurrent transfers must never corrupt a balance, and downstream systems must hear about every transfer, even if the app crashes at the worst moment.

**Stack:** Java 21 · Spring Boot 3.5 · PostgreSQL 16 · Apache Kafka · Flyway · Testcontainers · Docker · GitHub Actions

---

## Architecture

```
            POST /api/v1/transfers  (Idempotency-Key: abc-123)
                          │
                          ▼
 ┌──────────────────────────────────────────────────────────┐
 │                   one DB transaction                     │
 │                                                          │
 │  1. SELECT ... FOR UPDATE both accounts (ordered by id)  │
 │  2. INSERT transfer  (UNIQUE idempotency_key)            │
 │  3. UPDATE balances  (overdraft check)                   │
 │  4. INSERT 2 ledger entries  (-amount, +amount)          │
 │  5. INSERT outbox_event                                  │
 └──────────────────────────────────────────────────────────┘
                          │ commit
                          ▼
              OutboxRelay (@Scheduled, SKIP LOCKED)
                          │
                          ▼
                Kafka topic: payflow.transfers
```

## Design decisions

### Double-entry ledger
Every transfer writes exactly two `ledger_entry` rows: a debit (negative) on the source and a credit (positive) on the target. The sum of all entries is always zero, and an account's balance always equals the sum of its entries. The `balance` column on `account` is a cache kept in the same transaction, so reads are O(1) and auditable against the ledger. Amounts are stored as `BIGINT` minor units (cents) to avoid floating-point errors.

### Idempotency
`POST /transfers` and `POST /accounts/{id}/deposits` require an `Idempotency-Key` header.

| Situation | Result |
|---|---|
| First request | `201 Created`, `Idempotent-Replayed: false` |
| Retry with same key and same body | `200 OK`, original transfer, `Idempotent-Replayed: true` |
| Same key, different body | `422 IDEMPOTENCY_KEY_REUSED` |
| Two identical requests racing | One wins on the `UNIQUE` constraint; the loser's transaction rolls back and it returns the winner's transfer |

The key is stored on the transfer row itself with a unique constraint, so there is no separate idempotency table to keep consistent. The request body is fingerprinted with SHA-256 to detect key reuse.

### Concurrency
Both accounts are locked with `SELECT ... FOR UPDATE` in **ascending id order**. Concurrent transfers that touch the same account are serialized, so no update is lost and no balance can go negative. Because every transaction takes locks in the same order, an `A → B` transfer and a simultaneous `B → A` transfer cannot deadlock. A `CHECK` constraint in the database also guarantees that a user balance never goes below zero.

### Transactional outbox
Publishing to Kafka inside the business transaction is unsafe (the DB can roll back after Kafka has accepted the message, or the other way round). Instead, the event is written to `outbox_event` in the **same transaction** as the transfer. `OutboxRelay` polls unpublished rows with `FOR UPDATE SKIP LOCKED`, so several instances can run in parallel, and marks rows published once Kafka acks.

Delivery is **at-least-once**. Each message carries an `eventId` header for consumer-side de-duplication, and the transfer id is the partition key, so events for one transfer stay in order.

### Errors
All errors are returned as [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem details with a stable `code` field (`INSUFFICIENT_FUNDS`, `CURRENCY_MISMATCH`, `IDEMPOTENCY_KEY_REUSED`, ...).

## Running locally

Requirements: JDK 21, Maven, Docker.

```bash
# Start Postgres and Kafka
docker compose up -d

# Run the app
mvn spring-boot:run
```

Or run everything, including the app, in containers:

```bash
docker compose --profile app up --build
```

API docs (Swagger UI): http://localhost:8080/swagger-ui.html

## API walkthrough

```bash
# Open two accounts
ALICE=$(curl -s -XPOST localhost:8080/api/v1/accounts \
  -H 'Content-Type: application/json' \
  -d '{"ownerName":"Alice","currency":"USD"}' | jq -r .id)
BOB=$(curl -s -XPOST localhost:8080/api/v1/accounts \
  -H 'Content-Type: application/json' \
  -d '{"ownerName":"Bob","currency":"USD"}' | jq -r .id)

# Deposit $100.00 into Alice's account (funded from the USD treasury account)
curl -s -XPOST localhost:8080/api/v1/accounts/$ALICE/deposits \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: dep-1' \
  -d '{"amount":10000}'

# Transfer $25.00 to Bob. Run it twice: the second call is a replay, not a second charge.
curl -i -XPOST localhost:8080/api/v1/transfers \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: tx-1' \
  -d "{\"sourceAccount\":\"$ALICE\",\"targetAccount\":\"$BOB\",\"amount\":2500,\"currency\":\"USD\"}"

# Ledger entries for Alice
curl -s localhost:8080/api/v1/accounts/$ALICE/entries | jq
```

| Method | Path | Description |
|---|---|---|
| `POST` | `/api/v1/accounts` | Open an account (USD, EUR or CNY) |
| `GET` | `/api/v1/accounts/{id}` | Get account and balance |
| `POST` | `/api/v1/accounts/{id}/deposits` | Fund from treasury (idempotent) |
| `GET` | `/api/v1/accounts/{id}/entries` | Ledger entries, newest first |
| `POST` | `/api/v1/transfers` | Transfer between accounts (idempotent) |
| `GET` | `/api/v1/transfers/{id}` | Get a transfer |

## Tests

```bash
mvn verify
```

The integration tests run against **real PostgreSQL and Kafka containers** (Testcontainers), not mocks or H2, because locking and constraint behaviour is exactly what is being tested:

- Transfers move money and keep the ledger balanced (sum of all entries = 0)
- Insufficient funds roll back the whole transaction
- Replaying an idempotency key returns the original transfer; reusing it with a different body is rejected
- 20 concurrent requests with the **same** key execute exactly once
- 50 concurrent $1 debits against a $10 balance: exactly 10 succeed and the balance ends at 0
- 40 concurrent transfers in **opposite directions** complete with no deadlock and money is conserved
- Transfer events reach Kafka through the outbox

## Project layout

```
src/main/java/com/leogao/payflow
├── account/    Account entity, row locking, account API
├── transfer/   Transfer + ledger entries, idempotent transfer service
├── outbox/     Outbox table and Kafka relay
└── common/     Error model (problem details)
src/main/resources/db/migration   Flyway schema
```

## Possible extensions

- Kafka consumer service (e.g. notifications) with idempotent processing on `eventId`
- Per-client rate limiting with Redis
- Multi-currency transfers with FX rates
- Expire idempotency keys after N hours
- Metrics for outbox lag (Micrometer + Prometheus)

## License

MIT
