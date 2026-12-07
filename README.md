# ledger-service

A double-entry payments ledger: merchants move money between accounts through an HTTP API, and the
system never loses, duplicates or creates money, even when clients retry, requests race each other
and workers crash.

Built with Python, FastAPI, PostgreSQL and Redis. Inspired by the balance systems behind payment
platforms; written from scratch to understand them.

## Guarantees, and what enforces each one

| Guarantee | Enforced by | Tested by |
|---|---|---|
| Every transfer is balanced (one debit, one credit, same amount) | Both entries written in one transaction | Reconciler; property tests |
| Money is never created or destroyed | Double entry: all balances in a currency sum to zero | Property tests check it after every step |
| No overdrafts, even under races | Row locks (or version checks) **and** a database `CHECK` constraint as a backstop | 200 concurrent spends from an account holding 100 |
| A retried request moves money at most once | Idempotency keys recorded in the **same** transaction as the money movement | 10 parallel identical requests; a stale-lock race |
| No deadlocks | Locks always taken in a fixed order (holds, then balances by account id) | 300 concurrent opposite-direction transfers |
| Every event reaches its webhook at least once | Transactional outbox + leased deliveries | A sender "crashes" after claiming; a relay re-runs |
| History can't be rewritten | `ledger_entries` is append-only (a trigger rejects `UPDATE`/`DELETE`) | Direct SQL attempts fail |
| Stored balances match the entries | Hourly reconciliation in one consistent snapshot | Tampered balance is detected |

## Architecture

```mermaid
flowchart LR
    C[Merchant client] -->|HTTPS, API key,<br/>Idempotency-Key| API[API service<br/>FastAPI]
    API -->|token bucket| R[(Redis)]
    API -->|one transaction:<br/>balances, entries,<br/>idempotency key, outbox| PG[(PostgreSQL)]
    PG --> RL[Outbox relay]
    RL -->|one delivery per endpoint| PG
    PG --> S[Webhook sender]
    S -->|HMAC-signed POST,<br/>backoff, dead-letter| M[Merchant endpoint]
    MW[Maintenance worker<br/>hold expiry, key cleanup,<br/>reconciliation] --> PG
    API & S & MW -.metrics.-> P[Prometheus / Grafana]
```

**Why the outbox:** writing to the database and then calling a webhook (or a queue) is two separate
systems; a crash between them loses or duplicates the event (the "dual write" problem). Writing the
event into an `outbox` table *inside* the business transaction makes it all-or-nothing. A relay
publishes it afterwards.

## Quick start

On Windows, use WSL2 (Ubuntu) with Docker Desktop's WSL integration turned on.

```bash
docker compose up --build -d
docker compose exec api ledger create-merchant "My Shop"      # prints an API key once
export KEY=sk_...                                              # paste it here

curl -s -X POST localhost:8000/v1/accounts -H "Authorization: Bearer $KEY" \
     -H 'content-type: application/json' -d '{"currency":"INR","allow_overdraft":true,"name":"funding"}'
```

Or run the guided demo: `python scripts/demo.py --api-key $KEY`.
Interactive API docs: <http://localhost:8000/docs>. Grafana dashboard: <http://localhost:3000> ("Ledger").

### Without Docker

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env               # point DATABASE_URL / REDIS_URL at your local servers
ledger migrate
uvicorn ledger.api:app --reload    # API
ledger worker all --metrics-port 9101   # relay, sender, maintenance
```

## API

All amounts are integers in minor units (paise, cents). Errors look like
`{"error": {"type": "...", "code": "insufficient_funds", "message": "..."}}`.

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/accounts` | `currency`, `name`, `allow_overdraft` (for funding/settlement accounts) |
| GET | `/v1/accounts/{id}` and `/{id}/balance` | `posted`, `pending`, `available = posted - pending` |
| GET | `/v1/accounts/{id}/entries?limit=&starting_after=` | Keyset pagination, newest first |
| POST | `/v1/transfers` | **Idempotency-Key required** |
| GET | `/v1/transfers/{id}` | |
| POST | `/v1/holds` | Reserve funds; **Idempotency-Key required**; optional `expires_in_seconds` |
| POST | `/v1/holds/{id}/capture` | Full or partial; the rest is released. **Idempotency-Key required** |
| POST | `/v1/holds/{id}/void` | Release the hold |
| GET | `/v1/events?starting_after=` | Event feed |
| POST | `/v1/webhook_endpoints` | Returns the signing secret once |
| GET | `/health`, `/metrics` | |

### Idempotency

Send `Idempotency-Key: <unique id>` with every write. Retrying with the same key and body returns the
original response (with `Idempotent-Replayed: true`); the same key with a different body is rejected
(422); a retry while the first request is still running gets 409 and should retry shortly. Refusals
such as `insufficient_funds` are replayed too, so a client can't accidentally succeed on a retry.

### Webhooks

Each POST carries `Ledger-Event-Id` and `Ledger-Signature: t=<unix>,v1=<hex HMAC-SHA256 of "t.body">`.
Verify the signature, reject timestamps older than 5 minutes, and deduplicate by event id (delivery is
at-least-once). `scripts/webhook_receiver.py` shows how. Failed deliveries retry with exponential
backoff and jitter, then move to `dead` after `WEBHOOK_MAX_ATTEMPTS`.

## Tests

The tests run against real PostgreSQL and Redis; mocks would hide exactly the locking and transaction
bugs they exist to catch.

```bash
createdb ledger_test            # or set TEST_DATABASE_URL
pytest -q
```

| Suite | What it checks |
|---|---|
| `test_properties.py` | Hypothesis generates random sequences of transfers, holds, captures and voids (both lock strategies); after every step balances match an in-memory model, money sums to zero and reconciliation is clean |
| `test_concurrency.py` | 400 random concurrent transfers conserve money; 200 concurrent spends never overdraw; opposite-direction transfers never deadlock |
| `test_idempotency.py` | Replays, key reuse, 10 parallel requests with one key over real HTTP, stale-lock takeover, two attempts racing |
| `test_webhooks.py` | Signatures, backoff then dead-letter, a crashed sender's deliveries still arrive, the relay never duplicates |
| `test_holds.py`, `test_api.py`, `test_reconcile_and_limits.py` | Hold lifecycle and expiry, validation, auth and scopes, tenant isolation, pagination, append-only entries, tamper detection, rate limiting and its fail-open behaviour |

CI (GitHub Actions) runs the suite against Postgres 16 and Redis 7 service containers and builds the image.

## Benchmarks

Record the machine with every result, change one thing at a time, and report percentiles. Raw output
goes to `bench/results/`.

| Benchmark | Command | Question it answers |
|---|---|---|
| Lock strategy | `python bench/lock_bench.py --accounts 1 --accounts 50` | Pessimistic vs optimistic locking with one hot account vs spread load |
| Pagination | `python bench/pagination_bench.py --entries 1000000` | OFFSET vs keyset at increasing depth, with `EXPLAIN ANALYZE` plans |
| API throughput | `k6 run -e API_KEY=$KEY -e RATE=200 bench/k6/transfers.js` | Transfers/s and p50/p95/p99 at a fixed arrival rate (avoids coordinated omission) |
| Replay cost | `k6 run -e API_KEY=$KEY bench/k6/replay.js` | Latency of a replayed response vs a fresh transfer |

### Results

*Fill in from your own runs. Machine: CPU, RAM, disk, OS, Postgres version, date.*

| Measurement | Result |
|---|---|
| Hot account, pessimistic: throughput / p99 | |
| Hot account, optimistic: throughput / p99 / retries | |
| 50 accounts, pessimistic vs optimistic throughput | |
| Page at depth 900k: OFFSET vs keyset | |
| API at R req/s: p50 / p95 / p99 | |
| Replay vs fresh transfer p50 | |

## Design decisions and trade-offs

- **Integers, not floats.** `0.1 + 0.2 != 0.3` in floating point; money is `BIGINT` minor units.
- **Pessimistic locking by default.** Under contention on one account, optimistic retries waste work
  and spike tail latency; row locks serve requests in turn. Optimistic wins when conflicts are rare.
  `LOCK_STRATEGY` switches between them so the difference can be measured.
- **READ COMMITTED + explicit locks** rather than SERIALIZABLE: predictable behaviour and no
  serialization-failure retries on every write. Reconciliation alone uses REPEATABLE READ, to see one
  consistent snapshot.
- **Stored balances** (updated with entries) instead of summing entries on every read: O(1) balance
  reads, at the cost of keeping two things in sync; the reconciler checks they agree.
- **Idempotency response stored in the business transaction**, so "money moved" and "response
  recorded" can't disagree after a crash.
- **At-least-once webhooks** with event ids, not exactly-once: exactly-once delivery over HTTP isn't
  possible; receivers deduplicate.
- **Rate limiter fails open** if Redis is down: refusing all payments because a cache is down is the
  worse failure. A metric records it.

## Scaling further (not built)

Partition `ledger_entries` by month; serve history from a read replica; shard by account id (transfers
between shards would then need a two-phase pattern, e.g. a hold on one shard and a capture on the
other); split very hot accounts into sub-accounts whose balances are summed.

## Project layout

```
ledger/
  api.py            routes, middleware (request ids, metrics, JSON logs), error handling
  ledger.py         accounts, transfers (both lock strategies), holds, pagination, events
  service.py        runs a write as one transaction with idempotency and retries
  idempotency.py    claim / complete / replay / release of idempotency keys
  auth.py           API keys (hashed), scopes
  ratelimit.py      Redis token bucket (Lua)
  reconcile.py      consistency checks
  workers/          outbox relay, webhook sender
  migrations/       SQL schema
tests/  bench/  scripts/  deploy/  docker-compose.yml  .github/workflows/ci.yml
```
