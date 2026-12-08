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

*Machine: 12th Gen Intel Core i5-1235U (10 cores / 12 threads), 8 GB RAM, Windows 11 + WSL2 (Ubuntu) +
Docker Desktop, PostgreSQL 16 in Docker, 7 Dec 2026. Absolute numbers include WSL2 and Docker virtualization
overhead (every commit is fsynced to a virtual disk), so compare rows with each other rather than reading the
raw values as production figures.*

**Locking strategy** (`bench/lock_bench.py`; 16 concurrent writers, 4,000 transfers per run, median of 3 runs)

| Measurement | Pessimistic | Optimistic |
|---|---|---|
| One hot account: throughput | **159.8 transfers/s** | 25.4 transfers/s |
| One hot account: p50 / p99 latency | 94 ms / 297 ms | 82 ms / 1,561 ms |
| One hot account: requests that gave up | 0 | 694 of 4,000 (17%), after 27,745 retries |
| 50 accounts: throughput | **114.8 transfers/s** | 71.8 transfers/s (1,767 retries) |

**Pagination** (`bench/pagination_bench.py`; one account with 1,000,000 entries, 50 per page, median of 15 runs)

| Page depth | OFFSET | Keyset |
|---|---|---|
| 1,000 | 12.3 ms | 2.1 ms |
| 100,000 | 91.5 ms | 3.4 ms |
| 500,000 | 278.0 ms | 4.3 ms |
| 900,000 | 296.8 ms | **1.3 ms** |

### What the results show

- **Under contention, row locks beat optimistic retries.** With every writer on one account, nearly every
  optimistic attempt collides and retries; 17% of requests exhausted their retries and the p99 latency rose
  to 1.56 s. Row locks queue requests instead, so all 4,000 succeeded at 6.3x the throughput.
- **OFFSET cost grows with depth; keyset cost doesn't.** `EXPLAIN ANALYZE` at depth 900,000 shows OFFSET
  scanning 900,050 rows to return 50 (422 ms), while keyset seeks with `Index Cond: (id < ...)` and reads
  exactly 50 rows (0.065 ms).
- **Open question:** with row locks, 50 accounts ran slower than one hot account, the opposite of what
  locking alone predicts. Likely causes are commit (fsync) latency in the virtualized environment and
  run-to-run noise; still to be confirmed with repeated runs.
- **Caveat on the pagination data:** the benchmark gives one account ~98% of all rows, so PostgreSQL chose
  the primary-key index with a filter instead of the `(account_id, id)` index. A realistic many-account
  dataset is the next experiment, to confirm the composite index is used when it matters.

**End-to-end API load** (`bench/k6/transfers.js`; k6 on the compose network, fixed arrival rate, 60 s, one
uvicorn process, rate limiter raised for the test, nothing else running on the machine)

| Load | Transfers succeeded | Errors | p50 | p95 / p99 | What happened |
|---|---|---|---|---|---|
| 50 req/s, 50 accounts | 2,965 / 2,965 | 0 | 13.9 ms | 1.67 s / 1.94 s | Steady at ~14 ms once warm; the tail comes from the first ~10 s after an API restart |
| 100 req/s, 50 accounts | 4,218 (≈64/s sustained) | 0 | 5.2 s | 7.3 s / 7.5 s | Saturated: arrivals outpaced capacity, so requests queued; k6 dropped 1,783 it could not start |
| 50 req/s, 1 hot account | 2,833 / 2,833 | 0 | 20.8 ms | 4.5 s / 7.2 s | Mostly fast, with queueing bursts; every transfer on one row lock is serialised |

### What the load tests show

- **Capacity on this setup is roughly 65–80 transfers/s** through the full stack (HTTP, auth, rate limiter,
  idempotency key, locked transaction, outbox write, fsync'd commit). Below it, latency stays in milliseconds;
  above it, latency climbs because requests queue, the textbook behaviour of a saturated server.
- **No request failed in any run**, including at 2x capacity: requests waited instead of erroring, and money
  was never double-moved (reconciliation stayed clean).
- **A single hot account runs close to its limit at 50 req/s**, because each transfer holds that account's
  row lock until its commit is flushed to disk.
- **Next experiment:** find the bottleneck (one Python process vs. database commits) with `docker stats`
  during a saturated run, then measure the effect of more uvicorn workers.

## A bug found by load testing

The first k6 run collapsed: stretches where no request completed, then bursts of failures, with
median latency at 30 s. The API log showed `PoolTimeout: couldn't get a connection after 30.00 sec`.

**Cause.** The database connection was borrowed in a FastAPI dependency, so a request used the shared
worker-thread pool in several separate steps (borrow, authenticate, run, return). Under load, every
worker thread was taken by new requests waiting to *borrow* a connection, while the requests *holding*
the connections waited for a free thread to finish and return them. Nothing moved until the 30-second
pool timeout broke the jam.

**Fix.** Borrow, use and return the connection inside one synchronous function, so a request holding
a connection is always running. Waits for a connection are capped at 5 s and answered with
`503 overloaded` + `Retry-After`, so a saturated server sheds load quickly instead of hanging.

| 2-connection pool, 300 concurrent clients, 900 transfers | Before | After |
|---|---|---|
| Succeeded | 95 | 900 |
| Timed out or failed | 805 | 0 |
| Total time | 183 s | 9.5 s |

`tests/test_load.py` reproduces the original failure (it fails against the old code) and guards against it.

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