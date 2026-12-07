-- Ledger schema. Money is BIGINT in minor units (paise / cents). Never floats.

CREATE TABLE merchants (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name        text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Only a SHA-256 hash of each key is stored. Keys are 32 random bytes, so a fast hash is
-- enough (slow hashes like bcrypt protect low-entropy passwords, not random tokens).
CREATE TABLE api_keys (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id  uuid NOT NULL REFERENCES merchants(id),
    key_prefix   text NOT NULL,
    key_hash     bytea NOT NULL UNIQUE,
    scopes       text[] NOT NULL DEFAULT '{read,write}',
    created_at   timestamptz NOT NULL DEFAULT now(),
    revoked_at   timestamptz
);

CREATE TABLE accounts (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id      uuid NOT NULL REFERENCES merchants(id),
    name             text NOT NULL DEFAULT '',
    currency         char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    allow_overdraft  boolean NOT NULL DEFAULT false,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX accounts_merchant_idx ON accounts (merchant_id, created_at);

-- One row per account, updated in the same transaction as its ledger entries.
-- available = posted - pending_out. The CHECK makes overdrafts impossible at the database
-- level, even if application code has a bug.
CREATE TABLE balances (
    account_id       uuid PRIMARY KEY REFERENCES accounts(id),
    currency         char(3) NOT NULL,
    allow_overdraft  boolean NOT NULL,
    posted           bigint NOT NULL DEFAULT 0,
    pending_out      bigint NOT NULL DEFAULT 0 CHECK (pending_out >= 0),
    version          bigint NOT NULL DEFAULT 0,
    updated_at       timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT no_overdraft CHECK (allow_overdraft OR posted - pending_out >= 0)
);

CREATE TABLE holds (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id  uuid NOT NULL REFERENCES merchants(id),
    account_id   uuid NOT NULL REFERENCES accounts(id),
    amount       bigint NOT NULL CHECK (amount > 0),
    currency     char(3) NOT NULL,
    status       text NOT NULL CHECK (status IN ('active', 'captured', 'voided', 'expired')),
    expires_at   timestamptz NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX holds_expiry_idx ON holds (expires_at) WHERE status = 'active';

CREATE TABLE transfers (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id   uuid NOT NULL REFERENCES merchants(id),
    from_account  uuid NOT NULL REFERENCES accounts(id),
    to_account    uuid NOT NULL REFERENCES accounts(id),
    amount        bigint NOT NULL CHECK (amount > 0),
    currency      char(3) NOT NULL,
    description   text NOT NULL DEFAULT '',
    hold_id       uuid REFERENCES holds(id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (from_account <> to_account)
);
CREATE INDEX transfers_merchant_idx ON transfers (merchant_id, created_at);

-- Append-only: the trigger below rejects UPDATE and DELETE.
CREATE TABLE ledger_entries (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id    uuid NOT NULL REFERENCES transfers(id),
    account_id     uuid NOT NULL REFERENCES accounts(id),
    direction      text NOT NULL CHECK (direction IN ('debit', 'credit')),
    amount         bigint NOT NULL CHECK (amount > 0),
    balance_after  bigint NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);
-- Serves keyset pagination: WHERE account_id = $1 AND id < $2 ORDER BY id DESC
CREATE INDEX ledger_entries_account_idx ON ledger_entries (account_id, id);
CREATE INDEX ledger_entries_transfer_idx ON ledger_entries (transfer_id);

CREATE FUNCTION ledger_entries_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER ledger_entries_no_update
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_entries_append_only();

-- A stored response per (merchant, key) so retries return the original result.
CREATE TABLE idempotency_keys (
    merchant_id     uuid NOT NULL REFERENCES merchants(id),
    key             text NOT NULL,
    request_method  text NOT NULL,
    request_path    text NOT NULL,
    request_hash    bytea NOT NULL,
    status          text NOT NULL CHECK (status IN ('in_progress', 'completed')),
    response_code   integer,
    response_body   jsonb,
    locked_until    timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, key)
);
CREATE INDEX idempotency_keys_created_idx ON idempotency_keys (created_at);

-- Transactional outbox: written in the same transaction as the business change.
CREATE TABLE outbox (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id      uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    merchant_id   uuid NOT NULL REFERENCES merchants(id),
    event_type    text NOT NULL,
    payload       jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_merchant_idx ON outbox (merchant_id, id);

CREATE TABLE webhook_endpoints (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id  uuid NOT NULL REFERENCES merchants(id),
    url          text NOT NULL,
    secret       text NOT NULL,
    enabled      boolean NOT NULL DEFAULT true,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE webhook_deliveries (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id          uuid NOT NULL REFERENCES outbox(event_id),
    endpoint_id       uuid NOT NULL REFERENCES webhook_endpoints(id),
    status            text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts          integer NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    last_status_code  integer,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    delivered_at      timestamptz,
    UNIQUE (event_id, endpoint_id)
);
CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at) WHERE status = 'pending';
