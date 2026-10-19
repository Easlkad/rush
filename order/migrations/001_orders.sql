-- Seats live only in the ledger: nothing here counts what is free.

CREATE TABLE sales (
    id             text PRIMARY KEY,
    title          text NOT NULL,
    venue          text NOT NULL,
    seats          text[] NOT NULL,
    price          bigint NOT NULL CHECK (price > 0),
    status         text NOT NULL DEFAULT 'opening' CHECK (status IN ('opening', 'open', 'closed')),
    settle_session text UNIQUE,
    webhook_secret text,
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE buyers (
    id         text PRIMARY KEY,
    token_hash bytea NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);

CREATE TABLE orders (
    id              text PRIMARY KEY,
    buyer_id        text NOT NULL REFERENCES buyers (id),
    sale_id         text NOT NULL REFERENCES sales (id),
    idempotency_key text NOT NULL,
    request_hash    bytea NOT NULL,
    seats           text[] NOT NULL,
    amount          bigint NOT NULL,
    deadline        timestamptz NOT NULL,
    status          text NOT NULL CHECK (status IN ('holding', 'held', 'paying', 'confirmed', 'refunding',
                                                    'refunded', 'rejected', 'expired', 'cancelled', 'failed')),
    reason          text NOT NULL DEFAULT '',
    scenario        text,
    payment_id      text UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (buyer_id, idempotency_key)
);
CREATE INDEX orders_buyer_sale ON orders (buyer_id, sale_id);
CREATE INDEX orders_sale ON orders (sale_id, status);

-- Every change of an order, for its timeline.
CREATE TABLE order_events (
    id       bigserial PRIMARY KEY,
    order_id text NOT NULL REFERENCES orders (id),
    status   text NOT NULL,
    detail   text NOT NULL DEFAULT '',
    at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX order_events_order ON order_events (order_id, id);

-- settle's events as they were delivered, each once.
CREATE TABLE settle_events (
    webhook_id     text PRIMARY KEY,
    event_id       text NOT NULL,
    type           text NOT NULL,
    session        text NOT NULL,
    payment_id     text NOT NULL,
    payment_status text NOT NULL,
    -- The payment as the event has it, and when settle made the event.
    payment        jsonb NOT NULL,
    created_at     timestamptz NOT NULL,
    received_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX settle_events_payment ON settle_events (payment_id);

CREATE TABLE tickets (
    id         text PRIMARY KEY,
    order_id   text NOT NULL REFERENCES orders (id),
    sale_id    text NOT NULL,
    seat       text NOT NULL,
    issued_at  timestamptz NOT NULL DEFAULT now(),
    used_at    timestamptz,
    revoked_at timestamptz
);
CREATE INDEX tickets_order ON tickets (order_id);
-- The ledger sells a seat once; this says so again for the tickets.
CREATE UNIQUE INDEX tickets_seat ON tickets (sale_id, seat) WHERE revoked_at IS NULL;
