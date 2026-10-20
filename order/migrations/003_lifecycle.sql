-- A sale closes: no new orders while it is closing, and once nothing is
-- under way its seats leave the ledger and its session settle. What it
-- came to stays; its buyers' orders are deleted later.

ALTER TABLE sales DROP CONSTRAINT sales_status_check;
ALTER TABLE sales ADD CONSTRAINT sales_status_check CHECK (status IN ('opening', 'open', 'closing', 'closed'));
ALTER TABLE sales
    ADD COLUMN started_by_visitor boolean NOT NULL DEFAULT false,
    -- When it closes at the latest; NULL, when it is closed.
    ADD COLUMN ends_at       timestamptz,
    ADD COLUMN closing_at    timestamptz,
    ADD COLUMN closed_at     timestamptz,
    ADD COLUMN close_reason  text NOT NULL DEFAULT '',
    -- The last reconciliation, made as it closed.
    ADD COLUMN summary       jsonb,
    ADD COLUMN purged_at     timestamptz;
CREATE INDEX sales_status ON sales (status);

-- What each reconciliation of a sale found, and fixed.
CREATE TABLE reconciliations (
    id      bigserial PRIMARY KEY,
    sale_id text NOT NULL REFERENCES sales (id),
    at      timestamptz NOT NULL DEFAULT now(),
    clean   boolean NOT NULL,
    report  jsonb NOT NULL
);
CREATE INDEX reconciliations_sale ON reconciliations (sale_id, id DESC);
