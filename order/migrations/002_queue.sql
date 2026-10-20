-- A sale's waiting room. Buyers get numbers 1..joined in the order they
-- join; numbers up to admitted are let in, admitted_at saying when.

CREATE TABLE queues (
    sale_id  text PRIMARY KEY REFERENCES sales (id),
    joined   bigint NOT NULL DEFAULT 0,
    admitted bigint NOT NULL DEFAULT 0,
    CHECK (0 <= admitted AND admitted <= joined)
);

CREATE TABLE queue_entries (
    sale_id     text NOT NULL REFERENCES queues (sale_id),
    number      bigint NOT NULL CHECK (number > 0),
    buyer_id    text NOT NULL REFERENCES buyers (id),
    joined_at   timestamptz NOT NULL DEFAULT now(),
    admitted_at timestamptz,
    PRIMARY KEY (sale_id, number),
    UNIQUE (sale_id, buyer_id)
);
