-- The bills projection.
--
-- Temporal remains the system of record: a bill is still a workflow, and every
-- write still goes through a signal. This table is a read model maintained by
-- the workflow itself, through the PersistBill activity, so there is no write
-- path that bypasses the workflow and no pair of writes that can disagree.
--
-- It exists because a completed workflow's history is deleted when the
-- namespace's retention period lapses, and an invoice has to outlive that by
-- years.
CREATE TABLE bills (
    -- Same string as the Temporal workflow id, so the primary key here and the
    -- uniqueness invariant at the Temporal server are the same fact.
    id                TEXT PRIMARY KEY,

    customer_id       TEXT        NOT NULL,
    currency          TEXT        NOT NULL,
    -- The billing period as YYYY-MM. Stored as text because that is what the
    -- bill id carries and because it orders and range-filters correctly as a
    -- string, so a listing bounded by month needs no date arithmetic.
    period            TEXT        NOT NULL,

    -- 'open' or 'closed'. The workflow's transient 'closing' state is never
    -- projected: a bill that is mid-charge is still open to a reader, and the
    -- row moves to 'closed' only once the invoice is final.
    status            TEXT        NOT NULL,

    period_start      TIMESTAMPTZ NOT NULL,
    period_end        TIMESTAMPTZ NOT NULL,

    -- opened_at is the workflow's own clock at bill creation, not this row's
    -- insertion time. Listings are ordered by it, and ordering by an
    -- insertion timestamp would let a retried activity reorder the past.
    opened_at         TIMESTAMPTZ NOT NULL,
    closed_at         TIMESTAMPTZ,
    close_reason      TEXT        NOT NULL DEFAULT '',

    -- The total is denormalised out of the invoice so a listing can show it
    -- without parsing JSON. Currency lives in its own column above.
    total_minor_units BIGINT      NOT NULL DEFAULT 0,

    -- The sealed invoice: every line item and the charge outcome, exactly as
    -- the workflow returned it. NULL until the bill closes.
    invoice           JSONB,

    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The default listing: newest first, id breaking ties so keyset pagination is
-- total.
CREATE INDEX bills_listing_idx ON bills (opened_at DESC, id DESC);

-- The one filter with enough selectivity to deserve its own index. Status and
-- period are low-cardinality and ride along on the listing index.
CREATE INDEX bills_customer_idx ON bills (customer_id, opened_at DESC, id DESC);
