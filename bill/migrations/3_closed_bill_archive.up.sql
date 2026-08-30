-- Archive of closed bills.
--
-- Temporal's workflow history is a durable execution log, not a reporting
-- store: it expires on a retention policy and it is not queryable by business
-- predicates. So when a bill closes we write one immutable snapshot here, and
-- all reporting reads go against this table instead of Temporal.
--
-- Live bill state is deliberately NOT synced here. An open bill's state exists
-- in exactly one place — the running workflow — which is what removes the
-- read-modify-write race that a DB-backed running total would have.
CREATE TABLE closed_bill (
    bill_id     TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customer (id),
    workflow_id TEXT NOT NULL,
    run_id      TEXT NOT NULL,

    -- The exact, unconverted per-currency subtotals: {"USD": 1250, "GEL": 4300}
    -- in each currency's own minor units. This is the source of truth for what
    -- was actually charged, in the currency it was actually charged in.
    subtotals JSONB NOT NULL,

    -- The line items as submitted, unconverted.
    line_items      JSONB NOT NULL,
    line_item_count INT   NOT NULL,

    -- The conversion, recorded so an invoice can be re-derived and audited
    -- without re-running today's rates against yesterday's bill.
    converted_gross_micros   BIGINT NOT NULL, -- subtotals -> USD, before remainder
    remainder_applied_micros BIGINT NOT NULL, -- carried in from prior bills
    chargeable_cents         BIGINT NOT NULL, -- what the customer is actually billed
    carried_remainder_micros BIGINT NOT NULL, -- carried out to the next bill
    -- Which rate was used for each currency, e.g. {"GEL": "0.37037037"}.
    rates_applied JSONB NOT NULL,

    period_start TIMESTAMPTZ NOT NULL,
    period_end   TIMESTAMPTZ NOT NULL,
    closed_at    TIMESTAMPTZ NOT NULL,
    close_reason TEXT        NOT NULL,
    archived_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX closed_bill_closed_at_idx  ON closed_bill (closed_at DESC);
CREATE INDEX closed_bill_customer_idx   ON closed_bill (customer_id, closed_at DESC);
