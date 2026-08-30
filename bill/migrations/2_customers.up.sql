-- Customers.
--
-- Deliberately a plain table and not a Temporal workflow: a customer has no
-- duration and no lifecycle of its own. It is an identity that bills reference,
-- plus one number that has to outlive any individual bill.
--
-- remainder_micros_usd is that number: the sub-cent fraction left over after a
-- bill's converted total was rounded down to whole cents, carried forward so it
-- lands on the customer's next bill instead of being discarded.
--
-- Units are micro-USD — millionths of a dollar, so 1 cent = 10,000 micros. The
-- remainder is therefore always in [0, 10000).
CREATE TABLE customer (
    id                   TEXT        PRIMARY KEY,
    remainder_micros_usd BIGINT      NOT NULL DEFAULT 0
                         CHECK (remainder_micros_usd >= 0 AND remainder_micros_usd < 10000),

    -- Idempotency guard for the close path. Applying a remainder is a
    -- read-modify-write, and Temporal runs Activities at least once, so a
    -- retried close must not consume the carried remainder twice. The Activity
    -- records which bill it last applied and what that produced, and replays
    -- the recorded answer instead of recomputing.
    last_close_bill_id          TEXT,
    last_close_applied_micros   BIGINT, -- remainder this bill consumed
    last_close_chargeable_cents BIGINT, -- cents this bill charged
    last_close_remainder_micros BIGINT, -- remainder this bill left behind

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
