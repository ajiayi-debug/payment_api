-- Exchange rates, stored with an explicit direction in both directions.
--
-- rate is read as "1 base_currency == rate quote_currency".
--
-- USD->GEL and GEL->USD are stored as separate rows rather than deriving one
-- from the other at runtime: 1/2.70000000 is not exactly representable, so
-- inverting on the fly would silently introduce rounding drift into every
-- converted line item.
--
-- NUMERIC(18,8) gives 8 decimal places, which is well beyond the precision any
-- realistic FX feed publishes and leaves headroom before minor-unit rounding.
CREATE TABLE exchange_rate (
    base_currency  TEXT           NOT NULL,
    quote_currency TEXT           NOT NULL,
    rate           NUMERIC(18, 8) NOT NULL CHECK (rate > 0),
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (base_currency, quote_currency)
);

-- Seeded static rates. Requirement 5 scopes this to "assume GEL and USD", so
-- these are fixed for the submission; see the README for how a live FX feed
-- would slot in behind the same table without touching the Activity contract.
INSERT INTO exchange_rate (base_currency, quote_currency, rate) VALUES
    ('USD', 'GEL', 2.70000000),
    ('GEL', 'USD', 0.37037037),
    ('USD', 'USD', 1.00000000),
    ('GEL', 'GEL', 1.00000000);
