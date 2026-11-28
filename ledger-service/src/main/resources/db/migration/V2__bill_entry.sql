-- Utility bills and late-reading adjustments posted by metering-service (topic bill.issued).
-- event_id is the idempotency key (INSERT ... ON CONFLICT (event_id) DO NOTHING). bill_id is a second,
-- business-level guard: one row per (meter, billing period, revision), even under a different event_id.
CREATE TABLE bill_entry (
    event_id      UUID          PRIMARY KEY,
    bill_id       VARCHAR(80)   NOT NULL,
    meter_id      VARCHAR(32)   NOT NULL,
    period_start  TIMESTAMPTZ   NOT NULL,
    period_end    TIMESTAMPTZ   NOT NULL,
    revision      INTEGER       NOT NULL,
    kind          VARCHAR(12)   NOT NULL,
    peak_kwh      NUMERIC(14,3) NOT NULL,
    offpeak_kwh   NUMERIC(14,3) NOT NULL,
    amount        NUMERIC(14,2) NOT NULL,
    currency      VARCHAR(3)    NOT NULL,
    issued_at     TIMESTAMPTZ   NOT NULL,
    ingested_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),

    CONSTRAINT uq_bill_entry_bill_id UNIQUE (bill_id),
    CONSTRAINT ck_bill_entry_kind CHECK (kind IN ('BILL', 'ADJUSTMENT')),
    CONSTRAINT ck_bill_entry_period CHECK (period_end > period_start),
    CONSTRAINT ck_bill_entry_revision CHECK (revision >= 0),
    -- Adjustments may be negative (credit); a first bill never is.
    CONSTRAINT ck_bill_entry_bill_nonneg CHECK (kind <> 'BILL' OR (amount >= 0 AND peak_kwh >= 0 AND offpeak_kwh >= 0))
);

CREATE INDEX idx_bill_entry_meter_period ON bill_entry (meter_id, period_start DESC);
