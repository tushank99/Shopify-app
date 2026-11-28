-- Smart-meter pipeline. Lives in its own schema ("metering") of the shared Postgres instance.

-- Every accepted reading. (meter_id, reading_ts) is the idempotency key: a redelivered or duplicated reading
-- hits ON CONFLICT DO NOTHING and never reaches the aggregate. flags is set for suspicious readings (see anomaly).
CREATE TABLE meter_reading (
    meter_id     VARCHAR(16)   NOT NULL,
    reading_ts   TIMESTAMPTZ   NOT NULL,
    kwh          NUMERIC(12,3) NOT NULL,
    voltage      NUMERIC(7,2)  NOT NULL,
    flags        VARCHAR(64),
    received_at  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (meter_id, reading_ts)
);

-- Billable kWh per meter and tariff-zone hour. Buckets use EVENT time, so late and out-of-order readings land
-- in the right hour whenever they arrive. Flagged readings are excluded until reviewed.
CREATE TABLE hourly_usage (
    meter_id       VARCHAR(16)   NOT NULL,
    hour_start     TIMESTAMPTZ   NOT NULL,
    peak           BOOLEAN       NOT NULL,
    kwh            NUMERIC(14,3) NOT NULL,
    reading_count  INTEGER       NOT NULL,
    updated_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (meter_id, hour_start)
);
CREATE INDEX idx_hourly_usage_hour ON hourly_usage (hour_start);

CREATE TABLE anomaly (
    id           BIGSERIAL     PRIMARY KEY,
    meter_id     VARCHAR(16)   NOT NULL,
    reading_ts   TIMESTAMPTZ   NOT NULL,
    kind         VARCHAR(16)   NOT NULL,
    kwh          NUMERIC(12,3) NOT NULL,
    voltage      NUMERIC(7,2)  NOT NULL,
    detected_at  TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_anomaly_detected ON anomaly (detected_at DESC);
CREATE INDEX idx_anomaly_meter ON anomaly (meter_id, reading_ts);

-- A bill (revision 0) or an adjustment (revision >= 1, for readings that arrived after the period was billed).
-- The table doubles as the outbox: rows start as NEW and a publisher sends them to Kafka (topic bill.issued)
-- and marks them POSTED. bill_id is deterministic, so the ledger ignores any redelivery.
CREATE TABLE bill (
    bill_id       VARCHAR(80)   PRIMARY KEY,
    meter_id      VARCHAR(16)   NOT NULL,
    period_start  TIMESTAMPTZ   NOT NULL,
    period_end    TIMESTAMPTZ   NOT NULL,
    revision      INTEGER       NOT NULL,
    kind          VARCHAR(12)   NOT NULL,
    peak_kwh      NUMERIC(14,3) NOT NULL,
    offpeak_kwh   NUMERIC(14,3) NOT NULL,
    amount        NUMERIC(14,2) NOT NULL,
    currency      VARCHAR(3)    NOT NULL,
    status        VARCHAR(8)    NOT NULL DEFAULT 'NEW',
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    posted_at     TIMESTAMPTZ,
    CONSTRAINT uq_bill_meter_period_revision UNIQUE (meter_id, period_start, revision),
    CONSTRAINT ck_bill_status CHECK (status IN ('NEW', 'POSTED'))
);
CREATE INDEX idx_bill_new ON bill (created_at) WHERE status = 'NEW';
