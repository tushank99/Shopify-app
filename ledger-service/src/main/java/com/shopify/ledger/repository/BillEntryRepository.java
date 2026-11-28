package com.shopify.ledger.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Idempotent writes to bill_entry. Native SQL on purpose: ON CONFLICT DO NOTHING keeps the surrounding
 * transaction healthy on a duplicate and reports the outcome through the row count (1 = inserted, 0 = duplicate).
 * A conflict on the second guard (bill_id) is not swallowed: it surfaces as a DataIntegrityViolationException.
 */
@Repository
public class BillEntryRepository {

    private final JdbcTemplate jdbc;

    public BillEntryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public int insertIgnore(UUID eventId, String billId, String meterId, Instant periodStart, Instant periodEnd,
                            int revision, String kind, BigDecimal peakKwh, BigDecimal offpeakKwh,
                            BigDecimal amount, String currency, Instant issuedAt) {
        return jdbc.update("""
                        INSERT INTO bill_entry
                            (event_id, bill_id, meter_id, period_start, period_end, revision, kind,
                             peak_kwh, offpeak_kwh, amount, currency, issued_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (event_id) DO NOTHING
                        """,
                eventId, billId, meterId,
                java.sql.Timestamp.from(periodStart), java.sql.Timestamp.from(periodEnd),
                revision, kind, peakKwh, offpeakKwh, amount, currency, java.sql.Timestamp.from(issuedAt));
    }
}
