package com.shopify.ledger.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * bill.issued v1 (contracts/bill.issued.v1.schema.json).
 * Instances are only created AFTER the raw JSON passed schema validation, so every field is non-null.
 */
public record BillIssuedEvent(
        UUID eventId,
        String eventType,
        int schemaVersion,
        String billId,
        String meterId,
        Instant periodStart,
        Instant periodEnd,
        int revision,
        String kind,
        BigDecimal peakKwh,
        BigDecimal offpeakKwh,
        BigDecimal amount,
        String currency,
        Instant issuedAt) {
}
