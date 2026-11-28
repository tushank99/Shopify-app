package com.shopify.metering.reading;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * One validated interval reading. {@code sentAtMs} is the producer's wall clock when it published the record
 * (optional); it only feeds the ingest-latency metric.
 */
public record MeterReading(String meterId, Instant ts, BigDecimal kwh, BigDecimal voltage, Long sentAtMs) {
}
