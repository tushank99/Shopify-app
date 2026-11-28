package com.shopify.metering.store;

import java.util.Map;

/**
 * Outcome of one ingested batch. {@code inserted[i]} tells whether readings.get(i) was new (false = duplicate).
 */
public record IngestSummary(boolean[] inserted, int newReadings, int duplicates, int billable,
                            Map<String, Integer> flagged) {
}
