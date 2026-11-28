package com.shopify.metering.store;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.distribution.ValueAtPercentile;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Pipeline counters (per instance) and the reading -> database latency timer. */
@Component
public class IngestMetrics {

    private final MeterRegistry registry;
    private final Counter received;
    private final Counter accepted;
    private final Counter duplicates;
    private final Counter billable;
    private final Counter billsCreated;
    private final Counter billsPosted;
    private final Timer latency;

    public IngestMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.received = registry.counter("metering.readings.received");
        this.accepted = registry.counter("metering.readings.accepted");
        this.duplicates = registry.counter("metering.readings.duplicates");
        this.billable = registry.counter("metering.readings.billable");
        this.billsCreated = registry.counter("metering.bills.created");
        this.billsPosted = registry.counter("metering.bills.posted");
        this.latency = Timer.builder("metering.ingest.latency")
                .description("Producer publish time to committed aggregate")
                .publishPercentiles(0.5, 0.95, 0.99)
                // Keep percentiles visible for the whole run (Micrometer drops them after 2 minutes by default).
                .distributionStatisticExpiry(Duration.ofMinutes(30))
                .distributionStatisticBufferLength(1)
                .register(registry);
    }

    public void received(int n) {
        received.increment(n);
    }

    public void ingested(IngestSummary s) {
        accepted.increment(s.newReadings());
        duplicates.increment(s.duplicates());
        billable.increment(s.billable());
        s.flagged().forEach((kind, count) -> registry.counter("metering.readings.flagged", "kind", kind).increment(count));
    }

    public void invalid(String reason) {
        registry.counter("metering.readings.invalid", "reason", reason).increment();
    }

    public void billsCreated(int n) {
        billsCreated.increment(n);
    }

    public void billsPosted(int n) {
        billsPosted.increment(n);
    }

    public void latency(long millis) {
        latency.record(Duration.ofMillis(Math.max(0, millis)));
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("readingsReceived", (long) received.count());
        out.put("readingsAccepted", (long) accepted.count());
        out.put("duplicatesDropped", (long) duplicates.count());
        out.put("readingsBillable", (long) billable.count());
        Map<String, Long> invalid = new LinkedHashMap<>();
        registry.find("metering.readings.invalid").counters()
                .forEach(c -> invalid.put(c.getId().getTag("reason"), (long) c.count()));
        out.put("invalidDeadLettered", invalid);
        Map<String, Long> flagged = new LinkedHashMap<>();
        registry.find("metering.readings.flagged").counters()
                .forEach(c -> flagged.put(c.getId().getTag("kind"), (long) c.count()));
        out.put("flagged", flagged);
        out.put("billsCreated", (long) billsCreated.count());
        out.put("billsPosted", (long) billsPosted.count());
        Map<String, Object> lat = new LinkedHashMap<>();
        lat.put("samples", latency.count());
        for (ValueAtPercentile p : latency.takeSnapshot().percentileValues()) {
            lat.put("p" + (int) Math.round(p.percentile() * 100) + "Ms", Math.round(p.value(TimeUnit.MILLISECONDS) * 10) / 10.0);
        }
        lat.put("maxMs", Math.round(latency.max(TimeUnit.MILLISECONDS) * 10) / 10.0);
        out.put("ingestLatency", lat);
        return out;
    }
}
