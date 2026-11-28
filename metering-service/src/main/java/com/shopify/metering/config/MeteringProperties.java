package com.shopify.metering.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;
import java.time.Duration;

@ConfigurationProperties(prefix = "metering")
public record MeteringProperties(
        Topics topics,
        Consumer consumer,
        Duration maxFutureSkew,
        Tariff tariff,
        Anomaly anomaly,
        Billing billing) {

    public record Topics(String readings, String readingsDlt, String bills) {
    }

    public record Consumer(int concurrency) {
    }

    /** Peak = local hours [peakStartHour, peakEndHour) in {@code zone}; everything else is off-peak. */
    public record Tariff(String zone, int peakStartHour, int peakEndHour,
                         BigDecimal peakRate, BigDecimal offpeakRate, String currency) {
    }

    public record Anomaly(BigDecimal spikeKwh, BigDecimal minVoltage, BigDecimal maxVoltage) {
    }

    public record Billing(boolean enabled, Duration interval, Duration grace, Duration quietFor, int lookbackDays) {
    }
}
