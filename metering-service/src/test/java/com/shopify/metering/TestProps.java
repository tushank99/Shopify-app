package com.shopify.metering;

import com.shopify.metering.config.MeteringProperties;

import java.math.BigDecimal;
import java.time.Duration;

/** Same values as application.yml. */
public final class TestProps {

    private TestProps() {
    }

    public static MeteringProperties props() {
        return new MeteringProperties(
                new MeteringProperties.Topics("meter.readings", "meter.readings-dlt", "bill.issued"),
                new MeteringProperties.Consumer(3),
                Duration.ofMinutes(5),
                new MeteringProperties.Tariff("Asia/Kolkata", 18, 22, new BigDecimal("9.50"), new BigDecimal("6.00"), "INR"),
                new MeteringProperties.Anomaly(new BigDecimal("6.000"), new BigDecimal("207.00"), new BigDecimal("253.00")),
                new MeteringProperties.Billing(true, Duration.ofSeconds(15), Duration.ZERO, Duration.ofSeconds(20), 3));
    }
}
