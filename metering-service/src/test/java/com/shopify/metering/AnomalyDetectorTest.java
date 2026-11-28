package com.shopify.metering;

import com.shopify.metering.reading.AnomalyDetector;
import com.shopify.metering.reading.MeterReading;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class AnomalyDetectorTest {

    private final AnomalyDetector detector = new AnomalyDetector(TestProps.props());

    @ParameterizedTest(name = "kwh={0} voltage={1} -> {2}")
    @CsvSource(delimiter = '|', value = {
            "0.412  | 231.4 | ",
            "0.000  | 231.4 | ZERO",
            "-0.250 | 231.4 | NEGATIVE",
            "6.000  | 231.4 | ",
            "6.001  | 231.4 | SPIKE",
            "12.000 | 231.4 | SPIKE",
            "0.412  | 206.99 | VOLTAGE_LOW",
            "0.412  | 207.00 | ",
            "0.412  | 253.00 | ",
            "0.412  | 253.01 | VOLTAGE_HIGH",
            "0.000  | 180.00 | ZERO,VOLTAGE_LOW",
            "-1.000 | 270.00 | NEGATIVE,VOLTAGE_HIGH"
    })
    void flagsSuspiciousReadings(String kwh, String voltage, String expected) {
        List<String> flags = detector.detect(new MeterReading("MTR-000001", Instant.EPOCH,
                new BigDecimal(kwh.trim()), new BigDecimal(voltage.trim()), null));
        List<String> want = expected == null || expected.isBlank() ? List.of() : List.of(expected.trim().split(","));
        assertThat(flags).containsExactlyElementsOf(want);
    }
}
