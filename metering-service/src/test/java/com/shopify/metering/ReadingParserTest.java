package com.shopify.metering;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shopify.metering.reading.InvalidReadingException;
import com.shopify.metering.reading.MeterReading;
import com.shopify.metering.reading.ReadingParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReadingParserTest {

    private final ReadingParser parser = new ReadingParser(new ObjectMapper(), TestProps.props(),
            Clock.fixed(Instant.parse("2026-11-26T12:00:00Z"), ZoneOffset.UTC));

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void validReading_isParsed_withScaledDecimals_andSentAt() {
        MeterReading r = parser.parse(b(
                "{\"meterId\":\"MTR-000123\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":0.4123,\"voltage\":231.4,\"sentAt\":1700000000000}"));
        assertThat(r.meterId()).isEqualTo("MTR-000123");
        assertThat(r.ts()).isEqualTo(Instant.parse("2026-11-26T10:15:00Z"));
        assertThat(r.kwh()).isEqualByComparingTo(new BigDecimal("0.412"));
        assertThat(r.voltage()).isEqualByComparingTo(new BigDecimal("231.40"));
        assertThat(r.sentAtMs()).isEqualTo(1700000000000L);
    }

    @Test
    void suspiciousButWellFormedValues_areNotRejected() {
        assertThat(parser.parse(b("{\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":-2.5,\"voltage\":10}")).kwh())
                .isEqualByComparingTo("-2.500");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "truncated json                | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":0.4 | malformed_json",
            "not an object                 | [1,2,3]                                                              | malformed_json",
            "missing kwh                   | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"voltage\":230} | kwh_invalid",
            "kwh is a string               | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":\"N/A\",\"voltage\":230} | kwh_invalid",
            "voltage is null               | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":1,\"voltage\":null} | voltage_invalid",
            "bad meter id                  | {\"meterId\":\"METER-1\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":1,\"voltage\":230} | meter_id_invalid",
            "bad timestamp                 | {\"meterId\":\"MTR-000001\",\"ts\":\"yesterday\",\"kwh\":1,\"voltage\":230} | ts_invalid",
            "timestamp in the future       | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-27T12:00:00Z\",\"kwh\":1,\"voltage\":230} | ts_in_future",
            "kwh absurdly large            | {\"meterId\":\"MTR-000001\",\"ts\":\"2026-11-26T10:15:00Z\",\"kwh\":1e12,\"voltage\":230} | kwh_out_of_range"
    })
    void structurallyBrokenRecords_areRejectedWithAReason(String name, String payload, String reason) {
        assertThatThrownBy(() -> parser.parse(b(payload.trim())))
                .isInstanceOf(InvalidReadingException.class)
                .extracting(e -> ((InvalidReadingException) e).getReason())
                .isEqualTo(reason);
    }

    @Test
    void emptyPayload_isRejected() {
        assertThatThrownBy(() -> parser.parse(null)).isInstanceOf(InvalidReadingException.class);
        assertThatThrownBy(() -> parser.parse(new byte[0])).isInstanceOf(InvalidReadingException.class);
    }
}
