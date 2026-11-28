package com.shopify.metering;

import com.shopify.metering.billing.TariffCalculator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

import static org.assertj.core.api.Assertions.assertThat;

class TariffCalculatorTest {

    private final TariffCalculator tariff = new TariffCalculator(TestProps.props());

    @ParameterizedTest(name = "{0} falls in the hour starting {1}")
    @CsvSource({
            // IST = UTC+5:30, so local hours start at :30 past the UTC hour
            "2026-11-26T10:15:00Z, 2026-11-26T09:30:00Z",
            "2026-11-26T09:30:00Z, 2026-11-26T09:30:00Z",
            "2026-11-26T09:29:59Z, 2026-11-26T08:30:00Z"
    })
    void hoursAreBucketedInTheTariffZone(String ts, String expectedHourStart) {
        assertThat(tariff.hourStart(Instant.parse(ts))).isEqualTo(Instant.parse(expectedHourStart));
    }

    @ParameterizedTest(name = "hour starting {0} (local {1}) is peak={2}")
    @CsvSource({
            "2026-11-26T11:30:00Z, 17:00, false",
            "2026-11-26T12:30:00Z, 18:00, true",
            "2026-11-26T15:30:00Z, 21:00, true",
            "2026-11-26T16:30:00Z, 22:00, false",
            "2026-11-25T18:30:00Z, 00:00, false"
    })
    void peakWindowIsEighteenToTwentyTwoLocal(String hourStart, String local, boolean peak) {
        assertThat(tariff.isPeak(Instant.parse(hourStart))).isEqualTo(peak);
    }

    @Test
    void billingDayRunsFromLocalMidnightToLocalMidnight() {
        LocalDate d = LocalDate.parse("2026-11-26");
        assertThat(tariff.periodStart(d)).isEqualTo(Instant.parse("2026-11-25T18:30:00Z"));
        assertThat(tariff.periodEnd(d)).isEqualTo(Instant.parse("2026-11-26T18:30:00Z"));
    }

    @Test
    void amountAppliesPeakAndOffpeakRatesAndRoundsHalfUp() {
        // 10.000 * 9.50 + 20.000 * 6.00 = 215.00
        assertThat(tariff.amount(new BigDecimal("10.000"), new BigDecimal("20.000"))).isEqualByComparingTo("215.00");
        // 0.333 * 9.50 + 0.001 * 6.00 = 3.1695 -> 3.17
        assertThat(tariff.amount(new BigDecimal("0.333"), new BigDecimal("0.001"))).isEqualByComparingTo("3.17");
    }
}
