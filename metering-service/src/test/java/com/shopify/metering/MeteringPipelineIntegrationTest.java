package com.shopify.metering;

import com.shopify.metering.billing.BillingService;
import com.shopify.metering.reading.MeterReading;
import com.shopify.metering.store.IngestSummary;
import com.shopify.metering.store.ReadingStore;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real SQL (dedupe, hourly upsert, usage-vs-billed query, adjustments) against Postgres. The Kafka
 * listener and the bill publisher are switched off; they have no logic of their own beyond the store/billing calls.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.kafka.listener.auto-startup=false",
                "metering.publisher.enabled=false",
                "metering.billing.enabled=false"
        })
@Testcontainers
class MeteringPipelineIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> POSTGRES.getJdbcUrl() + "&currentSchema=metering");
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    ReadingStore store;
    @Autowired
    BillingService billing;
    @Autowired
    JdbcTemplate jdbc;

    private static MeterReading reading(String meter, String ts, String kwh, String voltage) {
        return new MeterReading(meter, Instant.parse(ts), new BigDecimal(kwh), new BigDecimal(voltage), null);
    }

    private BigDecimal hourlyKwh(String meter) {
        return jdbc.queryForObject("SELECT COALESCE(SUM(kwh), 0) FROM hourly_usage WHERE meter_id = ?",
                BigDecimal.class, meter);
    }

    @Test
    void duplicatesAreDroppedAndNeverDoubleCounted_evenWithinOneBatch() {
        Instant now = Instant.parse("2026-11-26T12:00:00Z");
        MeterReading a = reading("MTR-100001", "2026-11-20T04:00:00Z", "0.500", "230.00");
        IngestSummary first = store.ingest(List.of(a, a, reading("MTR-100001", "2026-11-20T04:15:00Z", "0.250", "230.00")), now);
        assertThat(first.newReadings()).isEqualTo(2);
        assertThat(first.duplicates()).isEqualTo(1);

        IngestSummary replay = store.ingest(List.of(a), now);
        assertThat(replay.newReadings()).isZero();
        assertThat(replay.duplicates()).isEqualTo(1);

        assertThat(hourlyKwh("MTR-100001")).isEqualByComparingTo("0.750");
    }

    @Test
    void outOfOrderReadingsLandInTheirOwnHour() {
        Instant now = Instant.parse("2026-11-26T12:00:00Z");
        // Tariff-zone hours start at :30 past the UTC hour (IST = UTC+5:30). Send the latest reading first.
        store.ingest(List.of(reading("MTR-100002", "2026-11-20T05:10:00Z", "0.300", "230.00")), now);
        store.ingest(List.of(reading("MTR-100002", "2026-11-20T04:10:00Z", "0.100", "230.00")), now);
        store.ingest(List.of(reading("MTR-100002", "2026-11-20T04:50:00Z", "0.200", "230.00")), now);

        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT hour_start, kwh, reading_count FROM hourly_usage WHERE meter_id = 'MTR-100002' ORDER BY hour_start");
        assertThat(rows).hasSize(2);
        // 04:10Z belongs to the hour starting 03:30Z; 04:50Z and 05:10Z both belong to the hour starting 04:30Z
        assertThat(((java.sql.Timestamp) rows.get(0).get("hour_start")).toInstant()).isEqualTo(Instant.parse("2026-11-20T03:30:00Z"));
        assertThat((BigDecimal) rows.get(0).get("kwh")).isEqualByComparingTo("0.100");
        assertThat(((java.sql.Timestamp) rows.get(1).get("hour_start")).toInstant()).isEqualTo(Instant.parse("2026-11-20T04:30:00Z"));
        assertThat((BigDecimal) rows.get(1).get("kwh")).isEqualByComparingTo("0.500");
        assertThat(rows.get(1).get("reading_count")).isEqualTo(2);
    }

    @Test
    void flaggedReadingsAreStoredAndListedButExcludedFromBilling() {
        Instant now = Instant.parse("2026-11-26T12:00:00Z");
        IngestSummary s = store.ingest(List.of(
                reading("MTR-100003", "2026-11-20T06:00:00Z", "0.400", "230.00"),
                reading("MTR-100003", "2026-11-20T06:15:00Z", "0.000", "230.00"),
                reading("MTR-100003", "2026-11-20T06:30:00Z", "-1.000", "230.00"),
                reading("MTR-100003", "2026-11-20T06:45:00Z", "9.000", "230.00"),
                reading("MTR-100003", "2026-11-20T07:00:00Z", "0.400", "150.00")), now);

        assertThat(s.newReadings()).isEqualTo(5);
        assertThat(s.billable()).isEqualTo(1);
        assertThat(s.flagged()).containsEntry("ZERO", 1).containsEntry("NEGATIVE", 1)
                .containsEntry("SPIKE", 1).containsEntry("VOLTAGE_LOW", 1);
        assertThat(hourlyKwh("MTR-100003")).isEqualByComparingTo("0.400");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM anomaly WHERE meter_id = 'MTR-100003'", Integer.class))
                .isEqualTo(4);
    }

    @Test
    void billThenLateReadingProducesAnAdjustmentWithOnlyTheDifference() {
        Instant now = Instant.parse("2026-11-26T12:00:00Z");
        LocalDate day = LocalDate.parse("2026-11-20"); // IST day: 2026-11-19T18:30Z .. 2026-11-20T18:30Z
        String meter = "MTR-100004";
        // 12:00Z = 17:30 IST (off-peak); 13:00Z = 18:30 IST (peak)
        store.ingest(List.of(
                reading(meter, "2026-11-20T12:00:00Z", "2.000", "230.00"),
                reading(meter, "2026-11-20T13:00:00Z", "1.000", "230.00")), now);

        BillingService.PeriodResult first = billing.billDate(day, true);
        assertThat(first.status()).isEqualTo("BILLED");
        assertThat(first.adjustments()).isZero();

        Map<String, Object> bill = jdbc.queryForMap("SELECT * FROM bill WHERE meter_id = ? AND revision = 0", meter);
        assertThat(bill.get("kind")).isEqualTo("BILL");
        assertThat((BigDecimal) bill.get("peak_kwh")).isEqualByComparingTo("1.000");
        assertThat((BigDecimal) bill.get("offpeak_kwh")).isEqualByComparingTo("2.000");
        assertThat((BigDecimal) bill.get("amount")).isEqualByComparingTo("21.50"); // 1*9.50 + 2*6.00
        assertThat(bill.get("bill_id")).isEqualTo("MTR-100004:2026-11-19T18:30:00Z:r0");
        assertThat(bill.get("status")).isEqualTo("NEW");

        // Nothing changed: billing again creates nothing.
        assertThat(billing.billDate(day, true).status()).isEqualTo("UP_TO_DATE");

        // A late reading for an already billed day (peak hour).
        store.ingest(List.of(reading(meter, "2026-11-20T13:15:00Z", "0.500", "230.00")), now);
        BillingService.PeriodResult second = billing.billDate(day, true);
        assertThat(second.adjustments()).isEqualTo(1);

        Map<String, Object> adj = jdbc.queryForMap("SELECT * FROM bill WHERE meter_id = ? AND revision = 1", meter);
        assertThat(adj.get("kind")).isEqualTo("ADJUSTMENT");
        assertThat((BigDecimal) adj.get("peak_kwh")).isEqualByComparingTo("0.500");
        assertThat((BigDecimal) adj.get("offpeak_kwh")).isEqualByComparingTo("0.000");
        assertThat((BigDecimal) adj.get("amount")).isEqualByComparingTo("4.75"); // 0.5 * 9.50
        assertThat(adj.get("bill_id")).isEqualTo("MTR-100004:2026-11-19T18:30:00Z:r1");

        // The original bill was not rewritten, and a third run is a no-op again.
        assertThat((BigDecimal) jdbc.queryForObject(
                "SELECT amount FROM bill WHERE bill_id = 'MTR-100004:2026-11-19T18:30:00Z:r0'", BigDecimal.class))
                .isEqualByComparingTo("21.50");
        assertThat(billing.billDate(day, true).status()).isEqualTo("UP_TO_DATE");
    }

    @Test
    void anOpenDayIsNotBilledUnlessForced() {
        LocalDate tomorrow = LocalDate.now().plusDays(2);
        assertThat(billing.billDate(tomorrow, false).status()).isEqualTo("OPEN");
    }
}
