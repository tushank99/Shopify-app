package com.shopify.metering.store;

import com.shopify.metering.billing.TariffCalculator;
import com.shopify.metering.reading.AnomalyDetector;
import com.shopify.metering.reading.MeterReading;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Writes a batch of readings and their hourly aggregate in ONE transaction.
 *
 * Duplicates: INSERT ... ON CONFLICT (meter_id, reading_ts) DO NOTHING reports 0 rows for a reading we already
 * have, and only newly inserted, non-flagged readings are added to hourly_usage. So a duplicate can never
 * double-count, whether it repeats within the batch, across batches, or after a replay.
 *
 * Late / out-of-order readings: the hourly bucket comes from the reading's own timestamp, so arrival order does
 * not matter; the upsert simply adds to the right (meter, hour) row.
 */
@Repository
public class ReadingStore {

    private static final String INSERT_READING = """
            INSERT INTO meter_reading (meter_id, reading_ts, kwh, voltage, flags, received_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (meter_id, reading_ts) DO NOTHING
            """;

    private static final String UPSERT_HOURLY = """
            INSERT INTO hourly_usage (meter_id, hour_start, peak, kwh, reading_count, updated_at)
            VALUES (?, ?, ?, ?, ?, now())
            ON CONFLICT (meter_id, hour_start) DO UPDATE
               SET kwh = hourly_usage.kwh + EXCLUDED.kwh,
                   reading_count = hourly_usage.reading_count + EXCLUDED.reading_count,
                   updated_at = now()
            """;

    private static final String INSERT_ANOMALY = """
            INSERT INTO anomaly (meter_id, reading_ts, kind, kwh, voltage) VALUES (?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbc;
    private final AnomalyDetector detector;
    private final TariffCalculator tariff;

    public ReadingStore(JdbcTemplate jdbc, AnomalyDetector detector, TariffCalculator tariff) {
        this.jdbc = jdbc;
        this.detector = detector;
        this.tariff = tariff;
    }

    private record Hour(String meterId, Instant hourStart) implements Comparable<Hour> {
        @Override
        public int compareTo(Hour o) {
            int c = meterId.compareTo(o.meterId);
            return c != 0 ? c : hourStart.compareTo(o.hourStart);
        }
    }

    private record HourAgg(BigDecimal kwh, int count) {
    }

    private record Flagged(MeterReading reading, List<String> kinds) {
    }

    @Transactional
    public IngestSummary ingest(List<MeterReading> readings, Instant receivedAt) {
        int n = readings.size();
        List<List<String>> flags = new ArrayList<>(n);
        for (MeterReading r : readings) {
            flags.add(detector.detect(r));
        }

        Timestamp received = Timestamp.from(receivedAt);
        int[] counts = jdbc.batchUpdate(INSERT_READING, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                MeterReading r = readings.get(i);
                ps.setString(1, r.meterId());
                ps.setTimestamp(2, Timestamp.from(r.ts()));
                ps.setBigDecimal(3, r.kwh());
                ps.setBigDecimal(4, r.voltage());
                ps.setString(5, flags.get(i).isEmpty() ? null : String.join(",", flags.get(i)));
                ps.setTimestamp(6, received);
            }

            @Override
            public int getBatchSize() {
                return n;
            }
        });

        boolean[] inserted = new boolean[n];
        Map<Hour, HourAgg> hourly = new TreeMap<>();
        List<Flagged> flagged = new ArrayList<>();
        Map<String, Integer> flaggedByKind = new HashMap<>();
        int newReadings = 0;
        int billable = 0;
        for (int i = 0; i < n; i++) {
            inserted[i] = counts[i] != 0; // 1 = inserted, 0 = duplicate (SUCCESS_NO_INFO counts as inserted)
            if (!inserted[i]) {
                continue;
            }
            newReadings++;
            MeterReading r = readings.get(i);
            if (flags.get(i).isEmpty()) {
                billable++;
                hourly.merge(new Hour(r.meterId(), tariff.hourStart(r.ts())), new HourAgg(r.kwh(), 1),
                        (a, b) -> new HourAgg(a.kwh().add(b.kwh()), a.count() + b.count()));
            } else {
                flagged.add(new Flagged(r, flags.get(i)));
                flags.get(i).forEach(k -> flaggedByKind.merge(k, 1, Integer::sum));
            }
        }

        if (!hourly.isEmpty()) {
            List<Map.Entry<Hour, HourAgg>> rows = new ArrayList<>(hourly.entrySet());
            jdbc.batchUpdate(UPSERT_HOURLY, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    Map.Entry<Hour, HourAgg> e = rows.get(i);
                    ps.setString(1, e.getKey().meterId());
                    ps.setTimestamp(2, Timestamp.from(e.getKey().hourStart()));
                    ps.setBoolean(3, tariff.isPeak(e.getKey().hourStart()));
                    ps.setBigDecimal(4, e.getValue().kwh());
                    ps.setInt(5, e.getValue().count());
                }

                @Override
                public int getBatchSize() {
                    return rows.size();
                }
            });
        }

        List<Object[]> anomalyRows = new ArrayList<>();
        for (Flagged f : flagged) {
            for (String kind : f.kinds()) {
                anomalyRows.add(new Object[]{f.reading().meterId(), Timestamp.from(f.reading().ts()), kind,
                        f.reading().kwh(), f.reading().voltage()});
            }
        }
        if (!anomalyRows.isEmpty()) {
            jdbc.batchUpdate(INSERT_ANOMALY, anomalyRows);
        }

        return new IngestSummary(inserted, newReadings, n - newReadings, billable, flaggedByKind);
    }
}
