package com.shopify.metering.billing;

import com.shopify.metering.config.MeteringProperties;
import com.shopify.metering.store.IngestMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * Time-of-use billing. One billing period = one tariff-zone day.
 *
 * For every meter, usage in the period (hourly_usage, peak vs off-peak) is compared with what has already been
 * billed for that period. If they differ, a new revision is written: revision 0 is the bill, revision N >= 1 is
 * an adjustment holding only the DIFFERENCE (kWh and amount). That is how a reading that arrives after its day was
 * billed is handled: the bill is never rewritten, a correction is appended. Re-running a period with no new
 * data creates nothing, so the job is safe to repeat and safe on several instances (unique constraints).
 */
@Service
public class BillingService {

    private static final Logger log = LoggerFactory.getLogger(BillingService.class);

    private static final String USAGE_VS_BILLED = """
            SELECT u.meter_id, u.peak_kwh, u.offpeak_kwh,
                   COALESCE(b.peak_kwh, 0)    AS billed_peak,
                   COALESCE(b.offpeak_kwh, 0) AS billed_offpeak,
                   COALESCE(b.next_rev, 0)    AS next_rev
              FROM (SELECT meter_id,
                           COALESCE(SUM(kwh) FILTER (WHERE peak), 0)     AS peak_kwh,
                           COALESCE(SUM(kwh) FILTER (WHERE NOT peak), 0) AS offpeak_kwh
                      FROM hourly_usage
                     WHERE hour_start >= ? AND hour_start < ?
                     GROUP BY meter_id) u
              LEFT JOIN (SELECT meter_id,
                                SUM(peak_kwh) AS peak_kwh, SUM(offpeak_kwh) AS offpeak_kwh,
                                MAX(revision) + 1 AS next_rev
                           FROM bill
                          WHERE period_start = ?
                          GROUP BY meter_id) b ON b.meter_id = u.meter_id
             WHERE u.peak_kwh <> COALESCE(b.peak_kwh, 0) OR u.offpeak_kwh <> COALESCE(b.offpeak_kwh, 0)
             ORDER BY u.meter_id
            """;

    private static final String INSERT_BILL = """
            INSERT INTO bill (bill_id, meter_id, period_start, period_end, revision, kind,
                              peak_kwh, offpeak_kwh, amount, currency)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT DO NOTHING
            """;

    public record PeriodResult(LocalDate date, Instant periodStart, Instant periodEnd,
                               String status, int bills, int adjustments) {
    }

    private record Row(String meterId, BigDecimal peak, BigDecimal offpeak, int revision) {
    }

    private final JdbcTemplate jdbc;
    private final TariffCalculator tariff;
    private final MeteringProperties props;
    private final IngestMetrics metrics;
    private final Clock clock;

    public BillingService(JdbcTemplate jdbc, TariffCalculator tariff, MeteringProperties props,
                          IngestMetrics metrics, Clock clock) {
        this.jdbc = jdbc;
        this.tariff = tariff;
        this.props = props;
        this.metrics = metrics;
        this.clock = clock;
    }

    /** Scheduled sweep over the last few days; each period is only billed once it is closed and quiet. */
    @Scheduled(fixedDelayString = "${metering.billing.interval:PT15S}", initialDelayString = "PT10S")
    public void sweep() {
        if (!props.billing().enabled()) {
            return;
        }
        LocalDate today = tariff.today(clock.instant());
        for (int back = props.billing().lookbackDays(); back >= 0; back--) {
            try {
                PeriodResult r = billDate(today.minusDays(back), false);
                if (r.bills() + r.adjustments() > 0) {
                    log.info("Billed {}: {} bills, {} adjustments", r.date(), r.bills(), r.adjustments());
                }
            } catch (RuntimeException e) {
                log.error("Billing sweep failed for {}", today.minusDays(back), e);
            }
        }
    }

    /**
     * @param force skip the "period is over" and "no recent readings" checks (operator override).
     */
    @Transactional
    public PeriodResult billDate(LocalDate date, boolean force) {
        Instant start = tariff.periodStart(date);
        Instant end = tariff.periodEnd(date);
        Instant now = clock.instant();

        if (!force) {
            if (now.isBefore(end.plus(props.billing().grace()))) {
                return new PeriodResult(date, start, end, "OPEN", 0, 0);
            }
            Timestamp lastUpdate = jdbc.queryForObject(
                    "SELECT max(updated_at) FROM hourly_usage WHERE hour_start >= ? AND hour_start < ?",
                    Timestamp.class, Timestamp.from(start), Timestamp.from(end));
            if (lastUpdate != null && lastUpdate.toInstant().isAfter(now.minus(props.billing().quietFor()))) {
                return new PeriodResult(date, start, end, "STILL_RECEIVING", 0, 0);
            }
        }

        List<Row> rows = jdbc.query(USAGE_VS_BILLED, (rs, i) -> new Row(
                        rs.getString("meter_id"),
                        rs.getBigDecimal("peak_kwh").subtract(rs.getBigDecimal("billed_peak")),
                        rs.getBigDecimal("offpeak_kwh").subtract(rs.getBigDecimal("billed_offpeak")),
                        rs.getInt("next_rev")),
                Timestamp.from(start), Timestamp.from(end), Timestamp.from(start));
        if (rows.isEmpty()) {
            return new PeriodResult(date, start, end, "UP_TO_DATE", 0, 0);
        }

        int[] counts = jdbc.batchUpdate(INSERT_BILL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                Row r = rows.get(i);
                ps.setString(1, billId(r.meterId(), start, r.revision()));
                ps.setString(2, r.meterId());
                ps.setTimestamp(3, Timestamp.from(start));
                ps.setTimestamp(4, Timestamp.from(end));
                ps.setInt(5, r.revision());
                ps.setString(6, r.revision() == 0 ? "BILL" : "ADJUSTMENT");
                ps.setBigDecimal(7, r.peak());
                ps.setBigDecimal(8, r.offpeak());
                ps.setBigDecimal(9, tariff.amount(r.peak(), r.offpeak()));
                ps.setString(10, tariff.currency());
            }

            @Override
            public int getBatchSize() {
                return rows.size();
            }
        });

        int bills = 0;
        int adjustments = 0;
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] == 0) {
                continue; // another instance wrote this revision first
            }
            if (rows.get(i).revision() == 0) {
                bills++;
            } else {
                adjustments++;
            }
        }
        metrics.billsCreated(bills + adjustments);
        return new PeriodResult(date, start, end, "BILLED", bills, adjustments);
    }

    /** Deterministic: (meter, period, revision) always yields the same id, which is what makes posting idempotent. */
    public static String billId(String meterId, Instant periodStart, int revision) {
        return meterId + ":" + periodStart + ":r" + revision;
    }

    public List<java.util.Map<String, Object>> billsFor(String meterId, int limit) {
        List<java.util.Map<String, Object>> out = new ArrayList<>();
        jdbc.query("""
                SELECT bill_id, period_start, period_end, revision, kind, peak_kwh, offpeak_kwh, amount, currency, status
                  FROM bill WHERE meter_id = ? ORDER BY period_start DESC, revision DESC LIMIT ?
                """, rs -> {
            java.util.Map<String, Object> m = new java.util.LinkedHashMap<>();
            m.put("billId", rs.getString("bill_id"));
            m.put("periodStart", rs.getTimestamp("period_start").toInstant());
            m.put("periodEnd", rs.getTimestamp("period_end").toInstant());
            m.put("revision", rs.getInt("revision"));
            m.put("kind", rs.getString("kind"));
            m.put("peakKwh", rs.getBigDecimal("peak_kwh"));
            m.put("offpeakKwh", rs.getBigDecimal("offpeak_kwh"));
            m.put("amount", rs.getBigDecimal("amount"));
            m.put("currency", rs.getString("currency"));
            m.put("status", rs.getString("status"));
            out.add(m);
        }, meterId, limit);
        return out;
    }
}
