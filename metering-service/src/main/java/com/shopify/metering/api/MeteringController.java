package com.shopify.metering.api;

import com.shopify.metering.billing.BillingService;
import com.shopify.metering.billing.TariffCalculator;
import com.shopify.metering.store.IngestMetrics;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class MeteringController {

    private final BillingService billing;
    private final TariffCalculator tariff;
    private final IngestMetrics metrics;
    private final JdbcTemplate jdbc;

    public MeteringController(BillingService billing, TariffCalculator tariff, IngestMetrics metrics, JdbcTemplate jdbc) {
        this.billing = billing;
        this.tariff = tariff;
        this.metrics = metrics;
        this.jdbc = jdbc;
    }

    /** Pipeline counters of this instance plus table totals. */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>(metrics.snapshot());
        Map<String, Object> db = new LinkedHashMap<>();
        db.put("meterReadings", count("SELECT count(*) FROM meter_reading"));
        db.put("hourlyRows", count("SELECT count(*) FROM hourly_usage"));
        db.put("anomalies", count("SELECT count(*) FROM anomaly"));
        db.put("billsNew", count("SELECT count(*) FROM bill WHERE status = 'NEW'"));
        db.put("billsPosted", count("SELECT count(*) FROM bill WHERE status = 'POSTED'"));
        out.put("database", db);
        return out;
    }

    /** Bill one tariff-zone day now (date = yyyy-MM-dd). Without force the day must be over and quiet. */
    @PostMapping("/billing/run")
    public ResponseEntity<BillingService.PeriodResult> run(@RequestParam LocalDate date,
                                                           @RequestParam(defaultValue = "false") boolean force) {
        BillingService.PeriodResult result = billing.billDate(date, force);
        boolean notReady = "OPEN".equals(result.status()) || "STILL_RECEIVING".equals(result.status());
        return ResponseEntity.status(notReady ? 409 : 200).body(result);
    }

    @GetMapping("/meters/{meterId}/usage")
    public List<Map<String, Object>> usage(@PathVariable String meterId, @RequestParam LocalDate date) {
        List<Map<String, Object>> rows = new ArrayList<>();
        jdbc.query("""
                SELECT hour_start, peak, kwh, reading_count FROM hourly_usage
                 WHERE meter_id = ? AND hour_start >= ? AND hour_start < ? ORDER BY hour_start
                """, rs -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("hourStart", rs.getTimestamp("hour_start").toInstant());
            m.put("peak", rs.getBoolean("peak"));
            m.put("kwh", rs.getBigDecimal("kwh"));
            m.put("readings", rs.getInt("reading_count"));
            rows.add(m);
        }, meterId, Timestamp.from(tariff.periodStart(date)), Timestamp.from(tariff.periodEnd(date)));
        return rows;
    }

    @GetMapping("/meters/{meterId}/bills")
    public List<Map<String, Object>> bills(@PathVariable String meterId,
                                           @RequestParam(defaultValue = "20") int limit) {
        return billing.billsFor(meterId, Math.min(Math.max(limit, 1), 200));
    }

    /** Most recent flagged readings; optionally one kind (ZERO, NEGATIVE, SPIKE, VOLTAGE_LOW, VOLTAGE_HIGH). */
    @GetMapping("/anomalies")
    public List<Map<String, Object>> anomalies(@RequestParam(defaultValue = "50") int limit,
                                               @RequestParam(required = false) String kind) {
        int cap = Math.min(Math.max(limit, 1), 500);
        List<Map<String, Object>> rows = new ArrayList<>();
        String sql = "SELECT meter_id, reading_ts, kind, kwh, voltage, detected_at FROM anomaly "
                + (kind == null ? "" : "WHERE kind = ? ") + "ORDER BY id DESC LIMIT ?";
        Object[] args = kind == null ? new Object[]{cap} : new Object[]{kind, cap};
        jdbc.query(sql, rs -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("meterId", rs.getString("meter_id"));
            m.put("readingTs", rs.getTimestamp("reading_ts").toInstant());
            m.put("kind", rs.getString("kind"));
            m.put("kwh", rs.getBigDecimal("kwh"));
            m.put("voltage", rs.getBigDecimal("voltage"));
            m.put("detectedAt", rs.getTimestamp("detected_at").toInstant());
            rows.add(m);
        }, args);
        return rows;
    }

    private long count(String sql) {
        Long n = jdbc.queryForObject(sql, Long.class);
        return n == null ? 0 : n;
    }
}
