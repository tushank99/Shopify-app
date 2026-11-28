package com.shopify.metering.billing;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.shopify.metering.config.MeteringProperties;
import com.shopify.metering.store.IngestMetrics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Transactional outbox for bills: rows in {@code bill} with status NEW are published to bill.issued and then
 * marked POSTED. The claim uses FOR UPDATE SKIP LOCKED, so several instances never publish the same row at once.
 * If the process dies between send and commit the row is sent again, which is fine: eventId and billId are
 * deterministic and the ledger ignores the second copy.
 */
@Component
@ConditionalOnProperty(name = "metering.publisher.enabled", havingValue = "true", matchIfMissing = true)
public class BillPublisher {

    private static final Logger log = LoggerFactory.getLogger(BillPublisher.class);
    private static final int BATCH = 500;

    private record Pending(String billId, String meterId, Instant periodStart, Instant periodEnd, int revision,
                           String kind, BigDecimal peakKwh, BigDecimal offpeakKwh, BigDecimal amount,
                           String currency, Instant createdAt) {
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final KafkaTemplate<String, byte[]> kafka;
    private final ObjectMapper mapper;
    private final MeteringProperties props;
    private final IngestMetrics metrics;

    public BillPublisher(JdbcTemplate jdbc, TransactionTemplate tx, KafkaTemplate<String, byte[]> kafka,
                         ObjectMapper mapper, MeteringProperties props, IngestMetrics metrics) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.kafka = kafka;
        this.mapper = mapper;
        this.props = props;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelay = 1000, initialDelay = 5000)
    public void publishPending() {
        try {
            int sent;
            do {
                Integer n = tx.execute(status -> publishBatch());
                sent = n == null ? 0 : n;
            } while (sent == BATCH);
        } catch (RuntimeException e) {
            log.warn("Bill publish failed, will retry: {}", e.toString());
        }
    }

    private int publishBatch() {
        List<Pending> rows = jdbc.query("""
                SELECT bill_id, meter_id, period_start, period_end, revision, kind,
                       peak_kwh, offpeak_kwh, amount, currency, created_at
                  FROM bill WHERE status = 'NEW' ORDER BY created_at, bill_id
                 LIMIT ? FOR UPDATE SKIP LOCKED
                """, (rs, i) -> new Pending(
                rs.getString("bill_id"), rs.getString("meter_id"),
                rs.getTimestamp("period_start").toInstant(), rs.getTimestamp("period_end").toInstant(),
                rs.getInt("revision"), rs.getString("kind"),
                rs.getBigDecimal("peak_kwh"), rs.getBigDecimal("offpeak_kwh"), rs.getBigDecimal("amount"),
                rs.getString("currency"), rs.getTimestamp("created_at").toInstant()), BATCH);
        if (rows.isEmpty()) {
            return 0;
        }

        List<CompletableFuture<?>> sends = new ArrayList<>(rows.size());
        for (Pending p : rows) {
            sends.add(kafka.send(new ProducerRecord<>(props.topics().bills(), p.meterId(), toJson(p))));
        }
        try {
            CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException("Kafka did not acknowledge " + rows.size() + " bills", e);
        }

        jdbc.batchUpdate("UPDATE bill SET status = 'POSTED', posted_at = now() WHERE bill_id = ?",
                rows.stream().map(p -> new Object[]{p.billId()}).toList());
        metrics.billsPosted(rows.size());
        return rows.size();
    }

    private byte[] toJson(Pending p) {
        ObjectNode n = mapper.createObjectNode();
        n.put("eventId", UUID.nameUUIDFromBytes(("bill:" + p.billId()).getBytes(StandardCharsets.UTF_8)).toString());
        n.put("eventType", "bill.issued");
        n.put("schemaVersion", 1);
        n.put("billId", p.billId());
        n.put("meterId", p.meterId());
        n.put("periodStart", p.periodStart().toString());
        n.put("periodEnd", p.periodEnd().toString());
        n.put("revision", p.revision());
        n.put("kind", p.kind());
        n.put("peakKwh", p.peakKwh().setScale(3).toPlainString());
        n.put("offpeakKwh", p.offpeakKwh().setScale(3).toPlainString());
        n.put("amount", p.amount().setScale(2).toPlainString());
        n.put("currency", p.currency());
        n.put("issuedAt", p.createdAt().toString());
        try {
            return mapper.writeValueAsBytes(n);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

}
