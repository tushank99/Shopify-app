package com.shopify.metering.kafka;

import com.shopify.metering.config.MeteringProperties;
import com.shopify.metering.reading.InvalidReadingException;
import com.shopify.metering.reading.MeterReading;
import com.shopify.metering.reading.ReadingParser;
import com.shopify.metering.store.IngestMetrics;
import com.shopify.metering.store.IngestSummary;
import com.shopify.metering.store.ReadingStore;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Batch consumer for meter.readings (key = meterId, so every meter stays on one partition and in order).
 *
 * Per batch: parse each record; structurally invalid ones are published to meter.readings-dlt (and acknowledged
 * by the broker before the offsets are committed); the valid ones are written in one database transaction.
 * Header names on the DLT record match Spring Kafka's, so dlt-inspector reads them like any other DLT.
 */
@Component
public class ReadingListener {

    private static final Logger log = LoggerFactory.getLogger(ReadingListener.class);

    private final ReadingParser parser;
    private final ReadingStore store;
    private final IngestMetrics metrics;
    private final KafkaTemplate<String, byte[]> kafka;
    private final MeteringProperties props;
    private final Clock clock;

    public ReadingListener(ReadingParser parser, ReadingStore store, IngestMetrics metrics,
                           KafkaTemplate<String, byte[]> kafka, MeteringProperties props, Clock clock) {
        this.parser = parser;
        this.store = store;
        this.metrics = metrics;
        this.kafka = kafka;
        this.props = props;
        this.clock = clock;
    }

    @KafkaListener(id = "meter-readings", topics = "${metering.topics.readings}",
            groupId = "${spring.kafka.consumer.group-id}", concurrency = "${metering.consumer.concurrency:3}")
    public void onBatch(List<ConsumerRecord<String, byte[]>> records) {
        metrics.received(records.size());

        List<MeterReading> valid = new ArrayList<>(records.size());
        List<CompletableFuture<?>> deadLetters = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> record : records) {
            try {
                valid.add(parser.parse(record.value()));
            } catch (InvalidReadingException e) {
                metrics.invalid(e.getReason());
                log.debug("Invalid reading -> {} (partition={}, offset={}, reason={})",
                        props.topics().readingsDlt(), record.partition(), record.offset(), e.getReason());
                deadLetters.add(deadLetter(record, e));
            }
        }
        awaitAll(deadLetters);

        if (valid.isEmpty()) {
            return;
        }
        IngestSummary summary = store.ingest(valid, clock.instant());
        metrics.ingested(summary);

        long now = clock.millis();
        for (int i = 0; i < valid.size(); i++) {
            Long sentAt = valid.get(i).sentAtMs();
            if (summary.inserted()[i] && sentAt != null) {
                metrics.latency(now - sentAt);
            }
        }
    }

    private CompletableFuture<?> deadLetter(ConsumerRecord<String, byte[]> record, InvalidReadingException e) {
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(props.topics().readingsDlt(), record.key(), record.value());
        out.headers().add("kafka_dlt-original-topic", bytes(record.topic()));
        out.headers().add("kafka_dlt-original-partition", bytes(String.valueOf(record.partition())));
        out.headers().add("kafka_dlt-original-offset", bytes(String.valueOf(record.offset())));
        out.headers().add("kafka_dlt-exception-fqcn", bytes(e.getClass().getName()));
        out.headers().add("kafka_dlt-exception-message", bytes(e.getReason() + ": " + e.getMessage()));
        return kafka.send(out);
    }

    private static void awaitAll(List<CompletableFuture<?>> futures) {
        if (futures.isEmpty()) {
            return;
        }
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            // Not acknowledged: fail the batch so the offsets are not committed and the batch is retried.
            throw new IllegalStateException("Dead-letter publish failed", e);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

}
