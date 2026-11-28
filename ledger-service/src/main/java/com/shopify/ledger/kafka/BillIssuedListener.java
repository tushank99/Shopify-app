package com.shopify.ledger.kafka;

import com.shopify.ledger.event.BillIssuedEvent;
import com.shopify.ledger.event.BillIssuedEventValidator;
import com.shopify.ledger.event.InvalidEventException;
import com.shopify.ledger.service.BillLedgerService;
import com.shopify.ledger.service.IngestionOutcome;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumes bill.issued from metering-service. Same failure routing as {@link OrderPlacedListener}:
 * invalid event -> straight to bill.issued-dlt; transient failure -> bill.issued-retry-N with backoff, then the DLT;
 * duplicate eventId / billId -> counted, offset committed.
 * Topics are pre-created (docker-compose kafka-init, Helm chart); attempts=3 => retry-0, retry-1 and the DLT.
 */
@Component
public class BillIssuedListener {

    private static final Logger log = LoggerFactory.getLogger(BillIssuedListener.class);

    /** Second guard in V2__bill_entry.sql: UNIQUE (bill_id). */
    private static final String BILL_ID_CONSTRAINT = "uq_bill_entry_bill_id";

    private final BillIssuedEventValidator validator;
    private final BillLedgerService billLedger;
    private final MeterRegistry meters;

    public BillIssuedListener(BillIssuedEventValidator validator, BillLedgerService billLedger, MeterRegistry meters) {
        this.validator = validator;
        this.billLedger = billLedger;
        this.meters = meters;
    }

    @RetryableTopic(
            attempts = "${ledger.bill.retry.attempts:3}",
            backoff = @Backoff(
                    delayExpression = "${ledger.retry.delay-ms:2000}",
                    multiplierExpression = "${ledger.retry.multiplier:2.0}",
                    maxDelayExpression = "${ledger.retry.max-delay-ms:30000}"),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            autoCreateTopics = "false",
            numPartitions = "3",
            replicationFactor = "1",
            kafkaTemplate = "dltKafkaTemplate",
            traversingCauses = "true",
            exclude = {InvalidEventException.class, DeserializationException.class})
    @KafkaListener(
            id = "bill-issued-listener",
            topics = "${ledger.bill.topic:bill.issued}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${ledger.bill.concurrency:3}")
    public void onMessage(ConsumerRecord<String, byte[]> record) {
        BillIssuedEvent event;
        try {
            event = validator.parseAndValidate(record.value());
        } catch (InvalidEventException e) {
            meters.counter("ledger.bills.invalid", "reason", e.getReason()).increment();
            log.warn("Invalid bill event -> dead-letter topic (topic={}, partition={}, offset={}, reason={}): {}",
                    record.topic(), record.partition(), record.offset(), e.getReason(), e.getMessage());
            throw e;
        }

        IngestionOutcome outcome;
        try {
            outcome = billLedger.ingest(event);
        } catch (DataIntegrityViolationException e) {
            if (!isBillIdConflict(e)) {
                throw e;
            }
            outcome = IngestionOutcome.DUPLICATE_BILL;
        }

        switch (outcome) {
            case INSERTED -> meters.counter("ledger.bills.ingested", "kind", event.kind()).increment();
            case DUPLICATE_EVENT -> {
                meters.counter("ledger.bills.duplicate", "reason", "event_id").increment();
                log.info("Duplicate bill eventId ignored: {} (billId={})", event.eventId(), event.billId());
            }
            case DUPLICATE_BILL -> {
                meters.counter("ledger.bills.duplicate", "reason", "bill_id").increment();
                log.warn("Duplicate billId ignored: {} already ledgered under another eventId (this eventId={})",
                        event.billId(), event.eventId());
            }
            default -> throw new IllegalStateException("Unexpected outcome " + outcome);
        }
    }

    /** Terminal handler for bill.issued-dlt. Never throws. Replay with dlt-inspector after fixing the cause. */
    @DltHandler
    public void onDeadLetter(ConsumerRecord<String, byte[]> record) {
        meters.counter("ledger.bills.dlt").increment();
        log.error("DEAD LETTER bill (originalTopic={}, key={}, dltPartition={}, dltOffset={}, exception={}, message={}, "
                        + "payloadBytes={})",
                header(record, KafkaHeaders.ORIGINAL_TOPIC),
                record.key(),
                record.partition(),
                record.offset(),
                header(record, KafkaHeaders.EXCEPTION_FQCN),
                header(record, KafkaHeaders.EXCEPTION_MESSAGE),
                record.value() == null ? 0 : record.value().length);
    }

    private static boolean isBillIdConflict(Throwable error) {
        String message = NestedExceptionUtils.getMostSpecificCause(error).getMessage();
        return message != null && message.contains(BILL_ID_CONSTRAINT);
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
