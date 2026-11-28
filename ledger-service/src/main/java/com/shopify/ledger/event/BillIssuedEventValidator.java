package com.shopify.ledger.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Turns the raw Kafka value into a trusted {@link BillIssuedEvent}, or throws {@link InvalidEventException}.
 * Stages: 1) valid JSON  2) JSON Schema  3) mapping  4) business invariants (kind vs revision, period order).
 */
@Component
public class BillIssuedEventValidator {

    private static final String SCHEMA_RESOURCE = "/schemas/bill.issued.v1.schema.json";
    private static final int MAX_REPORTED_ERRORS = 5;

    private final ObjectMapper mapper;
    private final ObjectReader strictTreeReader;
    private final JsonSchema schema;

    public BillIssuedEventValidator(ObjectMapper mapper) {
        this.mapper = mapper;
        this.strictTreeReader = mapper.readerFor(JsonNode.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.schema = loadSchema();
    }

    private JsonSchema loadSchema() {
        try (InputStream in = BillIssuedEventValidator.class.getResourceAsStream(SCHEMA_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("Event schema not found on classpath: " + SCHEMA_RESOURCE);
            }
            return JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V7).getSchema(in);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read event schema " + SCHEMA_RESOURCE, e);
        }
    }

    public BillIssuedEvent parseAndValidate(byte[] payload) {
        if (payload == null || payload.length == 0) {
            throw new InvalidEventException("empty_payload", "Kafka record has no value");
        }

        JsonNode tree;
        try {
            tree = strictTreeReader.readValue(payload);
        } catch (IOException e) {
            throw new InvalidEventException("malformed_json", "Payload is not valid JSON: " + e.getMessage(), e);
        }
        if (tree == null || tree.isNull() || tree.isMissingNode()) {
            throw new InvalidEventException("malformed_json", "Payload is JSON null");
        }

        Set<ValidationMessage> errors = schema.validate(tree);
        if (!errors.isEmpty()) {
            String detail = errors.stream()
                    .map(ValidationMessage::getMessage)
                    .sorted()
                    .limit(MAX_REPORTED_ERRORS)
                    .collect(Collectors.joining("; "));
            throw new InvalidEventException("schema_violation",
                    "Payload violates bill.issued v1 (" + errors.size() + " error(s)): " + detail);
        }

        BillIssuedEvent event;
        try {
            event = mapper.treeToValue(tree, BillIssuedEvent.class);
        } catch (JsonProcessingException | IllegalArgumentException e) {
            throw new InvalidEventException("schema_violation", "Payload could not be mapped: " + e.getMessage(), e);
        }

        if (!event.periodEnd().isAfter(event.periodStart())) {
            throw new InvalidEventException("period_invalid",
                    "periodEnd must be after periodStart (billId=" + event.billId() + ")");
        }
        boolean first = "BILL".equals(event.kind());
        if (first && event.revision() != 0 || !first && event.revision() < 1) {
            throw new InvalidEventException("revision_mismatch",
                    "kind " + event.kind() + " cannot have revision " + event.revision() + " (billId=" + event.billId() + ")");
        }
        if (first && (event.amount().signum() < 0 || event.peakKwh().signum() < 0 || event.offpeakKwh().signum() < 0)) {
            throw new InvalidEventException("negative_bill",
                    "A first bill cannot be negative (billId=" + event.billId() + ")");
        }
        return event;
    }
}
