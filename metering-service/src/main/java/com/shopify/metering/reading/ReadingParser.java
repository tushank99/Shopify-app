package com.shopify.metering.reading;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.shopify.metering.config.MeteringProperties;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.regex.Pattern;

/**
 * Schema validation for meter readings: {@code {"meterId":"MTR-000123","ts":"2026-11-26T10:15:00Z","kwh":0.412,
 * "voltage":231.4}} (optional {@code sentAt}: producer epoch millis).
 *
 * Only structurally broken records are rejected here (they go to the dead-letter topic). Readings that are
 * well-formed but physically suspicious (zero, negative, spike, voltage out of band) are accepted and flagged
 * by {@link AnomalyDetector}.
 */
@Component
public class ReadingParser {

    private static final Pattern METER_ID = Pattern.compile("^MTR-[0-9]{4,10}$");
    private static final BigDecimal MAX_KWH = new BigDecimal("1000000");
    private static final BigDecimal MAX_VOLTAGE = new BigDecimal("10000");

    private final ObjectReader reader;
    private final MeteringProperties props;
    private final Clock clock;

    public ReadingParser(ObjectMapper mapper, MeteringProperties props, Clock clock) {
        this.reader = mapper.readerFor(JsonNode.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.props = props;
        this.clock = clock;
    }

    public MeterReading parse(byte[] payload) {
        if (payload == null || payload.length == 0) {
            throw new InvalidReadingException("empty_payload", "Kafka record has no value");
        }
        JsonNode tree;
        try {
            tree = reader.readValue(payload);
        } catch (IOException e) {
            throw new InvalidReadingException("malformed_json", "Payload is not valid JSON: " + e.getMessage(), e);
        }
        if (tree == null || !tree.isObject()) {
            throw new InvalidReadingException("malformed_json", "Payload is not a JSON object");
        }

        JsonNode meter = tree.get("meterId");
        if (meter == null || !meter.isTextual() || !METER_ID.matcher(meter.asText()).matches()) {
            throw new InvalidReadingException("meter_id_invalid", "meterId missing or not MTR-<4-10 digits>");
        }

        Instant ts = parseTimestamp(tree.get("ts"));
        BigDecimal kwh = parseNumber(tree.get("kwh"), "kwh", MAX_KWH, 3);
        BigDecimal voltage = parseNumber(tree.get("voltage"), "voltage", MAX_VOLTAGE, 2);

        JsonNode sentAt = tree.get("sentAt");
        Long sentAtMs = sentAt != null && sentAt.isIntegralNumber() ? sentAt.asLong() : null;
        return new MeterReading(meter.asText(), ts, kwh, voltage, sentAtMs);
    }

    private Instant parseTimestamp(JsonNode node) {
        if (node == null || !node.isTextual()) {
            throw new InvalidReadingException("ts_invalid", "ts missing or not an ISO-8601 string");
        }
        Instant ts;
        try {
            ts = Instant.parse(node.asText());
        } catch (DateTimeParseException e) {
            throw new InvalidReadingException("ts_invalid", "ts is not an ISO-8601 instant: " + node.asText(), e);
        }
        if (ts.isAfter(clock.instant().plus(props.maxFutureSkew()))) {
            throw new InvalidReadingException("ts_in_future", "ts is in the future: " + ts);
        }
        return ts.truncatedTo(ChronoUnit.SECONDS);
    }

    private static BigDecimal parseNumber(JsonNode node, String field, BigDecimal max, int scale) {
        if (node == null || !node.isNumber()) {
            throw new InvalidReadingException(field + "_invalid", field + " missing or not a number");
        }
        BigDecimal value = node.decimalValue();
        if (value.abs().compareTo(max) > 0) {
            throw new InvalidReadingException(field + "_out_of_range", field + " out of range: " + value);
        }
        return value.setScale(scale, RoundingMode.HALF_UP);
    }
}
