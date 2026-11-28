package com.shopify.metering.reading;

import com.shopify.metering.config.MeteringProperties;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Flags readings that are valid but suspicious. Flagged readings are stored and listed under /api/anomalies,
 * but excluded from billing until someone reviews them.
 */
@Component
public class AnomalyDetector {

    public static final String NEGATIVE = "NEGATIVE";
    public static final String ZERO = "ZERO";
    public static final String SPIKE = "SPIKE";
    public static final String VOLTAGE_LOW = "VOLTAGE_LOW";
    public static final String VOLTAGE_HIGH = "VOLTAGE_HIGH";

    private final MeteringProperties.Anomaly limits;

    public AnomalyDetector(MeteringProperties props) {
        this.limits = props.anomaly();
    }

    public List<String> detect(MeterReading r) {
        List<String> flags = new ArrayList<>(2);
        if (r.kwh().signum() < 0) {
            flags.add(NEGATIVE);
        } else if (r.kwh().signum() == 0) {
            flags.add(ZERO);
        } else if (r.kwh().compareTo(limits.spikeKwh()) > 0) {
            flags.add(SPIKE);
        }
        if (r.voltage().compareTo(limits.minVoltage()) < 0) {
            flags.add(VOLTAGE_LOW);
        } else if (r.voltage().compareTo(limits.maxVoltage()) > 0) {
            flags.add(VOLTAGE_HIGH);
        }
        return flags;
    }
}
