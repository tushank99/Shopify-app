package com.shopify.metering.billing;

import com.shopify.metering.config.MeteringProperties;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;

/**
 * Time-of-use tariff. All "hours" and "days" are in the tariff zone (Asia/Kolkata is UTC+5:30, so a local hour
 * starts at :30 past a UTC hour); bucketing in UTC would split peak windows across two buckets.
 */
@Component
public class TariffCalculator {

    private final ZoneId zone;
    private final int peakStart;
    private final int peakEnd;
    private final BigDecimal peakRate;
    private final BigDecimal offpeakRate;
    private final String currency;

    public TariffCalculator(MeteringProperties props) {
        MeteringProperties.Tariff t = props.tariff();
        this.zone = ZoneId.of(t.zone());
        this.peakStart = t.peakStartHour();
        this.peakEnd = t.peakEndHour();
        this.peakRate = t.peakRate();
        this.offpeakRate = t.offpeakRate();
        this.currency = t.currency();
    }

    public ZoneId zone() {
        return zone;
    }

    public String currency() {
        return currency;
    }

    /** Start of the tariff-zone hour that contains {@code ts}. */
    public Instant hourStart(Instant ts) {
        return ZonedDateTime.ofInstant(ts, zone).truncatedTo(ChronoUnit.HOURS).toInstant();
    }

    public boolean isPeak(Instant hourStart) {
        int hour = ZonedDateTime.ofInstant(hourStart, zone).getHour();
        return hour >= peakStart && hour < peakEnd;
    }

    public Instant periodStart(LocalDate day) {
        return day.atStartOfDay(zone).toInstant();
    }

    public Instant periodEnd(LocalDate day) {
        return day.plusDays(1).atStartOfDay(zone).toInstant();
    }

    public LocalDate today(Instant now) {
        return ZonedDateTime.ofInstant(now, zone).toLocalDate();
    }

    public BigDecimal amount(BigDecimal peakKwh, BigDecimal offpeakKwh) {
        return peakKwh.multiply(peakRate).add(offpeakKwh.multiply(offpeakRate)).setScale(2, RoundingMode.HALF_UP);
    }
}
