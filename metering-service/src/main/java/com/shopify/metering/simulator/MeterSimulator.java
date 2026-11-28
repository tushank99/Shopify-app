package com.shopify.metering.simulator;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publishes one day of 15-minute smart-meter readings to meter.readings for thousands of meters, with the
 * problems a real AMI head-end produces:
 * <ul>
 *   <li>duplicates (the same reading sent again later),</li>
 *   <li>late arrivals (withheld in phase "main", sent in phase "late", after the day has been billed),</li>
 *   <li>out-of-order delivery (arrival order is the timestamp plus up to +-45 minutes of jitter),</li>
 *   <li>bad records (truncated JSON, missing or non-numeric kwh, bad meter id, timestamp in the future),</li>
 *   <li>suspicious values (zero, negative, spike, voltage outside the normal band).</li>
 * </ul>
 * Everything is derived from --seed, so the ground truth printed at the end (what the ledger must contain once
 * both phases have run) is exact. Run it from the service image:
 * <pre>
 * java -cp /app/metering-service.jar -Dloader.main=com.shopify.metering.simulator.MeterSimulator \
 *      org.springframework.boot.loader.launch.PropertiesLauncher --brokers kafka:29092 --meters 3000 --phase main
 * </pre>
 * Tariff constants mirror application.yml (Asia/Kolkata, peak 18:00-22:00, 9.50 / 6.00 per kWh).
 */
public final class MeterSimulator {

    private static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final BigDecimal PEAK_RATE = new BigDecimal("9.50");
    private static final BigDecimal OFFPEAK_RATE = new BigDecimal("6.00");
    private static final BigDecimal SPIKE_KWH = new BigDecimal("6.000");
    private static final BigDecimal MIN_V = new BigDecimal("207.00");
    private static final BigDecimal MAX_V = new BigDecimal("253.00");
    private static final int INTERVAL_MINUTES = 15;

    private record Event(long order, int meter, int slot, boolean duplicate, int badType) {
    }

    private MeterSimulator() {
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> a = parse(argv);
        String brokers = a.getOrDefault("brokers", "localhost:9092");
        String topic = a.getOrDefault("topic", "meter.readings");
        int meters = Integer.parseInt(a.getOrDefault("meters", "3000"));
        String phase = a.getOrDefault("phase", "main"); // main | late
        long seed = Long.parseLong(a.getOrDefault("seed", "42"));
        double dupRate = Double.parseDouble(a.getOrDefault("dup-rate", "0.02"));
        double lateRate = Double.parseDouble(a.getOrDefault("late-rate", "0.03"));
        double badRate = Double.parseDouble(a.getOrDefault("bad-rate", "0.005"));
        double anomalyRate = Double.parseDouble(a.getOrDefault("anomaly-rate", "0.01"));
        int rate = Integer.parseInt(a.getOrDefault("rate", "0")); // messages per second, 0 = unlimited
        LocalDate date = a.containsKey("date")
                ? LocalDate.parse(a.get("date"))
                : ZonedDateTime.now(ZONE).toLocalDate().minusDays(1);
        if (!phase.equals("main") && !phase.equals("late")) {
            throw new IllegalArgumentException("--phase must be main or late");
        }

        Instant dayStart = date.atStartOfDay(ZONE).toInstant();
        int slots = 24 * 60 / INTERVAL_MINUTES;
        boolean late = phase.equals("late");

        // ---- plan: which readings exist, which are late, flagged, duplicated; plus the ground truth ----------
        List<Event> events = new ArrayList<>();
        Truth truth = new Truth();
        long totalReadings = 0;
        for (int m = 0; m < meters; m++) {
            for (int s = 0; s < slots; s++) {
                Reading r = reading(seed, m, s, anomalyRate);
                boolean isLate = new SplittableRandom(mix(seed, m, s, 1)).nextDouble() < lateRate;
                boolean dup = new SplittableRandom(mix(seed, m, s, 2)).nextDouble() < dupRate;
                totalReadings++;
                truth.add(m, s, r, isLate);
                if (isLate != late) {
                    continue; // belongs to the other phase
                }
                SplittableRandom jitter = new SplittableRandom(mix(seed, m, s, 3));
                long order = (long) s * INTERVAL_MINUTES * 60_000L + (long) ((jitter.nextDouble() * 2 - 1) * 45 * 60_000L);
                events.add(new Event(order, m, s, false, -1));
                if (dup) {
                    // a later copy of the same reading, up to 2 hours after the original
                    events.add(new Event(order + (long) (jitter.nextDouble() * 120 * 60_000L), m, s, true, -1));
                }
            }
        }
        long cleanEvents = events.size();
        int bad = late ? 0 : (int) Math.round(cleanEvents * badRate);
        SplittableRandom badRnd = new SplittableRandom(seed ^ 0x5DEECE66DL);
        long maxOrder = (long) slots * INTERVAL_MINUTES * 60_000L;
        for (int i = 0; i < bad; i++) {
            events.add(new Event((long) (badRnd.nextDouble() * maxOrder), badRnd.nextInt(meters), 0, false, i % 5));
        }
        events.sort((x, y) -> Long.compare(x.order(), y.order()));

        // ---- publish ---------------------------------------------------------------------------------------
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 131072);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        AtomicLong failed = new AtomicLong();
        long sent = 0;
        long duplicatesSent = 0;
        long start = System.nanoTime();
        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            for (Event e : events) {
                String meterId = meterId(e.meter());
                String json = e.badType() >= 0
                        ? badRecord(e.badType(), meterId, dayStart)
                        : json(meterId, dayStart.plusSeconds((long) e.slot() * INTERVAL_MINUTES * 60),
                        reading(seed, e.meter(), e.slot(), anomalyRate));
                producer.send(new ProducerRecord<>(topic, meterId, json), (md, ex) -> {
                    if (ex != null) {
                        failed.incrementAndGet();
                    }
                });
                sent++;
                if (e.duplicate()) {
                    duplicatesSent++;
                }
                if (rate > 0 && sent % rate == 0) {
                    long target = start + sent * 1_000_000_000L / rate;
                    long wait = target - System.nanoTime();
                    if (wait > 0) {
                        Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                    }
                }
            }
            producer.flush();
        }
        double seconds = (System.nanoTime() - start) / 1e9;

        System.out.printf(Locale.ROOT,
                "SIM_SUMMARY {\"phase\":\"%s\",\"date\":\"%s\",\"meters\":%d,\"sent\":%d,\"failedSends\":%d,"
                        + "\"duplicatesSent\":%d,\"badSent\":%d,\"publishSeconds\":%.3f,\"publishPerSecond\":%.0f,"
                        + "\"uniqueReadingsInDay\":%d,\"truth\":%s}%n",
                phase, date, meters, sent, failed.get(), duplicatesSent, bad, seconds,
                seconds > 0 ? sent / seconds : 0, totalReadings, truth.toJson());
    }

    // ---- deterministic data ------------------------------------------------------------------------------

    private record Reading(BigDecimal kwh, BigDecimal voltage, boolean billable) {
    }

    private static Reading reading(long seed, int m, int s, double anomalyRate) {
        SplittableRandom r = new SplittableRandom(mix(seed, m, s, 0));
        int hour = s * INTERVAL_MINUTES / 60;
        boolean peak = hour >= 18 && hour < 22;
        double base = 0.06 + (m % 7) * 0.03;
        double factor = peak ? 2.5 : (hour < 6 ? 0.5 : 1.0);
        double kwh = base * factor * (0.8 + 0.4 * r.nextDouble());
        double voltage = 230 + gaussian(r) * 3;

        if (r.nextDouble() < anomalyRate) {
            switch (r.nextInt(5)) {
                case 0 -> kwh = 0;
                case 1 -> kwh = -(0.1 + 0.4 * r.nextDouble());
                case 2 -> kwh = 8 + 7 * r.nextDouble();
                case 3 -> voltage = 180 + 25 * r.nextDouble();
                default -> voltage = 255 + 20 * r.nextDouble();
            }
        }
        BigDecimal k = BigDecimal.valueOf(kwh).setScale(3, RoundingMode.HALF_UP);
        BigDecimal v = BigDecimal.valueOf(voltage).setScale(2, RoundingMode.HALF_UP);
        boolean flagged = k.signum() <= 0 || k.compareTo(SPIKE_KWH) > 0
                || v.compareTo(MIN_V) < 0 || v.compareTo(MAX_V) > 0;
        return new Reading(k, v, !flagged);
    }

    private static String json(String meterId, Instant ts, Reading r) {
        return String.format(Locale.ROOT,
                "{\"meterId\":\"%s\",\"ts\":\"%s\",\"kwh\":%s,\"voltage\":%s,\"sentAt\":%d}",
                meterId, ts, r.kwh().toPlainString(), r.voltage().toPlainString(), System.currentTimeMillis());
    }

    private static String badRecord(int type, String meterId, Instant dayStart) {
        String ts = dayStart.plusSeconds(3600).toString();
        return switch (type) {
            case 0 -> "{\"meterId\":\"" + meterId + "\",\"ts\":\"" + ts + "\",\"kwh\":0.4";        // truncated JSON
            case 1 -> "{\"meterId\":\"" + meterId + "\",\"ts\":\"" + ts + "\",\"voltage\":230.1}";   // kwh missing
            case 2 -> "{\"meterId\":\"" + meterId + "\",\"ts\":\"" + ts + "\",\"kwh\":\"N/A\",\"voltage\":230.1}";
            case 3 -> "{\"meterId\":\"METER-" + meterId + "\",\"ts\":\"" + ts + "\",\"kwh\":0.4,\"voltage\":230.1}";
            default -> "{\"meterId\":\"" + meterId + "\",\"ts\":\"" + Instant.now().plusSeconds(86_400)
                    + "\",\"kwh\":0.4,\"voltage\":230.1}";                                           // future ts
        };
    }

    private static String meterId(int m) {
        return String.format(Locale.ROOT, "MTR-%06d", m + 1);
    }

    /** Exactly what the ledger must end up with for this day once the main and late phases have both run. */
    private static final class Truth {
        private final Map<Integer, BigDecimal[]> main = new TreeMap<>();   // meter -> {peak, offpeak} of on-time readings
        private final Map<Integer, BigDecimal[]> lateSums = new TreeMap<>();
        private long flagged;
        private long lateReadings;

        void add(int meter, int slot, Reading r, boolean late) {
            if (late) {
                lateReadings++;
            }
            if (!r.billable()) {
                flagged++;
                return;
            }
            int hour = slot * INTERVAL_MINUTES / 60;
            boolean peak = hour >= 18 && hour < 22;
            BigDecimal[] sums = (late ? lateSums : main).computeIfAbsent(meter,
                    k -> new BigDecimal[]{BigDecimal.ZERO, BigDecimal.ZERO});
            int i = peak ? 0 : 1;
            sums[i] = sums[i].add(r.kwh());
        }

        String toJson() {
            BigDecimal peak = BigDecimal.ZERO;
            BigDecimal off = BigDecimal.ZERO;
            BigDecimal amount = BigDecimal.ZERO;
            for (BigDecimal[] s : main.values()) {
                peak = peak.add(s[0]);
                off = off.add(s[1]);
                amount = amount.add(s[0].multiply(PEAK_RATE).add(s[1].multiply(OFFPEAK_RATE)).setScale(2, RoundingMode.HALF_UP));
            }
            for (BigDecimal[] s : lateSums.values()) {
                peak = peak.add(s[0]);
                off = off.add(s[1]);
                amount = amount.add(s[0].multiply(PEAK_RATE).add(s[1].multiply(OFFPEAK_RATE)).setScale(2, RoundingMode.HALF_UP));
            }
            // A meter whose late readings are all billable-free produces no adjustment.
            long adjustments = lateSums.entrySet().stream()
                    .filter(e -> e.getValue()[0].signum() != 0 || e.getValue()[1].signum() != 0).count();
            return String.format(Locale.ROOT,
                    "{\"bills\":%d,\"adjustments\":%d,\"totalKwh\":%s,\"peakKwh\":%s,\"offpeakKwh\":%s,"
                            + "\"amount\":%s,\"flaggedReadings\":%d,\"lateReadings\":%d}",
                    main.size(), adjustments, peak.add(off).toPlainString(), peak.toPlainString(),
                    off.toPlainString(), amount.toPlainString(), flagged, lateReadings);
        }
    }

    private static long mix(long seed, int m, int s, int salt) {
        long z = seed * 0x9E3779B97F4A7C15L + m * 0xBF58476D1CE4E5B9L + s * 0x94D049BB133111EBL + salt * 0xD6E8FEB86659FD93L;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static double gaussian(SplittableRandom r) {
        double u1 = Math.max(r.nextDouble(), 1e-12);
        return Math.sqrt(-2 * Math.log(u1)) * Math.cos(2 * Math.PI * r.nextDouble());
    }

    private static Map<String, String> parse(String[] argv) {
        Map<String, String> out = new HashMap<>();
        for (int i = 0; i < argv.length; i++) {
            if (argv[i].startsWith("--")) {
                String key = argv[i].substring(2);
                out.put(key, i + 1 < argv.length && !argv[i + 1].startsWith("--") ? argv[++i] : "true");
            }
        }
        return out;
    }
}
