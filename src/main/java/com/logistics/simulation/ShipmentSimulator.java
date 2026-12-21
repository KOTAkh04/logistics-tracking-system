package com.logistics.simulation;

import com.logistics.LogisticsSystem;
import com.logistics.event.TrackingEvent;
import com.logistics.model.EventType;
import com.logistics.model.ShipmentStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.logistics.model.EventType.*;

/**
 * Plays the role of the outside world: scanners, drivers and depots sending events.
 *
 * <p><b>Step 1: build scripts.</b> For each shipment we decide in advance, from a seeded random
 * generator, the full list of events (register, pick up, hubs, maybe a delay, delivery or
 * return...) plus some deliberately bad events. Because every shipment has its own generator,
 * the scripts are identical on every run with the same seed, regardless of thread timing.
 *
 * <p><b>Step 2: replay them concurrently.</b> Several producer threads each own some of the
 * shipments and publish their events round-robin, so many shipments are "in flight" at once
 * and their events interleave. Events of one shipment always come from one thread, in order.
 */
public final class ShipmentSimulator {

    private static final String[] CITIES = {
            "Hyderabad", "Bengaluru", "Chennai", "Mumbai", "Delhi", "Pune",
            "Kolkata", "Ahmedabad", "Visakhapatnam", "Jaipur", "Lucknow", "Kochi"};
    private static final String[] HUBS = {
            "Nagpur Hub", "Vijayawada Hub", "Hyderabad Hub", "Bengaluru Hub", "Pune Hub", "Delhi Hub"};
    private static final Instant BASE_TIME = Instant.parse("2026-11-01T06:00:00Z");

    /** All events for one shipment (or one "ghost" id), in the order they must be sent. */
    private record Script(List<TrackingEvent> events, int valid, int duplicates, int invalid, int unknown) { }

    private final LogisticsSystem system;
    private final SimulationConfig config;

    public ShipmentSimulator(LogisticsSystem system, SimulationConfig config) {
        this.system = system;
        this.config = config;
    }

    public SimulationResult run() throws InterruptedException {
        List<Script> scripts = buildScripts();

        long start = System.nanoTime();
        ExecutorService producers = Executors.newFixedThreadPool(config.producers(), namedThreads("producer"));
        List<Future<?>> futures = new ArrayList<>();
        for (int p = 0; p < config.producers(); p++) {
            List<Script> mine = new ArrayList<>();
            for (int i = p; i < scripts.size(); i += config.producers()) {
                mine.add(scripts.get(i));
            }
            futures.add(producers.submit(() -> {
                publishRoundRobin(mine);
                return null;
            }));
        }

        try {
            for (Future<?> f : futures) {
                f.get();   // rethrows anything a producer thread threw
            }
        } catch (ExecutionException e) {
            throw new IllegalStateException("A producer thread failed", e.getCause());
        } finally {
            producers.shutdown();
        }

        system.awaitIdle();
        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;

        int valid = 0, dup = 0, invalid = 0, unknown = 0;
        for (Script s : scripts) {
            valid += s.valid();
            dup += s.duplicates();
            invalid += s.invalid();
            unknown += s.unknown();
        }
        return new SimulationResult(config.shipments(), valid, dup, invalid, unknown, elapsedMillis);
    }

    /** Publish one event from each of this producer's shipments, then the next round, and so on. */
    private void publishRoundRobin(List<Script> mine) {
        List<Iterator<TrackingEvent>> active = new ArrayList<>();
        for (Script s : mine) active.add(s.events().iterator());

        while (!active.isEmpty()) {
            for (Iterator<Iterator<TrackingEvent>> it = active.iterator(); it.hasNext(); ) {
                Iterator<TrackingEvent> events = it.next();
                system.ingest(events.next());
                if (!events.hasNext()) it.remove();   // this shipment's script is finished
            }
            if (config.delayMs() > 0) {
                try {
                    Thread.sleep(config.delayMs());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // Script generation
    // ---------------------------------------------------------------------------------------

    private List<Script> buildScripts() {
        List<Script> scripts = new ArrayList<>();
        for (int i = 0; i < config.shipments(); i++) {
            scripts.add(buildShipmentScript(i));
        }
        int ghosts = (int) Math.round(config.shipments() * config.noiseRate() * 0.25);
        for (int g = 0; g < ghosts; g++) {
            String id = String.format("GHOST-%04d", g + 1);
            TrackingEvent e = TrackingEvent.of(id + "-X01", id, ARRIVED_AT_HUB, "Nagpur Hub", BASE_TIME);
            scripts.add(new Script(List.of(e), 0, 0, 0, 1));
        }
        return scripts;
    }

    private Script buildShipmentScript(int index) {
        Random r = new Random(config.seed() * 1_000_003L + index);
        String id = String.format("SHP-%05d", index + 1);
        String origin = CITIES[r.nextInt(CITIES.length)];
        String destination;
        do {
            destination = CITIES[r.nextInt(CITIES.length)];
        } while (destination.equals(origin));

        ScriptBuilder b = new ScriptBuilder(id, origin, destination, r, config.noiseRate(),
                BASE_TIME.plusSeconds(r.nextInt(5 * 24 * 3600)));

        b.register();
        if (r.nextDouble() < 0.03) {                       // ~3% are cancelled before pickup
            b.add(SHIPMENT_CANCELLED, origin);
            return b.build();
        }
        b.add(PICKUP_SCANNED, origin);
        b.add(DEPARTED_FACILITY, origin);

        int hubs = 1 + r.nextInt(2);
        for (int h = 0; h < hubs; h++) {
            String hub = HUBS[r.nextInt(HUBS.length)];
            b.add(ARRIVED_AT_HUB, hub);
            if (r.nextDouble() < 0.15) {                   // ~15% get delayed at a hub
                b.add(DELAY_REPORTED, hub);
            }
            b.add(DEPARTED_FACILITY, hub);
        }

        b.add(OUT_FOR_DELIVERY_SCANNED, destination);
        if (r.nextDouble() < 0.85) {
            b.add(DELIVERY_CONFIRMED, destination);
        } else {
            b.add(DELIVERY_ATTEMPT_FAILED, destination);
            if (r.nextBoolean()) {                         // retry succeeds
                b.add(OUT_FOR_DELIVERY_SCANNED, destination);
                b.add(DELIVERY_CONFIRMED, destination);
            } else {                                       // give up, send back
                b.add(RETURN_INITIATED, destination);
            }
        }
        return b.build();
    }

    /**
     * Builds one shipment's event list while tracking the shipment's state, so that "bad" events
     * it injects are guaranteed to really be bad at the moment they will be processed.
     */
    private static final class ScriptBuilder {
        private final String id;
        private final String origin;
        private final String destination;
        private final Random random;
        private final double noise;
        private final List<TrackingEvent> events = new ArrayList<>();
        private final List<TrackingEvent> validSoFar = new ArrayList<>();
        private Instant time;
        private ShipmentStatus current;
        private int validCount, duplicateCount, invalidCount;

        ScriptBuilder(String id, String origin, String destination, Random random, double noise, Instant start) {
            this.id = id;
            this.origin = origin;
            this.destination = destination;
            this.random = random;
            this.noise = noise;
            this.time = start;
        }

        void register() {
            accept(TrackingEvent.registered(id + "-E01", id, origin, destination, time), ShipmentStatus.CREATED);
        }

        void add(EventType type, String location) {
            time = time.plusSeconds(3600L + random.nextInt(17 * 3600));   // 1 to 18 hours later
            String eventId = String.format("%s-E%02d", id, validSoFar.size() + 1);
            accept(TrackingEvent.of(eventId, id, type, location, time), type.targetStatus());
        }

        private void accept(TrackingEvent event, ShipmentStatus newStatus) {
            events.add(event);
            validSoFar.add(event);
            validCount++;
            current = newStatus;
            if (random.nextDouble() < noise) {
                injectNoise();
            }
        }

        private void injectNoise() {
            if (random.nextBoolean()) {
                // Duplicate: replay an earlier valid event (same eventId).
                events.add(validSoFar.get(random.nextInt(validSoFar.size())));
                duplicateCount++;
            } else {
                // Invalid: pick an event type the state machine will refuse from 'current'.
                List<EventType> bad = new ArrayList<>();
                for (EventType t : EventType.values()) {
                    if (!current.canTransitionTo(t.targetStatus())) bad.add(t);
                }
                EventType type = bad.get(random.nextInt(bad.size()));
                String eventId = String.format("%s-X%02d", id, invalidCount + 1);
                events.add(type == SHIPMENT_REGISTERED
                        ? TrackingEvent.registered(eventId, id, origin, destination, time)
                        : TrackingEvent.of(eventId, id, type, destination, time));
                invalidCount++;
            }
        }

        Script build() {
            return new Script(List.copyOf(events), validCount, duplicateCount, invalidCount, 0);
        }
    }

    private static java.util.concurrent.ThreadFactory namedThreads(String prefix) {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }
}
