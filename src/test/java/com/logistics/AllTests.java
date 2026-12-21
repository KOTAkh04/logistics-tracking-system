package com.logistics;

import com.logistics.api.TrackingHttpServer;
import com.logistics.bus.EventBus;
import com.logistics.event.Event;
import com.logistics.event.RejectionReason;
import com.logistics.event.TrackingEvent;
import com.logistics.model.EventType;
import com.logistics.model.ShipmentSnapshot;
import com.logistics.model.ShipmentStatus;
import com.logistics.model.StatusChange;
import com.logistics.report.ReportGenerator;
import com.logistics.simulation.ShipmentSimulator;
import com.logistics.simulation.SimulationConfig;
import com.logistics.simulation.SimulationResult;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Self-contained test suite: no JUnit or other library needed, just run {@code main}.
 * Every test either passes silently or throws; the runner prints PASS/FAIL and sets the exit code.
 *
 * <p>If you later move to Maven, each {@code test("name", () -> ...)} block converts directly
 * into a JUnit 5 {@code @Test} method.
 */
public final class AllTests {

    private static final Instant T0 = Instant.parse("2026-11-01T06:00:00Z");
    private static int passed = 0;
    private static int failed = 0;

    private interface Body { void run() throws Exception; }

    private record TestEvent(String partitionKey, int seq) implements Event {
        @Override public Instant timestamp() { return T0; }
    }

    public static void main(String[] args) {
        System.out.println("State machine");
        test("terminal states have no outgoing transitions", AllTests::terminalStates);
        test("illegal jumps are refused (CREATED -> DELIVERED)", AllTests::illegalJumps);
        test("every event type maps to a distinct status", AllTests::eventTypeMapping);

        System.out.println("Event bus");
        test("events with the same key are handled in publish order", AllTests::busPreservesOrderPerKey);
        test("bounded queues apply backpressure without losing events", AllTests::busBackpressureNoLoss);
        test("a failing handler does not kill the worker", AllTests::busSurvivesHandlerFailure);
        test("shutdown drains everything already published", AllTests::busShutdownDrains);
        test("publishing after shutdown is refused", AllTests::busRefusesAfterShutdown);

        System.out.println("Tracking service");
        test("full happy-path lifecycle is recorded in order", AllTests::lifecycleHappyPath);
        test("duplicate event is ignored (idempotent)", AllTests::duplicateIsIgnored);
        test("invalid transition is rejected and state is unchanged", AllTests::invalidTransitionRejected);
        test("event for unknown shipment is rejected", AllTests::unknownShipmentRejected);
        test("registering the same shipment twice is rejected", AllTests::alreadyRegisteredRejected);
        test("terminal shipments accept nothing further", AllTests::terminalShipmentIsFinal);

        System.out.println("Concurrency");
        test("same event sent 8 threads x 100 times is applied exactly once", AllTests::concurrentDuplicates);
        test("300 shipments, 8 producers: sent = applied + rejected", AllTests::simulationReconciles);
        test("same seed gives identical histories with 1, 2 and 8 threads", AllTests::deterministicAcrossThreadCounts);

        System.out.println("Reports and API");
        test("run produces logs, CSV and a reconciled summary", AllTests::reportFilesCreated);
        test("report still reconciles when events are injected from outside", AllTests::reportWithExternalEvents);
        test("REST API: register, query, reject bad input", AllTests::httpApi);

        System.out.println();
        System.out.printf("%d passed, %d failed%n", passed, failed);
        System.exit(failed == 0 ? 0 : 1);
    }

    // ---------------------------------------------------------------------------------------
    // State machine
    // ---------------------------------------------------------------------------------------

    private static void terminalStates() {
        for (ShipmentStatus s : List.of(ShipmentStatus.DELIVERED, ShipmentStatus.RETURNED, ShipmentStatus.CANCELLED)) {
            check(s.isTerminal(), s + " should be terminal");
            for (ShipmentStatus other : ShipmentStatus.values()) {
                check(!s.canTransitionTo(other), s + " must not move to " + other);
            }
        }
        check(!ShipmentStatus.IN_TRANSIT.isTerminal(), "IN_TRANSIT is not terminal");
    }

    private static void illegalJumps() {
        check(!ShipmentStatus.CREATED.canTransitionTo(ShipmentStatus.DELIVERED), "CREATED -> DELIVERED");
        check(!ShipmentStatus.PICKED_UP.canTransitionTo(ShipmentStatus.AT_HUB), "PICKED_UP -> AT_HUB");
        check(!ShipmentStatus.DELAYED.canTransitionTo(ShipmentStatus.DELIVERED), "DELAYED -> DELIVERED");
        check(ShipmentStatus.OUT_FOR_DELIVERY.canTransitionTo(ShipmentStatus.DELIVERED), "OUT_FOR_DELIVERY -> DELIVERED");
        check(ShipmentStatus.FAILED_DELIVERY.canTransitionTo(ShipmentStatus.OUT_FOR_DELIVERY), "retry must be possible");
    }

    private static void eventTypeMapping() {
        long distinct = Stream.of(EventType.values()).map(EventType::targetStatus).distinct().count();
        eq((long) EventType.values().length, distinct, "each event type should lead to its own status");
    }

    // ---------------------------------------------------------------------------------------
    // Event bus
    // ---------------------------------------------------------------------------------------

    private static void busPreservesOrderPerKey() throws Exception {
        int keys = 8, perKey = 500;
        ConcurrentHashMap<String, Integer> lastSeen = new ConcurrentHashMap<>();
        AtomicBoolean outOfOrder = new AtomicBoolean();
        try (EventBus bus = new EventBus("order", 4, 32)) {
            bus.subscribe(TestEvent.class, e -> {
                Integer previous = lastSeen.put(e.partitionKey(), e.seq());
                if (previous != null && previous >= e.seq()) outOfOrder.set(true);
            });
            ExecutorService pool = Executors.newFixedThreadPool(keys);
            for (int k = 0; k < keys; k++) {
                String key = "key-" + k;
                pool.submit(() -> { for (int i = 0; i < perKey; i++) bus.publish(new TestEvent(key, i)); });
            }
            pool.shutdown();
            check(pool.awaitTermination(30, TimeUnit.SECONDS), "producers should finish");
            check(bus.awaitIdle(Duration.ofSeconds(30)), "bus should go idle");
            check(!outOfOrder.get(), "events of one key must never be reordered");
            eq((long) keys * perKey, bus.stats().processed(), "all events processed");
        }
    }

    private static void busBackpressureNoLoss() throws Exception {
        AtomicInteger handled = new AtomicInteger();
        try (EventBus bus = new EventBus("slow", 2, 2)) {     // tiny queues, slow handler
            bus.subscribe(TestEvent.class, e -> {
                try { Thread.sleep(1); } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                handled.incrementAndGet();
            });
            ExecutorService pool = Executors.newFixedThreadPool(4);
            for (int p = 0; p < 4; p++) {
                int producer = p;
                pool.submit(() -> { for (int i = 0; i < 100; i++) bus.publish(new TestEvent("k" + producer + "-" + i, i)); });
            }
            pool.shutdown();
            check(pool.awaitTermination(60, TimeUnit.SECONDS), "producers should finish despite full queues");
            check(bus.awaitIdle(Duration.ofSeconds(30)), "bus should go idle");
            eq(400, handled.get(), "no event may be dropped under backpressure");
            check(bus.stats().maxQueueDepth() <= 2, "queue depth must never exceed capacity");
        }
    }

    private static void busSurvivesHandlerFailure() throws Exception {
        AtomicInteger ok = new AtomicInteger();
        try (EventBus bus = new EventBus("faulty", 1, 16)) {
            bus.subscribe(TestEvent.class, e -> { if (e.seq() % 2 == 0) throw new IllegalStateException("boom"); });
            bus.subscribe(TestEvent.class, e -> ok.incrementAndGet());   // second handler must still run
            for (int i = 0; i < 100; i++) bus.publish(new TestEvent("k", i));
            check(bus.awaitIdle(Duration.ofSeconds(10)), "bus should go idle");
            EventBus.Stats stats = bus.stats();
            eq(100L, stats.processed(), "worker must keep going after exceptions");
            eq(50L, stats.handlerFailures(), "50 even events fail in the first handler");
            eq(100, ok.get(), "other handlers are unaffected by a failing one");
            eq(50, bus.deadLetters().size(), "failures are kept as dead letters");
        }
    }

    private static void busShutdownDrains() {
        AtomicInteger handled = new AtomicInteger();
        EventBus bus = new EventBus("drain", 2, 64);
        bus.subscribe(TestEvent.class, e -> {
            try { Thread.sleep(2); } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
            handled.incrementAndGet();
        });
        for (int i = 0; i < 100; i++) bus.publish(new TestEvent("k" + i, i));
        bus.shutdown();   // called while most events are still queued
        eq(100, handled.get(), "shutdown must finish queued work before returning");
    }

    private static void busRefusesAfterShutdown() {
        EventBus bus = new EventBus("closed", 1, 4);
        bus.shutdown();
        try {
            bus.publish(new TestEvent("k", 1));
            throw new AssertionError("publish after shutdown should throw");
        } catch (IllegalStateException expected) {
            // good
        }
        bus.shutdown();   // calling it twice is harmless
    }

    // ---------------------------------------------------------------------------------------
    // Tracking service
    // ---------------------------------------------------------------------------------------

    private static void lifecycleHappyPath() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 1, 16)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "Hyderabad", "Pune", T0));
            sys.ingest(ev("e2", "S1", EventType.PICKUP_SCANNED, "Hyderabad", 1));
            sys.ingest(ev("e3", "S1", EventType.DEPARTED_FACILITY, "Hyderabad", 2));
            sys.ingest(ev("e4", "S1", EventType.ARRIVED_AT_HUB, "Nagpur Hub", 3));
            sys.ingest(ev("e5", "S1", EventType.DEPARTED_FACILITY, "Nagpur Hub", 4));
            sys.ingest(ev("e6", "S1", EventType.OUT_FOR_DELIVERY_SCANNED, "Pune", 5));
            sys.ingest(ev("e7", "S1", EventType.DELIVERY_CONFIRMED, "Pune", 6));
            sys.awaitIdle();

            ShipmentSnapshot s = sys.repository().findById("S1").orElseThrow().snapshot();
            eq(ShipmentStatus.DELIVERED, s.status(), "final status");
            eq(7, s.history().size(), "one history entry per event");
            List<ShipmentStatus> path = s.history().stream().map(StatusChange::to).toList();
            eq(List.of(ShipmentStatus.CREATED, ShipmentStatus.PICKED_UP, ShipmentStatus.IN_TRANSIT,
                    ShipmentStatus.AT_HUB, ShipmentStatus.IN_TRANSIT, ShipmentStatus.OUT_FOR_DELIVERY,
                    ShipmentStatus.DELIVERED), path, "history order");
            eq(7L, sys.metrics().applied(), "applied count");
            eq(0L, sys.metrics().rejected(), "rejected count");
        }
    }

    private static void duplicateIsIgnored() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 1, 16)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "A", "B", T0));
            sys.ingest(ev("e2", "S1", EventType.PICKUP_SCANNED, "A", 1));
            sys.ingest(ev("e2", "S1", EventType.PICKUP_SCANNED, "A", 1));   // same eventId again
            sys.awaitIdle();
            eq(2, sys.repository().findById("S1").orElseThrow().snapshot().history().size(), "history unchanged");
            eq(1L, sys.metrics().rejectionCounts().get(RejectionReason.DUPLICATE_EVENT), "one duplicate rejection");
        }
    }

    private static void invalidTransitionRejected() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 1, 16)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "A", "B", T0));
            sys.ingest(ev("e2", "S1", EventType.DELIVERY_CONFIRMED, "B", 1));
            sys.awaitIdle();
            eq(ShipmentStatus.CREATED, sys.repository().findById("S1").orElseThrow().status(), "state must not change");
            eq(1L, sys.metrics().rejectionCounts().get(RejectionReason.INVALID_TRANSITION), "one invalid transition");
        }
    }

    private static void unknownShipmentRejected() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 2, 16)) {
            sys.ingest(ev("e1", "NOPE", EventType.PICKUP_SCANNED, "A", 1));
            sys.awaitIdle();
            eq(0, sys.repository().count(), "unknown shipments must not be created implicitly");
            eq(1L, sys.metrics().rejectionCounts().get(RejectionReason.UNKNOWN_SHIPMENT), "one unknown shipment");
        }
    }

    private static void alreadyRegisteredRejected() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 1, 16)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "A", "B", T0));
            sys.ingest(TrackingEvent.registered("e2", "S1", "C", "D", T0));   // different event, same shipment
            sys.awaitIdle();
            eq(1, sys.repository().count(), "still one shipment");
            eq("A", sys.repository().findById("S1").orElseThrow().origin(), "original data kept");
            eq(1L, sys.metrics().rejectionCounts().get(RejectionReason.ALREADY_REGISTERED), "one already-registered");
        }
    }

    private static void terminalShipmentIsFinal() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 1, 16)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "A", "B", T0));
            sys.ingest(ev("e2", "S1", EventType.SHIPMENT_CANCELLED, "A", 1));
            sys.ingest(ev("e3", "S1", EventType.PICKUP_SCANNED, "A", 2));
            sys.awaitIdle();
            eq(ShipmentStatus.CANCELLED, sys.repository().findById("S1").orElseThrow().status(), "stays cancelled");
            eq(1L, sys.metrics().rejectionCounts().get(RejectionReason.INVALID_TRANSITION), "pickup after cancel is rejected");
        }
    }

    // ---------------------------------------------------------------------------------------
    // Concurrency
    // ---------------------------------------------------------------------------------------

    private static void concurrentDuplicates() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 4, 64)) {
            sys.ingest(TrackingEvent.registered("e1", "S1", "A", "B", T0));
            sys.awaitIdle();

            int threads = 8, repeats = 100;
            CountDownLatch go = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            for (int t = 0; t < threads; t++) {
                pool.submit(() -> {
                    go.await();
                    for (int i = 0; i < repeats; i++) {
                        sys.ingest(ev("same-event", "S1", EventType.PICKUP_SCANNED, "A", 1));
                    }
                    return null;
                });
            }
            go.countDown();
            pool.shutdown();
            check(pool.awaitTermination(30, TimeUnit.SECONDS), "producers should finish");
            sys.awaitIdle();

            eq(2, sys.repository().findById("S1").orElseThrow().snapshot().history().size(),
                    "registration + exactly one pickup");
            eq((long) threads * repeats - 1, sys.metrics().rejectionCounts().get(RejectionReason.DUPLICATE_EVENT),
                    "every other copy is a duplicate");
        }
    }

    private static void simulationReconciles() throws Exception {
        try (TempDir dir = new TempDir()) {
            SimulationConfig cfg = new SimulationConfig(300, 8, 4, 64, 7L, 0.12, 0L, dir.path);
            try (LogisticsSystem sys = new LogisticsSystem(cfg.outputDir(), cfg.partitions(), cfg.queueCapacity())) {
                SimulationResult res = new ShipmentSimulator(sys, cfg).run();
                eq((long) res.totalEvents(), sys.ingestStats().processed(), "every sent event was processed");
                eq((long) res.validEvents(), sys.metrics().applied(), "every valid event was applied");
                eq((long) res.expectedRejections(), sys.metrics().rejected(), "rejections are exactly the injected bad events");
                eq(300, sys.repository().count(), "ghost ids must not create shipments");
                for (ShipmentSnapshot s : sys.repository().snapshots()) {
                    check(s.status().isTerminal(), s.id() + " should have finished its lifecycle, was " + s.status());
                }
                eq(0L, sys.ingestStats().handlerFailures() + sys.domainStats().handlerFailures(), "no handler failures");
            }
        }
    }

    /** The strongest concurrency check: thread count must not change any shipment's outcome. */
    private static void deterministicAcrossThreadCounts() throws Exception {
        Map<String, List<ShipmentStatus>> baseline = null;
        for (int threads : new int[]{1, 2, 8}) {
            try (TempDir dir = new TempDir()) {
                SimulationConfig cfg = new SimulationConfig(150, threads, threads, 32, 99L, 0.10, 0L, dir.path);
                try (LogisticsSystem sys = new LogisticsSystem(cfg.outputDir(), cfg.partitions(), cfg.queueCapacity())) {
                    new ShipmentSimulator(sys, cfg).run();
                    Map<String, List<ShipmentStatus>> histories = sys.repository().snapshots().stream()
                            .collect(Collectors.toMap(ShipmentSnapshot::id,
                                    s -> s.history().stream().map(StatusChange::to).toList()));
                    if (baseline == null) {
                        baseline = histories;
                    } else {
                        eq(baseline.size(), histories.size(), "shipment count with " + threads + " threads");
                        for (Map.Entry<String, List<ShipmentStatus>> e : baseline.entrySet()) {
                            eq(e.getValue(), histories.get(e.getKey()),
                                    e.getKey() + " history with " + threads + " threads differs from the 1-thread run");
                        }
                    }
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // Reports and API
    // ---------------------------------------------------------------------------------------

    private static void reportFilesCreated() throws Exception {
        try (TempDir dir = new TempDir()) {
            SimulationConfig cfg = new SimulationConfig(60, 3, 3, 32, 5L, 0.10, 0L, dir.path);
            try (LogisticsSystem sys = new LogisticsSystem(cfg.outputDir(), cfg.partitions(), cfg.queueCapacity())) {
                SimulationResult res = new ShipmentSimulator(sys, cfg).run();
                ReportGenerator.Report report = ReportGenerator.generate(sys, cfg, res);
                check(report.reconciled(), "report must reconcile");
                check(report.summary().contains("OK - no events lost"), "summary should say reconciliation is OK");
                check(Files.size(report.summaryFile()) > 0, "summary file written");
                eq(61, Files.readAllLines(report.csvFile()).size(), "CSV: header + 60 shipments");
            }
            // After close() the log files are complete: at least one line per shipment registration.
            check(sizeOfLines(dir.path.resolve("logs/shipment-events.log")) > 60, "audit log has the status changes");
            check(sizeOfLines(dir.path.resolve("logs/rejected-events.log")) > 0, "diagnostics log has the rejections");
            check(Files.exists(dir.path.resolve("logs/notifications.log")), "notifications log exists");
        }
    }

    private static void reportWithExternalEvents() throws Exception {
        try (TempDir dir = new TempDir()) {
            SimulationConfig cfg = new SimulationConfig(40, 2, 2, 32, 3L, 0.10, 0L, dir.path);
            try (LogisticsSystem sys = new LogisticsSystem(cfg.outputDir(), cfg.partitions(), cfg.queueCapacity())) {
                // Like someone calling POST /events while the simulation runs.
                sys.ingest(TrackingEvent.registered("ext-1", "EXT-1", "A", "B", T0));
                sys.ingest(ev("ext-2", "EXT-1", EventType.DELIVERY_CONFIRMED, "B", 1));   // invalid jump
                SimulationResult res = new ShipmentSimulator(sys, cfg).run();
                ReportGenerator.Report report = ReportGenerator.generate(sys, cfg, res);
                check(report.reconciled(), "outside events must not cause a false MISMATCH:\n" + report.summary());
                check(report.summary().contains("Events injected from outside"), "report should mention them");
                eq(41, sys.repository().count(), "40 simulated + 1 injected shipment");
            }
        }
    }

    private static void httpApi() throws Exception {
        try (TempDir dir = new TempDir(); LogisticsSystem sys = new LogisticsSystem(dir.path, 2, 16)) {
            TrackingHttpServer api = new TrackingHttpServer(sys, 0);
            api.start();
            try {
                HttpClient http = HttpClient.newHttpClient();
                String base = "http://127.0.0.1:" + api.port();

                eq(202, post(http, base + "/events?shipmentId=API-1&type=SHIPMENT_REGISTERED&origin=Hyderabad&destination=Pune&location=Hyderabad").statusCode(), "register accepted");
                sys.awaitIdle();
                eq(202, post(http, base + "/events?shipmentId=API-1&type=PICKUP_SCANNED&location=Hyderabad&eventId=fixed-1").statusCode(), "pickup accepted");
                sys.awaitIdle();

                HttpResponse<String> one = get(http, base + "/shipments/API-1");
                eq(200, one.statusCode(), "shipment found");
                check(one.body().contains("\"status\":\"PICKED_UP\""), "status reflects the event: " + one.body());
                check(one.body().contains("\"history\":["), "history included");

                eq(404, get(http, base + "/shipments/NOPE").statusCode(), "unknown shipment is 404");
                eq(400, post(http, base + "/events?shipmentId=API-1&type=NOT_A_TYPE").statusCode(), "bad type is 400");
                eq(400, post(http, base + "/events?type=PICKUP_SCANNED").statusCode(), "missing shipmentId is 400");
                eq(405, get(http, base + "/events").statusCode(), "GET on /events is 405");

                HttpResponse<String> list = get(http, base + "/shipments?status=PICKED_UP");
                check(list.body().contains("\"total\":1"), "list filter works: " + list.body());
                eq(400, get(http, base + "/shipments?status=FLYING").statusCode(), "bad status filter is 400");

                HttpResponse<String> stats = get(http, base + "/stats");
                check(stats.body().contains("\"shipmentsTracked\":1"), "stats: " + stats.body());
                eq(200, get(http, base + "/health").statusCode(), "health");
            } finally {
                api.stop();
            }
        }
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private static TrackingEvent ev(String id, String shipment, EventType type, String location, int hoursAfterStart) {
        return TrackingEvent.of(id, shipment, type, location, T0.plusSeconds(3600L * hoursAfterStart));
    }

    private static HttpResponse<String> get(HttpClient c, String url) throws Exception {
        return c.send(HttpRequest.newBuilder(URI.create(url)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> post(HttpClient c, String url) throws Exception {
        return c.send(HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static long sizeOfLines(Path file) throws IOException {
        try (Stream<String> lines = Files.lines(file)) {
            return lines.count();
        }
    }

    private static void test(String name, Body body) {
        try {
            body.run();
            passed++;
            System.out.println("  PASS  " + name);
        } catch (Throwable t) {
            failed++;
            System.out.println("  FAIL  " + name + "\n        -> " + t);
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void eq(Object expected, Object actual, String message) {
        if (!java.util.Objects.equals(expected, actual)) {
            throw new AssertionError(message + " (expected <" + expected + "> but was <" + actual + ">)");
        }
    }

    /** A temporary folder that deletes itself. */
    private static final class TempDir implements AutoCloseable {
        final Path path;

        TempDir() throws IOException {
            path = Files.createTempDirectory("logistics-test-");
        }

        @Override
        public void close() throws IOException {
            try (Stream<Path> walk = Files.walk(path)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }
}
