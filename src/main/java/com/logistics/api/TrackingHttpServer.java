package com.logistics.api;

import com.logistics.LogisticsSystem;
import com.logistics.bus.EventBus;
import com.logistics.model.EventType;
import com.logistics.event.TrackingEvent;
import com.logistics.model.Shipment;
import com.logistics.model.ShipmentSnapshot;
import com.logistics.model.ShipmentStatus;
import com.logistics.model.StatusChange;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * A small REST-style API built on the JDK's own {@code com.sun.net.httpserver} (no libraries).
 * It listens on localhost only.
 *
 * <pre>
 *   GET  /health
 *   GET  /stats
 *   GET  /shipments?status=DELIVERED&amp;limit=20
 *   GET  /shipments/{id}                      full tracking history of one shipment
 *   POST /events?shipmentId=..&amp;type=..&amp;location=..[&amp;eventId=..][&amp;origin=..&amp;destination=..]
 * </pre>
 *
 * POST /events does not change anything directly. It publishes a {@link TrackingEvent} to the
 * same ingest bus the simulator uses and answers 202 Accepted ("queued, will be processed").
 * That is the event-driven idea in one HTTP call.
 */
public final class TrackingHttpServer {

    private final LogisticsSystem system;
    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);

    public TrackingHttpServer(LogisticsSystem system, int port) throws IOException {
        this.system = system;
        this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        server.setExecutor(executor);
        server.createContext("/health", ex -> guarded(ex, () -> send(ex, 200, "{\"status\":\"UP\"}")));
        server.createContext("/stats", ex -> guarded(ex, () -> handleStats(ex)));
        server.createContext("/shipments", ex -> guarded(ex, () -> handleShipments(ex)));
        server.createContext("/events", ex -> guarded(ex, () -> handleEvents(ex)));
    }

    public void start() { server.start(); }

    /** The port actually in use (useful when constructed with port 0). */
    public int port() { return server.getAddress().getPort(); }

    public void stop() {
        server.stop(0);
        executor.shutdown();
    }

    // ---- handlers ---------------------------------------------------------------------------

    private void handleStats(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "GET")) return;
        StringBuilder sb = new StringBuilder("{");
        sb.append("\"shipmentsTracked\":").append(system.repository().count());
        sb.append(",\"eventsApplied\":").append(system.metrics().applied());
        sb.append(",\"eventsRejected\":").append(system.metrics().rejected());
        sb.append(",\"statusTransitions\":").append(mapJson(system.metrics().transitionCounts()));
        sb.append(",\"rejections\":").append(mapJson(system.metrics().rejectionCounts()));
        sb.append(",\"ingestBus\":").append(busJson(system.ingestStats()));
        sb.append(",\"domainBus\":").append(busJson(system.domainStats()));
        sb.append('}');
        send(ex, 200, sb.toString());
    }

    private void handleShipments(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "GET")) return;
        String rest = ex.getRequestURI().getPath().substring("/shipments".length());

        if (rest.isEmpty() || rest.equals("/")) {
            Map<String, String> q = query(ex.getRequestURI().getRawQuery());
            List<ShipmentSnapshot> list;
            if (q.containsKey("status")) {
                ShipmentStatus status;
                try {
                    status = ShipmentStatus.valueOf(q.get("status").toUpperCase(Locale.ROOT));
                } catch (IllegalArgumentException e) {
                    send(ex, 400, error("Unknown status. Valid: " + Arrays.toString(ShipmentStatus.values())));
                    return;
                }
                list = system.repository().snapshotsByStatus(status);
            } else {
                list = system.repository().snapshots();
            }
            int limit = 20;
            try {
                if (q.containsKey("limit")) limit = Math.max(1, Math.min(200, Integer.parseInt(q.get("limit"))));
            } catch (NumberFormatException e) {
                send(ex, 400, error("limit must be a number"));
                return;
            }
            String items = list.stream().limit(limit).map(TrackingHttpServer::summaryJson)
                    .collect(Collectors.joining(","));
            send(ex, 200, "{\"total\":" + list.size() + ",\"shown\":" + Math.min(limit, list.size())
                    + ",\"shipments\":[" + items + "]}");
            return;
        }

        String id = rest.substring(1);
        Shipment shipment = system.repository().findById(id).orElse(null);
        if (shipment == null) {
            send(ex, 404, error("No shipment with id " + id));
        } else {
            send(ex, 200, detailJson(shipment.snapshot()));
        }
    }

    private void handleEvents(HttpExchange ex) throws IOException {
        if (!requireMethod(ex, "POST")) return;
        ex.getRequestBody().readAllBytes();   // we only use the query string; drain the body
        Map<String, String> q = query(ex.getRequestURI().getRawQuery());

        String shipmentId = q.get("shipmentId");
        String typeText = q.get("type");
        if (shipmentId == null || typeText == null) {
            send(ex, 400, error("shipmentId and type are required"));
            return;
        }
        EventType type;
        try {
            type = EventType.valueOf(typeText.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            send(ex, 400, error("Unknown type. Valid: " + Arrays.toString(EventType.values())));
            return;
        }

        String location = q.getOrDefault("location", "API");
        String eventId = q.getOrDefault("eventId", UUID.randomUUID().toString());
        Instant now = Instant.now();
        TrackingEvent event;
        if (type == EventType.SHIPMENT_REGISTERED) {
            if (!q.containsKey("origin") || !q.containsKey("destination")) {
                send(ex, 400, error("SHIPMENT_REGISTERED needs origin and destination"));
                return;
            }
            event = TrackingEvent.registered(eventId, shipmentId, q.get("origin"), q.get("destination"), now);
        } else {
            event = TrackingEvent.of(eventId, shipmentId, type, location, now);
        }

        try {
            system.ingest(event);
        } catch (IllegalStateException e) {
            send(ex, 503, error("System is shutting down"));
            return;
        }
        send(ex, 202, "{\"accepted\":true,\"eventId\":" + str(eventId) + "}");
    }

    // ---- helpers ----------------------------------------------------------------------------

    private interface Body { void run() throws IOException; }

    /** Turn any unexpected exception into a 500 instead of dropping the connection. */
    private static void guarded(HttpExchange ex, Body body) throws IOException {
        try {
            body.run();
        } catch (RuntimeException e) {
            send(ex, 500, error("Internal error: " + e.getClass().getSimpleName()));
        } finally {
            ex.close();
        }
    }

    private static boolean requireMethod(HttpExchange ex, String method) throws IOException {
        if (method.equals(ex.getRequestMethod())) return true;
        send(ex, 405, error("Use " + method + " for this endpoint"));
        return false;
    }

    private static void send(HttpExchange ex, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> params = new HashMap<>();
        if (raw == null || raw.isEmpty()) return params;
        for (String pair : raw.split("&")) {
            int eq = pair.indexOf('=');
            String key = eq < 0 ? pair : pair.substring(0, eq);
            String value = eq < 0 ? "" : pair.substring(eq + 1);
            params.put(URLDecoder.decode(key, StandardCharsets.UTF_8), URLDecoder.decode(value, StandardCharsets.UTF_8));
        }
        return params;
    }

    // ---- tiny hand-written JSON (keeps the project dependency-free) --------------------------

    private static String str(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        return sb.append('"').toString();
    }

    private static String error(String message) {
        return "{\"error\":" + str(message) + "}";
    }

    private static String mapJson(Map<? extends Enum<?>, Long> map) {
        return map.entrySet().stream()
                .map(e -> str(e.getKey().name()) + ":" + e.getValue())
                .collect(Collectors.joining(",", "{", "}"));
    }

    private static String busJson(EventBus.Stats s) {
        return String.format(Locale.ROOT,
                "{\"partitions\":%d,\"published\":%d,\"processed\":%d,\"handlerFailures\":%d,"
                        + "\"avgQueueWaitMicros\":%.1f,\"maxQueueWaitMicros\":%.1f,\"maxQueueDepth\":%d,"
                        + "\"processedPerPartition\":%s}",
                s.partitions(), s.published(), s.processed(), s.handlerFailures(),
                s.avgQueueWaitMicros(), s.maxQueueWaitMicros(), s.maxQueueDepth(),
                s.processedPerPartition());
    }

    private static String summaryJson(ShipmentSnapshot s) {
        return "{\"id\":" + str(s.id()) + ",\"origin\":" + str(s.origin()) + ",\"destination\":" + str(s.destination())
                + ",\"status\":" + str(s.status().name()) + ",\"location\":" + str(s.location())
                + ",\"lastUpdated\":" + str(s.lastUpdated().toString()) + "}";
    }

    private static String detailJson(ShipmentSnapshot s) {
        String history = s.history().stream().map(TrackingHttpServer::changeJson)
                .collect(Collectors.joining(",", "[", "]"));
        return "{\"id\":" + str(s.id()) + ",\"origin\":" + str(s.origin()) + ",\"destination\":" + str(s.destination())
                + ",\"status\":" + str(s.status().name()) + ",\"location\":" + str(s.location())
                + ",\"createdAt\":" + str(s.createdAt().toString()) + ",\"lastUpdated\":" + str(s.lastUpdated().toString())
                + ",\"history\":" + history + "}";
    }

    private static String changeJson(StatusChange c) {
        return "{\"eventId\":" + str(c.eventId()) + ",\"from\":" + str(c.from() == null ? null : c.from().name())
                + ",\"to\":" + str(c.to().name()) + ",\"location\":" + str(c.location())
                + ",\"at\":" + str(c.occurredAt().toString()) + "}";
    }
}
