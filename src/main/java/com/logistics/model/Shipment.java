package com.logistics.model;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * A single package being tracked. This is the mutable, thread-safe "live" object.
 *
 * <p><b>Thread-safety, two layers.</b>
 * <ol>
 *   <li>The event bus sends every event of one shipment to the same worker thread, so in
 *       normal operation only one thread ever writes to a given shipment.</li>
 *   <li>As a safety net, every method that touches mutable state is {@code synchronized}.
 *       That makes the class correct even if somebody later changes the routing, and it lets
 *       the REST API and report generator read it safely from other threads.</li>
 * </ol>
 */
public final class Shipment {

    /** What happened when we tried to apply an event. */
    public enum Outcome { APPLIED, DUPLICATE, INVALID_TRANSITION }

    /** Result of {@link #apply}; {@code from} and {@code to} are filled in for every outcome. */
    public record ApplyResult(Outcome outcome, ShipmentStatus from, ShipmentStatus to) { }

    private final String id;
    private final String origin;
    private final String destination;
    private final Instant createdAt;

    // ---- mutable state, guarded by "this" ----
    private ShipmentStatus status;
    private String location;
    private Instant lastUpdated;
    private final List<StatusChange> history = new ArrayList<>();
    private final Set<String> seenEventIds = new HashSet<>();

    public Shipment(String id, String origin, String destination,
                    String registrationEventId, String location, Instant at) {
        this.id = Objects.requireNonNull(id);
        this.origin = Objects.requireNonNull(origin);
        this.destination = Objects.requireNonNull(destination);
        this.createdAt = Objects.requireNonNull(at);
        this.status = ShipmentStatus.CREATED;
        this.location = location;
        this.lastUpdated = at;
        this.history.add(new StatusChange(registrationEventId, null, ShipmentStatus.CREATED, location, at));
        this.seenEventIds.add(registrationEventId);
    }

    public String id() { return id; }
    public String origin() { return origin; }
    public String destination() { return destination; }

    public synchronized ShipmentStatus status() { return status; }

    public synchronized boolean hasProcessed(String eventId) {
        return seenEventIds.contains(eventId);
    }

    /**
     * Try to apply an event. The three checks and the update happen under one lock, so there
     * is no gap in which another thread could sneak in (no "check-then-act" race).
     *
     * <p>Idempotent: replaying an event that was already applied is reported as DUPLICATE and
     * changes nothing. Message brokers usually guarantee "at least once" delivery, so duplicates
     * are normal, not exceptional.
     */
    public synchronized ApplyResult apply(String eventId, ShipmentStatus to, String eventLocation, Instant at) {
        ShipmentStatus from = status;
        if (seenEventIds.contains(eventId)) {
            return new ApplyResult(Outcome.DUPLICATE, from, to);
        }
        if (!from.canTransitionTo(to)) {
            return new ApplyResult(Outcome.INVALID_TRANSITION, from, to);
        }
        status = to;
        location = eventLocation;
        lastUpdated = at;
        history.add(new StatusChange(eventId, from, to, eventLocation, at));
        seenEventIds.add(eventId);
        return new ApplyResult(Outcome.APPLIED, from, to);
    }

    public synchronized ShipmentSnapshot snapshot() {
        return new ShipmentSnapshot(id, origin, destination, status, location,
                createdAt, lastUpdated, List.copyOf(history));
    }
}
