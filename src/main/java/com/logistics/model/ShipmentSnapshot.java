package com.logistics.model;

import java.time.Instant;
import java.util.List;

/**
 * An immutable, point-in-time copy of a {@link Shipment}.
 *
 * <p>Other threads (the REST API, the report generator) read snapshots instead of the live
 * mutable object, so they can never see a half-updated shipment and can never change one.
 */
public record ShipmentSnapshot(
        String id,
        String origin,
        String destination,
        ShipmentStatus status,
        String location,
        Instant createdAt,
        Instant lastUpdated,
        List<StatusChange> history) {
}
