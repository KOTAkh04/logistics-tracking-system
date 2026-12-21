package com.logistics.model;

import java.time.Instant;

/**
 * One entry in a shipment's history: "at {@code occurredAt}, at {@code location},
 * the shipment moved from {@code from} to {@code to} because of event {@code eventId}".
 * {@code from} is null for the very first entry (registration).
 */
public record StatusChange(String eventId, ShipmentStatus from, ShipmentStatus to, String location, Instant occurredAt) {
}
