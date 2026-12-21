package com.logistics.event;

import com.logistics.model.EventType;

import java.time.Instant;
import java.util.Objects;

/**
 * An incoming report about a shipment: "scanner X says shipment Y did Z at place P".
 * This is the <b>input</b> of the system (what producers publish).
 *
 * <p>{@code origin} and {@code destination} are only used by SHIPMENT_REGISTERED events.
 */
public record TrackingEvent(
        String eventId,
        String shipmentId,
        EventType type,
        String location,
        Instant timestamp,
        String origin,
        String destination) implements Event {

    public TrackingEvent {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(shipmentId, "shipmentId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(location, "location");
        Objects.requireNonNull(timestamp, "timestamp");
        if (type == EventType.SHIPMENT_REGISTERED && (origin == null || destination == null)) {
            throw new IllegalArgumentException("SHIPMENT_REGISTERED needs origin and destination");
        }
    }

    public static TrackingEvent registered(String eventId, String shipmentId, String origin,
                                           String destination, Instant timestamp) {
        return new TrackingEvent(eventId, shipmentId, EventType.SHIPMENT_REGISTERED, origin,
                timestamp, origin, destination);
    }

    public static TrackingEvent of(String eventId, String shipmentId, EventType type,
                                   String location, Instant timestamp) {
        return new TrackingEvent(eventId, shipmentId, type, location, timestamp, null, null);
    }

    @Override
    public String partitionKey() {
        return shipmentId;
    }
}
