package com.logistics.event;

import com.logistics.model.EventType;

import java.time.Instant;

/**
 * Domain event published when a tracking event is refused. Treating a rejection as an event
 * (instead of just throwing an exception) means the diagnostics log and metrics can subscribe
 * to it without the tracking service knowing they exist.
 */
public record EventRejected(
        String sourceEventId,
        String shipmentId,
        EventType type,
        RejectionReason reason,
        String detail,
        Instant timestamp) implements Event {

    @Override
    public String partitionKey() {
        return shipmentId;
    }
}
