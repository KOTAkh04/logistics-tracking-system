package com.logistics.event;

import com.logistics.model.ShipmentStatus;

import java.time.Instant;

/**
 * A <b>domain event</b> published after a tracking event was accepted: "this shipment's status
 * really did change". Downstream subscribers (audit log, metrics, notifications) react to this.
 * They never talk to each other or to the tracking service, which is what "loosely coupled" means.
 */
public record ShipmentStatusChanged(
        String sourceEventId,
        String shipmentId,
        ShipmentStatus from,
        ShipmentStatus to,
        String location,
        Instant timestamp) implements Event {

    @Override
    public String partitionKey() {
        return shipmentId;
    }
}
