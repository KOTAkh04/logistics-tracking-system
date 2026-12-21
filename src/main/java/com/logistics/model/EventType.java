package com.logistics.model;

/**
 * Things that can be <i>reported</i> about a shipment (a scan at a depot, a driver app tap, ...).
 *
 * <p>An event is a fact about the past ("the parcel was scanned at the hub"). A
 * {@link ShipmentStatus} is the <i>state</i> we derive from those facts. Keeping the two
 * separate is the heart of event-driven design.
 */
public enum EventType {
    SHIPMENT_REGISTERED(ShipmentStatus.CREATED),
    PICKUP_SCANNED(ShipmentStatus.PICKED_UP),
    DEPARTED_FACILITY(ShipmentStatus.IN_TRANSIT),
    ARRIVED_AT_HUB(ShipmentStatus.AT_HUB),
    DELAY_REPORTED(ShipmentStatus.DELAYED),
    OUT_FOR_DELIVERY_SCANNED(ShipmentStatus.OUT_FOR_DELIVERY),
    DELIVERY_CONFIRMED(ShipmentStatus.DELIVERED),
    DELIVERY_ATTEMPT_FAILED(ShipmentStatus.FAILED_DELIVERY),
    RETURN_INITIATED(ShipmentStatus.RETURNED),
    SHIPMENT_CANCELLED(ShipmentStatus.CANCELLED);

    private final ShipmentStatus targetStatus;

    EventType(ShipmentStatus targetStatus) {
        this.targetStatus = targetStatus;
    }

    /** The status a shipment moves to if this event is accepted. */
    public ShipmentStatus targetStatus() {
        return targetStatus;
    }
}
