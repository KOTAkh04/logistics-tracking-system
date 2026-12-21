package com.logistics.service;

import com.logistics.bus.EventBus;
import com.logistics.event.EventRejected;
import com.logistics.event.RejectionReason;
import com.logistics.event.ShipmentStatusChanged;
import com.logistics.event.TrackingEvent;
import com.logistics.model.EventType;
import com.logistics.model.Shipment;
import com.logistics.repository.ShipmentRepository;

import java.util.Optional;

/**
 * The only component that changes shipment state. It is a <b>consumer</b> on the ingest bus
 * and a <b>producer</b> on the domain bus:
 *
 * <pre>
 *   TrackingEvent --(ingest bus)--> TrackingService --(domain bus)--> ShipmentStatusChanged
 *                                                                  \-> EventRejected
 * </pre>
 *
 * It decides "accept or reject" and announces the outcome. It knows nothing about logging,
 * metrics or notifications; those are subscribers.
 */
public final class TrackingService {

    private final ShipmentRepository repository;
    private final EventBus domainBus;

    public TrackingService(ShipmentRepository repository, EventBus domainBus) {
        this.repository = repository;
        this.domainBus = domainBus;
    }

    public void handle(TrackingEvent event) {
        if (event.type() == EventType.SHIPMENT_REGISTERED) {
            register(event);
            return;
        }

        Optional<Shipment> found = repository.findById(event.shipmentId());
        if (found.isEmpty()) {
            reject(event, RejectionReason.UNKNOWN_SHIPMENT, "No shipment with id " + event.shipmentId());
            return;
        }

        Shipment.ApplyResult result = found.get().apply(
                event.eventId(), event.type().targetStatus(), event.location(), event.timestamp());

        switch (result.outcome()) {
            case APPLIED -> domainBus.publish(new ShipmentStatusChanged(
                    event.eventId(), event.shipmentId(), result.from(), result.to(),
                    event.location(), event.timestamp()));
            case DUPLICATE -> reject(event, RejectionReason.DUPLICATE_EVENT,
                    "Event " + event.eventId() + " was already processed");
            case INVALID_TRANSITION -> reject(event, RejectionReason.INVALID_TRANSITION,
                    result.from() + " -> " + result.to() + " is not allowed");
        }
    }

    private void register(TrackingEvent event) {
        Shipment shipment = new Shipment(event.shipmentId(), event.origin(), event.destination(),
                event.eventId(), event.location(), event.timestamp());

        if (repository.saveIfAbsent(shipment)) {
            domainBus.publish(new ShipmentStatusChanged(
                    event.eventId(), event.shipmentId(), null, shipment.status(),
                    event.location(), event.timestamp()));
            return;
        }

        Shipment existing = repository.findById(event.shipmentId()).orElseThrow();
        if (existing.hasProcessed(event.eventId())) {
            reject(event, RejectionReason.DUPLICATE_EVENT, "Registration " + event.eventId() + " was already processed");
        } else {
            reject(event, RejectionReason.ALREADY_REGISTERED, "Shipment " + event.shipmentId() + " already exists");
        }
    }

    private void reject(TrackingEvent event, RejectionReason reason, String detail) {
        domainBus.publish(new EventRejected(
                event.eventId(), event.shipmentId(), event.type(), reason, detail, event.timestamp()));
    }
}
