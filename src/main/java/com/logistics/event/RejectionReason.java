package com.logistics.event;

/** Why an incoming tracking event was not applied. Each one shows up in diagnostics. */
public enum RejectionReason {
    /** The shipment id has never been registered. */
    UNKNOWN_SHIPMENT,
    /** This exact event (same eventId) was already processed. */
    DUPLICATE_EVENT,
    /** The state machine does not allow this move, e.g. CREATED -> DELIVERED. */
    INVALID_TRANSITION,
    /** A registration event for a shipment id that already exists. */
    ALREADY_REGISTERED
}
