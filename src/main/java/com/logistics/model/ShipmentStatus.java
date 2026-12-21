package com.logistics.model;

import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * The lifecycle states of a shipment, and the rules for which state may follow which.
 *
 * <p>This is a small <b>finite state machine</b>. Real scanners send events out of order,
 * twice, or for the wrong parcel, so the system must refuse transitions that make no sense
 * (for example DELIVERED right after CREATED). All of that logic lives here, in one place.
 *
 * <pre>
 * CREATED -> PICKED_UP -> IN_TRANSIT <-> AT_HUB -> OUT_FOR_DELIVERY -> DELIVERED
 *    |                      |   ^          |              |
 *    v                      v   |          v              v
 * CANCELLED              DELAYED -----------          FAILED_DELIVERY -> RETURNED
 *                                                          (retry: back to OUT_FOR_DELIVERY)
 * </pre>
 */
public enum ShipmentStatus {
    CREATED,
    PICKED_UP,
    IN_TRANSIT,
    AT_HUB,
    DELAYED,
    OUT_FOR_DELIVERY,
    DELIVERED,
    FAILED_DELIVERY,
    RETURNED,
    CANCELLED;

    private static final Map<ShipmentStatus, Set<ShipmentStatus>> NEXT = new EnumMap<>(ShipmentStatus.class);

    static {
        NEXT.put(CREATED, EnumSet.of(PICKED_UP, CANCELLED));
        NEXT.put(PICKED_UP, EnumSet.of(IN_TRANSIT));
        NEXT.put(IN_TRANSIT, EnumSet.of(AT_HUB, DELAYED, OUT_FOR_DELIVERY));
        NEXT.put(AT_HUB, EnumSet.of(IN_TRANSIT, DELAYED, OUT_FOR_DELIVERY));
        NEXT.put(DELAYED, EnumSet.of(IN_TRANSIT, AT_HUB));
        NEXT.put(OUT_FOR_DELIVERY, EnumSet.of(DELIVERED, FAILED_DELIVERY));
        NEXT.put(FAILED_DELIVERY, EnumSet.of(OUT_FOR_DELIVERY, RETURNED));
        NEXT.put(DELIVERED, EnumSet.noneOf(ShipmentStatus.class));
        NEXT.put(RETURNED, EnumSet.noneOf(ShipmentStatus.class));
        NEXT.put(CANCELLED, EnumSet.noneOf(ShipmentStatus.class));
    }

    /** True if a shipment in this state is allowed to move to {@code next}. */
    public boolean canTransitionTo(ShipmentStatus next) {
        return NEXT.get(this).contains(next);
    }

    /** The states this one may legally move to (read-only view). */
    public Set<ShipmentStatus> allowedNext() {
        return Collections.unmodifiableSet(NEXT.get(this));
    }

    /** Terminal states are final: nothing may happen to the shipment afterwards. */
    public boolean isTerminal() {
        return NEXT.get(this).isEmpty();
    }
}
