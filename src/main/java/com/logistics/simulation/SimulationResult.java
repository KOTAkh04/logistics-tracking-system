package com.logistics.simulation;

/**
 * What the simulator <i>sent</i>. The report compares this with what the system <i>did</i>
 * (applied / rejected) to prove that no event was lost or double-counted.
 *
 * @param validEvents      legitimate events; every one of them must be applied
 * @param duplicateEvents  replays of an earlier event; every one must be rejected as DUPLICATE_EVENT
 * @param invalidEvents    events the state machine must refuse (e.g. DELIVERED straight after CREATED)
 * @param unknownEvents    events for shipments that were never registered
 */
public record SimulationResult(
        int shipments,
        int validEvents,
        int duplicateEvents,
        int invalidEvents,
        int unknownEvents,
        long elapsedMillis) {

    public int totalEvents() {
        return validEvents + duplicateEvents + invalidEvents + unknownEvents;
    }

    /** Events that the system is expected to reject. */
    public int expectedRejections() {
        return duplicateEvents + invalidEvents + unknownEvents;
    }
}
