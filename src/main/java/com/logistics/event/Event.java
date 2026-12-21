package com.logistics.event;

import java.time.Instant;

/**
 * Anything that can travel over the {@link com.logistics.bus.EventBus}.
 *
 * <p>{@link #partitionKey()} decides which worker thread handles the event. Events with the
 * same key always go to the same worker, in the order they were published. That is how we get
 * "all events of one shipment are processed in order" without locking every shipment.
 */
public interface Event {
    String partitionKey();

    Instant timestamp();
}
