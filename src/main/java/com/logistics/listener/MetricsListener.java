package com.logistics.listener;

import com.logistics.bus.EventBus;
import com.logistics.event.EventRejected;
import com.logistics.event.RejectionReason;
import com.logistics.event.ShipmentStatusChanged;
import com.logistics.model.ShipmentStatus;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * Subscriber that only counts things. {@link LongAdder} is a counter built for many threads
 * incrementing at once (faster than AtomicLong under contention). The maps are filled once in the
 * constructor and never resized, so reading them from other threads is safe.
 */
public final class MetricsListener {

    private final Map<ShipmentStatus, LongAdder> transitionsInto = new EnumMap<>(ShipmentStatus.class);
    private final Map<RejectionReason, LongAdder> rejections = new EnumMap<>(RejectionReason.class);
    private final LongAdder applied = new LongAdder();
    private final LongAdder rejected = new LongAdder();

    public MetricsListener() {
        for (ShipmentStatus s : ShipmentStatus.values()) transitionsInto.put(s, new LongAdder());
        for (RejectionReason r : RejectionReason.values()) rejections.put(r, new LongAdder());
    }

    public void subscribeTo(EventBus domainBus) {
        domainBus.subscribe(ShipmentStatusChanged.class, e -> {
            applied.increment();
            transitionsInto.get(e.to()).increment();
        });
        domainBus.subscribe(EventRejected.class, e -> {
            rejected.increment();
            rejections.get(e.reason()).increment();
        });
    }

    public long applied() { return applied.sum(); }

    public long rejected() { return rejected.sum(); }

    /** How many times shipments have entered each status (not "how many are in it now"). */
    public Map<ShipmentStatus, Long> transitionCounts() {
        Map<ShipmentStatus, Long> copy = new EnumMap<>(ShipmentStatus.class);
        transitionsInto.forEach((k, v) -> copy.put(k, v.sum()));
        return copy;
    }

    public Map<RejectionReason, Long> rejectionCounts() {
        Map<RejectionReason, Long> copy = new EnumMap<>(RejectionReason.class);
        rejections.forEach((k, v) -> copy.put(k, v.sum()));
        return copy;
    }
}
