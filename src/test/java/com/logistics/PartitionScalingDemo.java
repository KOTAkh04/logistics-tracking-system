package com.logistics;

import com.logistics.bus.EventBus;
import com.logistics.event.Event;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * When does partitioning (more worker threads) actually help?
 *
 * <p>Run this to see it for yourself. Each event costs {@code WORK_MILLIS} of simulated waiting
 * (think: a database call or an HTTP request). With one worker the events are handled one after
 * another; with N workers up to N are handled at the same time, while events with the same key
 * are still handled in order.
 *
 * <p>Our real handlers (an in-memory map update) take microseconds, so on the plain simulation
 * extra threads do <b>not</b> make it faster. Partitioning pays off once handlers do slow work.
 */
public final class PartitionScalingDemo {

    private static final int EVENTS = 4000;
    private static final int WORK_MILLIS = 1;

    private record DemoEvent(String partitionKey) implements Event {
        @Override public Instant timestamp() { return Instant.EPOCH; }
    }

    public static void main(String[] args) throws Exception {
        System.out.printf("%d events, each costing ~%d ms of simulated I/O%n%n", EVENTS, WORK_MILLIS);
        System.out.printf("%-12s %-14s %-16s %s%n", "partitions", "elapsed (ms)", "events/second", "speed-up vs 1");
        double baseline = 0;
        for (int partitions : new int[]{1, 2, 4, 8}) {
            double perSecond = measure(partitions);
            if (baseline == 0) baseline = perSecond;
            System.out.printf("%-12d %-14d %-16.0f %.1fx%n",
                    partitions, Math.round(EVENTS / perSecond * 1000), perSecond, perSecond / baseline);
        }
    }

    private static double measure(int partitions) throws Exception {
        try (EventBus bus = new EventBus("demo", partitions, 256)) {
            bus.subscribe(DemoEvent.class, e -> {
                try {
                    Thread.sleep(WORK_MILLIS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            });
            long start = System.nanoTime();
            ExecutorService producers = Executors.newFixedThreadPool(8);
            for (int p = 0; p < 8; p++) {
                int producer = p;
                producers.submit(() -> {
                    for (int i = 0; i < EVENTS / 8; i++) {
                        bus.publish(new DemoEvent("shipment-" + producer + "-" + i));   // many different keys
                    }
                });
            }
            producers.shutdown();
            producers.awaitTermination(2, TimeUnit.MINUTES);
            bus.awaitIdle(Duration.ofMinutes(2));
            double seconds = (System.nanoTime() - start) / 1e9;
            return EVENTS / seconds;
        }
    }

    private PartitionScalingDemo() { }
}
