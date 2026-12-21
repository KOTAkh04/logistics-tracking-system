package com.logistics.bus;

import com.logistics.event.Event;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * A small in-memory, multi-threaded publish/subscribe event bus (a mini "Kafka in one JVM").
 *
 * <h3>How it works</h3>
 * <ul>
 *   <li>The bus owns N <b>worker threads</b>, each with its own <b>bounded queue</b>
 *       (a "partition").</li>
 *   <li>{@link #publish} picks a partition from {@code hash(event.partitionKey()) % N}.
 *       Same key means same partition means same thread, so events with the same key are
 *       handled <b>in order</b> and without locks.</li>
 *   <li>Each worker takes events off its queue and calls every handler subscribed to that
 *       event's class.</li>
 *   <li><b>Backpressure:</b> queues are bounded. When a queue is full, {@code publish} blocks
 *       the producer instead of eating all memory.</li>
 *   <li><b>Fault isolation:</b> if a handler throws, the exception is caught and the event is
 *       recorded as a dead letter. The worker keeps running.</li>
 *   <li><b>Graceful shutdown:</b> {@link #shutdown()} refuses new events, lets the workers
 *       finish everything already queued, then stops them. No accepted event is lost.</li>
 * </ul>
 *
 * <p>Handlers are matched on the event's exact class (our events are final records).
 */
public final class EventBus implements AutoCloseable {

    /** An event plus the moment it entered the queue (used to measure queue waiting time). */
    private record Envelope(Event event, long enqueuedNanos) { }

    /** An event that a handler failed on, kept for diagnostics. */
    public record DeadLetter(Event event, String error) { }

    /** A read-only summary of the bus's counters. */
    public record Stats(
            String name,
            int partitions,
            long published,
            long processed,
            long handlerFailures,
            double avgQueueWaitMicros,
            double maxQueueWaitMicros,
            int maxQueueDepth,
            List<Long> processedPerPartition) { }

    private static final Envelope POISON = new Envelope(null, 0L);   // "stop now" marker
    private static final int MAX_DEAD_LETTERS = 1000;

    private final String name;
    private final Worker[] workers;
    private final Map<Class<? extends Event>, List<Consumer<Event>>> subscribers = new ConcurrentHashMap<>();

    // publish() holds the read lock, shutdown() takes the write lock: once shutdown has the
    // lock, no publisher is mid-flight, so no event can slip in behind the stop marker.
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private boolean accepting = true;   // guarded by 'lifecycle'

    private final LongAdder published = new LongAdder();
    private final LongAdder processed = new LongAdder();
    private final LongAdder handlerFailures = new LongAdder();
    private final LongAdder totalWaitNanos = new LongAdder();
    private final AtomicLong maxWaitNanos = new AtomicLong();
    private final AtomicInteger maxQueueDepth = new AtomicInteger();
    private final ConcurrentLinkedQueue<DeadLetter> deadLetters = new ConcurrentLinkedQueue<>();
    private final AtomicInteger deadLetterCount = new AtomicInteger();

    public EventBus(String name, int partitions, int queueCapacity) {
        if (partitions < 1) throw new IllegalArgumentException("partitions must be >= 1");
        if (queueCapacity < 1) throw new IllegalArgumentException("queueCapacity must be >= 1");
        this.name = name;
        this.workers = new Worker[partitions];
        for (int i = 0; i < partitions; i++) {
            workers[i] = new Worker(i, queueCapacity);
        }
        for (Worker w : workers) {
            w.thread.start();
        }
    }

    /** Register a handler for one event class. Safe to call at any time, from any thread. */
    public <T extends Event> void subscribe(Class<T> type, Consumer<? super T> handler) {
        subscribers.computeIfAbsent(type, k -> new CopyOnWriteArrayList<>())
                .add(event -> handler.accept(type.cast(event)));
    }

    /**
     * Hand an event to the bus. Returns as soon as the event is queued; the handlers run later
     * on a worker thread. Blocks while the target partition's queue is full (backpressure).
     *
     * @throws IllegalStateException if the bus has been shut down
     */
    public void publish(Event event) {
        Objects.requireNonNull(event, "event");
        Worker worker = workers[Math.floorMod(event.partitionKey().hashCode(), workers.length)];
        lifecycle.readLock().lock();
        try {
            if (!accepting) {
                throw new IllegalStateException("Event bus '" + name + "' is shut down");
            }
            published.increment();
            try {
                worker.queue.put(new Envelope(event, System.nanoTime()));
            } catch (InterruptedException e) {
                published.decrement();
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing to '" + name + "'", e);
            }
            maxQueueDepth.accumulateAndGet(worker.queue.size(), Math::max);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    /** Wait until every published event has been fully handled. Returns false on timeout. */
    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (processed.sum() < published.sum()) {
            if (System.nanoTime() > deadline) return false;
            Thread.sleep(1);
        }
        return true;
    }

    /** Stop accepting events, finish everything already queued, then stop the workers. */
    public void shutdown() {
        lifecycle.writeLock().lock();
        try {
            if (!accepting) return;   // already shut down
            accepting = false;
        } finally {
            lifecycle.writeLock().unlock();
        }
        try {
            for (Worker w : workers) {
                w.queue.put(POISON);
            }
            for (Worker w : workers) {
                w.thread.join(30_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    public Stats stats() {
        long done = processed.sum();
        List<Long> perPartition = new ArrayList<>();
        for (Worker w : workers) perPartition.add(w.processed.sum());
        return new Stats(
                name,
                workers.length,
                published.sum(),
                done,
                handlerFailures.sum(),
                done == 0 ? 0 : totalWaitNanos.sum() / 1000.0 / done,
                maxWaitNanos.get() / 1000.0,
                maxQueueDepth.get(),
                perPartition);
    }

    public List<DeadLetter> deadLetters() {
        return List.copyOf(deadLetters);
    }

    // ------------------------------------------------------------------------------------

    private void dispatch(Worker worker, Envelope env) {
        long waited = System.nanoTime() - env.enqueuedNanos();
        totalWaitNanos.add(waited);
        maxWaitNanos.accumulateAndGet(waited, Math::max);

        List<Consumer<Event>> handlers = subscribers.get(env.event().getClass());
        if (handlers != null) {
            for (Consumer<Event> handler : handlers) {
                try {
                    handler.accept(env.event());
                } catch (RuntimeException ex) {
                    // One bad handler must not kill the worker or stop the other handlers.
                    handlerFailures.increment();
                    if (deadLetterCount.incrementAndGet() <= MAX_DEAD_LETTERS) {
                        deadLetters.add(new DeadLetter(env.event(), ex.toString()));
                    }
                }
            }
        }
        worker.processed.increment();
        processed.increment();
    }

    /** One partition: a bounded queue plus the single thread that drains it. */
    private final class Worker {
        final BlockingQueue<Envelope> queue;
        final Thread thread;
        final LongAdder processed = new LongAdder();

        Worker(int index, int capacity) {
            this.queue = new ArrayBlockingQueue<>(capacity);
            this.thread = new Thread(this::loop, name + "-worker-" + index);
            this.thread.setDaemon(true);
        }

        private void loop() {
            try {
                while (true) {
                    Envelope env = queue.take();
                    if (env == POISON) return;
                    dispatch(this, env);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
