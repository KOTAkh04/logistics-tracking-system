package com.logistics;

import com.logistics.bus.EventBus;
import com.logistics.event.TrackingEvent;
import com.logistics.listener.AuditLogListener;
import com.logistics.listener.MetricsListener;
import com.logistics.listener.NotificationListener;
import com.logistics.repository.InMemoryShipmentRepository;
import com.logistics.repository.ShipmentRepository;
import com.logistics.service.TrackingService;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Wires every component together. Read this class first to see the whole architecture:
 *
 * <pre>
 *  producers (scanners, simulator, REST API)
 *        |  ingest(event)
 *        v
 *  [ INGEST BUS ]  N partitions, bounded queues, routed by shipmentId
 *        |
 *        v
 *  TrackingService --> ShipmentRepository   (the only writer of shipment state)
 *        |  publishes ShipmentStatusChanged / EventRejected
 *        v
 *  [ DOMAIN BUS ]  2 partitions
 *        |--> AuditLogListener        (log files)
 *        |--> MetricsListener         (counters)
 *        '--> NotificationListener    (SMS / alerts)
 * </pre>
 *
 * Events only flow one way (ingest -> domain, never back), so threads can never wait on each
 * other in a circle. That is what rules out deadlock between the two buses.
 */
public final class LogisticsSystem implements AutoCloseable {

    private static final int DOMAIN_PARTITIONS = 2;
    private static final int DOMAIN_QUEUE_CAPACITY = 4096;
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(60);

    private final ShipmentRepository repository = new InMemoryShipmentRepository();
    private final MetricsListener metrics = new MetricsListener();
    private final NotificationListener notifications;
    private final AuditLogListener auditLog;
    private final EventBus domainBus;
    private final EventBus ingestBus;

    public LogisticsSystem(Path outputDir, int partitions, int queueCapacity) throws IOException {
        Path logDir = outputDir.resolve("logs");
        // Open the files first: if that fails, we have not started any threads yet.
        this.auditLog = new AuditLogListener(logDir);
        this.notifications = new NotificationListener(logDir);

        this.domainBus = new EventBus("domain", DOMAIN_PARTITIONS, DOMAIN_QUEUE_CAPACITY);
        auditLog.subscribeTo(domainBus);
        metrics.subscribeTo(domainBus);
        notifications.subscribeTo(domainBus);

        TrackingService trackingService = new TrackingService(repository, domainBus);
        this.ingestBus = new EventBus("ingest", partitions, queueCapacity);
        ingestBus.subscribe(TrackingEvent.class, trackingService::handle);
    }

    /** Entry point for every incoming event. Blocks briefly if the system is overloaded. */
    public void ingest(TrackingEvent event) {
        ingestBus.publish(event);
    }

    /** Wait until everything published so far has been processed by both buses. */
    public void awaitIdle() throws InterruptedException {
        if (!ingestBus.awaitIdle(DRAIN_TIMEOUT) || !domainBus.awaitIdle(DRAIN_TIMEOUT)) {
            throw new IllegalStateException("Pipeline did not drain within " + DRAIN_TIMEOUT);
        }
    }

    public ShipmentRepository repository() { return repository; }

    public MetricsListener metrics() { return metrics; }

    public NotificationListener notifications() { return notifications; }

    public EventBus.Stats ingestStats() { return ingestBus.stats(); }

    public EventBus.Stats domainStats() { return domainBus.stats(); }

    /** Stop in pipeline order so nothing is lost: ingest first, then domain, then the files. */
    @Override
    public void close() {
        ingestBus.shutdown();
        domainBus.shutdown();
        auditLog.close();
        notifications.close();
    }
}
