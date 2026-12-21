package com.logistics.listener;

import com.logistics.bus.EventBus;
import com.logistics.event.EventRejected;
import com.logistics.event.ShipmentStatusChanged;
import com.logistics.util.LineWriter;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Subscriber that writes a permanent trail of what happened:
 * <ul>
 *   <li>{@code shipment-events.log}: every accepted status change (the audit trail)</li>
 *   <li>{@code rejected-events.log}: every refused event with the reason (diagnostics)</li>
 * </ul>
 * Timestamps are the <i>event</i> times (when the scan happened), not when we processed them.
 */
public final class AuditLogListener implements AutoCloseable {

    private final LineWriter eventsLog;
    private final LineWriter rejectedLog;

    public AuditLogListener(Path logDir) throws IOException {
        this.eventsLog = new LineWriter(logDir.resolve("shipment-events.log"));
        this.rejectedLog = new LineWriter(logDir.resolve("rejected-events.log"));
    }

    public void subscribeTo(EventBus domainBus) {
        domainBus.subscribe(ShipmentStatusChanged.class, this::onStatusChanged);
        domainBus.subscribe(EventRejected.class, this::onRejected);
    }

    private void onStatusChanged(ShipmentStatusChanged e) {
        String from = e.from() == null ? "NEW" : e.from().name();
        eventsLog.writeLine(String.format("%s | %s | %s -> %s | %s | evt=%s",
                e.timestamp(), e.shipmentId(), from, e.to(), e.location(), e.sourceEventId()));
    }

    private void onRejected(EventRejected e) {
        rejectedLog.writeLine(String.format("%s | %s | %s | type=%s | %s | evt=%s",
                e.timestamp(), e.shipmentId(), e.reason(), e.type(), e.detail(), e.sourceEventId()));
    }

    @Override
    public void close() {
        eventsLog.close();
        rejectedLog.close();
    }
}
