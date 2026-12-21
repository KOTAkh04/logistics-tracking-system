package com.logistics.listener;

import com.logistics.bus.EventBus;
import com.logistics.event.ShipmentStatusChanged;
import com.logistics.util.LineWriter;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.LongAdder;

/**
 * Subscriber that "sends" customer SMS and operations alerts for the statuses people care about.
 * Nothing is really sent: messages are written to {@code notifications.log}. In a real system
 * this class would call an SMS/email provider, and nothing else in the project would change,
 * which is the payoff of the event-driven design.
 */
public final class NotificationListener implements AutoCloseable {

    private final LineWriter log;
    private final LongAdder customerMessages = new LongAdder();
    private final LongAdder opsAlerts = new LongAdder();

    public NotificationListener(Path logDir) throws IOException {
        this.log = new LineWriter(logDir.resolve("notifications.log"));
    }

    public void subscribeTo(EventBus domainBus) {
        domainBus.subscribe(ShipmentStatusChanged.class, this::onStatusChanged);
    }

    private void onStatusChanged(ShipmentStatusChanged e) {
        switch (e.to()) {
            case OUT_FOR_DELIVERY -> customer(e, "Your package is out for delivery in " + e.location() + ".");
            case DELIVERED -> customer(e, "Your package was delivered. Thank you!");
            case FAILED_DELIVERY -> customer(e, "We could not deliver your package. We will try again.");
            case DELAYED -> ops(e, "Shipment delayed at " + e.location() + ".");
            case RETURNED -> ops(e, "Shipment is being returned to sender from " + e.location() + ".");
            default -> { /* no notification for other statuses */ }
        }
    }

    private void customer(ShipmentStatusChanged e, String text) {
        customerMessages.increment();
        log.writeLine("[SMS]       " + e.shipmentId() + ": " + text);
    }

    private void ops(ShipmentStatusChanged e, String text) {
        opsAlerts.increment();
        log.writeLine("[OPS-ALERT] " + e.shipmentId() + ": " + text);
    }

    public long customerMessages() { return customerMessages.sum(); }

    public long opsAlerts() { return opsAlerts.sum(); }

    @Override
    public void close() {
        log.close();
    }
}
