package com.logistics.report;

import com.logistics.LogisticsSystem;
import com.logistics.bus.EventBus;
import com.logistics.event.RejectionReason;
import com.logistics.model.ShipmentSnapshot;
import com.logistics.model.ShipmentStatus;
import com.logistics.model.StatusChange;
import com.logistics.simulation.SimulationConfig;
import com.logistics.simulation.SimulationResult;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Produces the end-of-run outputs:
 * <ul>
 *   <li>{@code reports/run-summary.txt}: human-readable report (also printed to the console)</li>
 *   <li>{@code reports/shipments.csv}: one row per shipment, opens in Excel</li>
 * </ul>
 * The most important section is the <b>reconciliation</b>: it checks that what was sent equals what
 * was applied plus what was rejected, and that the rejections are exactly the bad events we injected.
 * If a thread-safety bug lost or duplicated an event, this check would show it.
 */
public final class ReportGenerator {

    /** The generated report text and where the files were written. */
    public record Report(String summary, boolean reconciled, Path summaryFile, Path csvFile) { }

    private ReportGenerator() { }

    public static Report generate(LogisticsSystem system, SimulationConfig config, SimulationResult result)
            throws IOException {
        List<ShipmentSnapshot> snapshots = system.repository().snapshots();

        long applied = system.metrics().applied();
        long rejected = system.metrics().rejected();
        EventBus.Stats ingest = system.ingestStats();

        // Events that did not come from the simulator (e.g. typed in through the REST API).
        long external = ingest.published() - result.totalEvents();

        // Check 1 (always): nothing was lost or double-counted inside the pipeline.
        boolean everythingProcessed = ingest.processed() == ingest.published()
                && ingest.processed() == applied + rejected;
        // Check 2 (simulator-only runs): outcomes match exactly what the simulator injected.
        // With outside events mixed in, the expected numbers no longer apply, so skip it.
        boolean rejectionsMatch = external > 0
                || (result.validEvents() == applied && result.expectedRejections() == rejected);
        boolean reconciled = everythingProcessed && rejectionsMatch;

        String summary = buildSummary(system, config, result, snapshots, reconciled);

        Path reportDir = config.outputDir().resolve("reports");
        Files.createDirectories(reportDir);
        Path summaryFile = reportDir.resolve("run-summary.txt");
        Path csvFile = reportDir.resolve("shipments.csv");
        Files.writeString(summaryFile, summary, StandardCharsets.UTF_8);
        Files.writeString(csvFile, buildCsv(snapshots), StandardCharsets.UTF_8);
        return new Report(summary, reconciled, summaryFile, csvFile);
    }

    private static String buildSummary(LogisticsSystem system, SimulationConfig cfg, SimulationResult res,
                                       List<ShipmentSnapshot> snapshots, boolean reconciled) {
        StringBuilder sb = new StringBuilder();
        double seconds = Math.max(res.elapsedMillis(), 1) / 1000.0;
        long applied = system.metrics().applied();
        long rejected = system.metrics().rejected();

        sb.append("==============================================================\n");
        sb.append("  EVENT-DRIVEN LOGISTICS & TRACKING SYSTEM  -  RUN REPORT\n");
        sb.append("==============================================================\n\n");

        sb.append("CONFIGURATION\n");
        line(sb, "Shipments simulated", cfg.shipments());
        line(sb, "Producer threads", cfg.producers());
        line(sb, "Ingest partitions (worker threads)", cfg.partitions());
        line(sb, "Queue capacity per partition", cfg.queueCapacity());
        line(sb, "Random seed", cfg.seed());
        line(sb, "Noise rate", String.format(Locale.ROOT, "%.0f%%", cfg.noiseRate() * 100));

        sb.append("\nTHROUGHPUT\n");
        line(sb, "Events sent", res.totalEvents());
        line(sb, "Elapsed (ms)", res.elapsedMillis());
        line(sb, "Events per second", String.format(Locale.ROOT, "%,.0f", res.totalEvents() / seconds));

        long external = system.ingestStats().published() - res.totalEvents();
        sb.append("\nRECONCILIATION (sent = applied + rejected)\n");
        line(sb, "Events sent by simulator", res.totalEvents());
        if (external > 0) {
            line(sb, "Events injected from outside (API)", external);
            line(sb, "Applied (valid status changes)", applied);
            line(sb, "Rejected", rejected);
        } else {
            line(sb, "Applied (valid status changes)", applied + "   (expected " + res.validEvents() + ")");
            line(sb, "Rejected", rejected + "   (expected " + res.expectedRejections() + ")");
        }
        line(sb, "Result", reconciled ? "OK - no events lost, none double-counted" : "MISMATCH - investigate!");

        sb.append("\nREJECTIONS BY REASON\n");
        for (Map.Entry<RejectionReason, Long> e : system.metrics().rejectionCounts().entrySet()) {
            line(sb, e.getKey().name(), e.getValue());
        }

        Map<ShipmentStatus, Integer> finalStatus = new EnumMap<>(ShipmentStatus.class);
        for (ShipmentStatus s : ShipmentStatus.values()) finalStatus.put(s, 0);
        int delayedShipments = 0;
        int failedAttempts = 0;
        int deliveredCount = 0;
        double totalHours = 0, minHours = Double.MAX_VALUE, maxHours = 0;
        for (ShipmentSnapshot s : snapshots) {
            finalStatus.merge(s.status(), 1, Integer::sum);
            boolean delayed = false;
            for (StatusChange c : s.history()) {
                if (c.to() == ShipmentStatus.DELAYED) delayed = true;
                if (c.to() == ShipmentStatus.FAILED_DELIVERY) failedAttempts++;
            }
            if (delayed) delayedShipments++;
            if (s.status() == ShipmentStatus.DELIVERED) {
                double hours = Duration.between(s.createdAt(), s.lastUpdated()).toMinutes() / 60.0;
                deliveredCount++;
                totalHours += hours;
                minHours = Math.min(minHours, hours);
                maxHours = Math.max(maxHours, hours);
            }
        }

        sb.append("\nFINAL SHIPMENT STATUS\n");
        for (Map.Entry<ShipmentStatus, Integer> e : finalStatus.entrySet()) {
            if (e.getValue() > 0) line(sb, e.getKey().name(), e.getValue());
        }

        sb.append("\nDELIVERY ANALYTICS (simulated clock)\n");
        line(sb, "Shipments tracked", snapshots.size());
        line(sb, "Shipments delayed at least once", delayedShipments);
        line(sb, "Failed delivery attempts", failedAttempts);
        if (deliveredCount > 0) {
            line(sb, "Avg delivery time (hours)", String.format(Locale.ROOT, "%.1f", totalHours / deliveredCount));
            line(sb, "Fastest / slowest (hours)", String.format(Locale.ROOT, "%.1f / %.1f", minHours, maxHours));
        }
        line(sb, "Customer SMS sent (simulated)", system.notifications().customerMessages());
        line(sb, "Ops alerts raised (simulated)", system.notifications().opsAlerts());

        sb.append("\nEVENT BUS DIAGNOSTICS\n");
        busSection(sb, system.ingestStats());
        busSection(sb, system.domainStats());

        sb.append("\nOUTPUT FILES\n");
        sb.append("  ").append(cfg.outputDir().resolve("logs").resolve("shipment-events.log")).append('\n');
        sb.append("  ").append(cfg.outputDir().resolve("logs").resolve("rejected-events.log")).append('\n');
        sb.append("  ").append(cfg.outputDir().resolve("logs").resolve("notifications.log")).append('\n');
        sb.append("  ").append(cfg.outputDir().resolve("reports").resolve("shipments.csv")).append('\n');
        return sb.toString();
    }

    private static void busSection(StringBuilder sb, EventBus.Stats s) {
        sb.append("  [").append(s.name()).append(" bus]\n");
        sb.append(String.format(Locale.ROOT,
                "    published=%d processed=%d handler-failures=%d partitions=%d%n",
                s.published(), s.processed(), s.handlerFailures(), s.partitions()));
        sb.append(String.format(Locale.ROOT,
                "    queue wait: avg=%.1f us, max=%.1f us; deepest queue=%d%n",
                s.avgQueueWaitMicros(), s.maxQueueWaitMicros(), s.maxQueueDepth()));
        sb.append("    events per partition: ").append(s.processedPerPartition()).append('\n');
    }

    private static void line(StringBuilder sb, String label, Object value) {
        sb.append(String.format(Locale.ROOT, "  %-38s %s%n", label, value));
    }

    private static String buildCsv(List<ShipmentSnapshot> snapshots) {
        StringBuilder sb = new StringBuilder(
                "shipmentId,origin,destination,finalStatus,statusChanges,createdAt,lastUpdated,hoursInSystem,hadDelay\n");
        for (ShipmentSnapshot s : snapshots) {
            boolean delayed = s.history().stream().anyMatch(c -> c.to() == ShipmentStatus.DELAYED);
            double hours = Duration.between(s.createdAt(), s.lastUpdated()).toMinutes() / 60.0;
            sb.append(String.join(",",
                    s.id(), s.origin(), s.destination(), s.status().name(),
                    String.valueOf(s.history().size()), s.createdAt().toString(), s.lastUpdated().toString(),
                    String.format(Locale.ROOT, "%.1f", hours), String.valueOf(delayed)));
            sb.append('\n');
        }
        return sb.toString();
    }
}
