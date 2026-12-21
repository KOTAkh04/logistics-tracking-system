package com.logistics.simulation;

import java.nio.file.Path;

/**
 * Settings for one simulation run.
 *
 * @param shipments     how many shipments to simulate
 * @param producers     how many producer threads publish events at the same time
 * @param partitions    how many worker threads/queues the ingest bus has
 * @param queueCapacity max events waiting in each partition's queue (backpressure limit)
 * @param seed          random seed: the same seed always produces the same shipments and events
 * @param noiseRate     chance (0..1) that a valid event is followed by a bad one (duplicate or invalid)
 * @param delayMs       pause between rounds of publishing, to slow the run down for live demos (0 = full speed)
 * @param outputDir     where logs and reports are written
 */
public record SimulationConfig(
        int shipments,
        int producers,
        int partitions,
        int queueCapacity,
        long seed,
        double noiseRate,
        long delayMs,
        Path outputDir) {

    public SimulationConfig {
        if (shipments < 1) throw new IllegalArgumentException("shipments must be >= 1");
        if (producers < 1) throw new IllegalArgumentException("producers must be >= 1");
        if (partitions < 1) throw new IllegalArgumentException("partitions must be >= 1");
        if (queueCapacity < 1) throw new IllegalArgumentException("queue capacity must be >= 1");
        if (noiseRate < 0 || noiseRate > 1) throw new IllegalArgumentException("noise must be between 0 and 1");
        if (delayMs < 0) throw new IllegalArgumentException("delay-ms must be >= 0");
    }

    public static SimulationConfig defaults() {
        return new SimulationConfig(200, 4, 4, 256, 42L, 0.08, 0L, Path.of("output"));
    }
}
