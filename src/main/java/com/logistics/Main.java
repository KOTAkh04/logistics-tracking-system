package com.logistics;

import com.logistics.api.TrackingHttpServer;
import com.logistics.report.ReportGenerator;
import com.logistics.simulation.ShipmentSimulator;
import com.logistics.simulation.SimulationConfig;
import com.logistics.simulation.SimulationResult;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Command-line entry point.
 *
 * <pre>
 *   java -cp out com.logistics.Main                         # default run: 200 shipments
 *   java -cp out com.logistics.Main --shipments 1000 --producers 8 --partitions 8
 *   java -cp out com.logistics.Main --serve 8080 --delay-ms 50   # live run + REST API
 * </pre>
 */
public final class Main {

    private static final Set<String> KNOWN = Set.of(
            "shipments", "producers", "partitions", "queue", "seed", "noise", "delay-ms", "out", "serve");

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parse(args);
        SimulationConfig defaults = SimulationConfig.defaults();

        SimulationConfig config;
        Integer servePort = null;
        try {
            config = new SimulationConfig(
                    intOpt(opts, "shipments", defaults.shipments()),
                    intOpt(opts, "producers", defaults.producers()),
                    intOpt(opts, "partitions", defaults.partitions()),
                    intOpt(opts, "queue", defaults.queueCapacity()),
                    Long.parseLong(opts.getOrDefault("seed", String.valueOf(defaults.seed()))),
                    Double.parseDouble(opts.getOrDefault("noise", String.valueOf(defaults.noiseRate()))),
                    Long.parseLong(opts.getOrDefault("delay-ms", String.valueOf(defaults.delayMs()))),
                    Path.of(opts.getOrDefault("out", defaults.outputDir().toString())));
            if (opts.containsKey("serve")) servePort = Integer.parseInt(opts.get("serve"));
        } catch (IllegalArgumentException e) {
            System.err.println("Invalid option: " + e.getMessage());
            usage();
            System.exit(2);
            return;
        }

        System.out.printf("Starting simulation: %d shipments, %d producers, %d partitions, seed %d%n",
                config.shipments(), config.producers(), config.partitions(), config.seed());

        boolean reconciled;
        try (LogisticsSystem system = new LogisticsSystem(config.outputDir(), config.partitions(), config.queueCapacity())) {
            TrackingHttpServer api = null;
            if (servePort != null) {
                api = new TrackingHttpServer(system, servePort);
                api.start();
                System.out.println("REST API listening on http://127.0.0.1:" + api.port());
            }

            SimulationResult result = new ShipmentSimulator(system, config).run();
            ReportGenerator.Report report = ReportGenerator.generate(system, config, result);
            System.out.println();
            System.out.println(report.summary());

            if (api != null) {
                System.out.println("Simulation finished. The API is still running on port " + api.port() + ".");
                System.out.println("Try:  curl http://127.0.0.1:" + api.port() + "/shipments/SHP-00001");
                System.out.println("Press ENTER to stop.");
                new BufferedReader(new InputStreamReader(System.in)).readLine();
                api.stop();
            }
            reconciled = report.reconciled();
        }   // close() drains both buses and closes the log files

        if (!reconciled) {
            System.exit(1);   // let scripts and CI notice a failed reconciliation
        }
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> opts = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (a.equals("--help") || a.equals("-h")) {
                usage();
                System.exit(0);
            }
            if (!a.startsWith("--") || !KNOWN.contains(a.substring(2)) || i + 1 >= args.length) {
                System.err.println("Bad argument: " + a);
                usage();
                System.exit(2);
            }
            opts.put(a.substring(2), args[++i]);
        }
        return opts;
    }

    private static int intOpt(Map<String, String> opts, String key, int fallback) {
        return opts.containsKey(key) ? Integer.parseInt(opts.get(key)) : fallback;
    }

    private static void usage() {
        System.out.println("""
                Usage: java -cp out com.logistics.Main [options]

                  --shipments N    number of shipments to simulate        (default 200)
                  --producers N    concurrent producer threads            (default 4)
                  --partitions N   ingest bus worker threads / queues     (default 4)
                  --queue N        queue capacity per partition           (default 256)
                  --seed N         random seed, same seed = same scenario (default 42)
                  --noise X        0..1 share of bad events injected      (default 0.08)
                  --delay-ms N     pause between publish rounds           (default 0)
                  --out DIR        output folder for logs and reports     (default output)
                  --serve PORT     also start the REST API on this port, keep it up after the run
                """);
    }

    private Main() { }
}
