# Event-Driven Logistics & Tracking System

[![CI](https://github.com/KOTAkh04/logistics-tracking-system/actions/workflows/ci.yml/badge.svg)](https://github.com/KOTAkh04/logistics-tracking-system/actions/workflows/ci.yml)

A Java 17 application that tracks packages through a delivery network using an **event-driven
architecture**. Scanners, depots and drivers publish events ("parcel scanned at Nagpur Hub");
a multi-threaded pipeline validates them against a shipment state machine, updates the shipment,
and announces what happened to independent subscribers (audit log, metrics, notifications).

It has **zero external dependencies** (plain JDK), a built-in simulator that drives hundreds or
thousands of concurrent shipments, a small REST API, and a test suite that checks the concurrency
guarantees.

> This is a single-JVM simulation: state lives in memory and the scanners are
> generated. See [Limitations](#limitations-and-next-steps) for what a production version would add.

---

## Architecture

```
  producers (simulator threads, REST API, scanners)
        |  ingest(TrackingEvent)
        v
  +-----------------------------+
  |  INGEST BUS                 |   N partitions, each = bounded queue + 1 worker thread
  |  partition = hash(shipmentId) % N                  (same shipment -> same thread -> in order)
  +--------------+--------------+
                 v
         TrackingService  ---->  ShipmentRepository (ConcurrentHashMap)
         validates the event against the state machine
                 |  publishes ShipmentStatusChanged / EventRejected
                 v
  +-----------------------------+
  |  DOMAIN BUS                 |   2 partitions
  +---+-------------+-----------+
      |             |           |
      v             v           v
  AuditLog       Metrics     Notification
  (log files)    (counters)  (SMS / ops alerts)
```

Shipment lifecycle (the state machine, `ShipmentStatus`):

```
CREATED -> PICKED_UP -> IN_TRANSIT <-> AT_HUB -> OUT_FOR_DELIVERY -> DELIVERED
   |                       |  ^          |               |
   v                       v  |          v               v
CANCELLED               DELAYED --------'          FAILED_DELIVERY -> RETURNED
                                                   (retry: back to OUT_FOR_DELIVERY)
```

### Key design decisions

| Decision | Why |
|---|---|
| **Events are facts, status is derived state** (`EventType` vs `ShipmentStatus`) | Scanners report what happened; the system decides whether that is a valid change. |
| **Partition by `shipmentId`** | All events of one shipment are handled by one thread, in publish order, with no per-shipment locking. Different shipments are processed in parallel. |
| **Bounded queues** | When consumers fall behind, producers block (backpressure) instead of the JVM running out of memory. |
| **State-machine validation** | Out-of-order or nonsensical events (`CREATED -> DELIVERED`) are rejected and logged, never applied. |
| **Idempotent processing** | Every event has an id; a replayed event is detected and ignored. Real brokers deliver "at least once", so duplicates are normal. |
| **Two buses, one direction** | Ingest -> domain only, never back. Threads can't wait on each other in a cycle, so no deadlock between the buses. |
| **Rejections are events too** | The diagnostics log and metrics subscribe to `EventRejected`; the service doesn't know they exist. |
| **Thread-safety in two layers** | Partitioning gives one writer per shipment; `Shipment` methods are also `synchronized` so other threads (REST, reports) can read safely and so correctness doesn't depend on routing alone. |
| **Immutable snapshots for readers** | `ShipmentSnapshot` is a copy; readers never see half-updated state and can't modify it. |
| **Graceful shutdown** | Stop accepting, drain queues, stop workers, close files, in pipeline order. No accepted event is lost. |
| **Fault isolation** | A handler that throws is recorded as a dead letter; the worker and the other handlers keep running. |

---

## Quick start

Needs a JDK 17 or newer (`java -version`). Nothing else.

**Linux / macOS**
```bash
./build.sh          # compile
./run.sh            # run the default simulation (200 shipments)
./test.sh           # run the test suite
```

**Windows**
```bat
build.bat
run.bat
test.bat
```

**Without the scripts**
```bash
javac --release 17 -d out $(find src -name '*.java')
java -cp out com.logistics.Main
java -cp out com.logistics.AllTests
```

### Options

```
--shipments N    number of shipments to simulate        (default 200)
--producers N    concurrent producer threads            (default 4)
--partitions N   ingest bus worker threads / queues     (default 4)
--queue N        queue capacity per partition           (default 256)
--seed N         random seed, same seed = same scenario (default 42)
--noise X        0..1 share of bad events injected      (default 0.08)
--delay-ms N     pause between publish rounds           (default 0)
--out DIR        output folder for logs and reports     (default output)
--serve PORT     also start the REST API, keep it up after the run
```

```bash
./run.sh --shipments 5000 --producers 8 --partitions 8
./run.sh --serve 8080 --delay-ms 100        # watch it live, query it while it runs
```

---

## What a run produces

```
output/
  logs/shipment-events.log     every accepted status change (audit trail)
  logs/rejected-events.log     every refused event + reason (diagnostics)
  logs/notifications.log       simulated customer SMS and ops alerts
  reports/run-summary.txt      the report below, also printed to the console
  reports/shipments.csv        one row per shipment (opens in Excel)
```

Excerpt of `run-summary.txt` for the default run:

```
RECONCILIATION (sent = applied + rejected)
  Events sent by simulator               1708
  Applied (valid status changes)         1559   (expected 1559)
  Rejected                               149   (expected 149)
  Result                                 OK - no events lost, none double-counted

REJECTIONS BY REASON
  UNKNOWN_SHIPMENT                       4
  DUPLICATE_EVENT                        75
  INVALID_TRANSITION                     61
  ALREADY_REGISTERED                     9

FINAL SHIPMENT STATUS
  DELIVERED 175   RETURNED 7   CANCELLED 18
```

**Reconciliation** is the self-check that matters: the simulator knows exactly how many valid,
duplicate, invalid and unknown-shipment events it sent, so the report can verify the system
applied every valid one and rejected every bad one. A lost update or a double-count would show up
as `MISMATCH` (and exit code 1).

Single shipment, from `shipment-events.log`:

```
2026-11-01T18:47:44Z | SHP-00007 | NEW -> CREATED               | Kolkata       | evt=SHP-00007-E01
2026-11-02T06:51:29Z | SHP-00007 | CREATED -> PICKED_UP         | Kolkata       | evt=SHP-00007-E02
2026-11-03T01:01:06Z | SHP-00007 | IN_TRANSIT -> AT_HUB         | Bengaluru Hub | evt=SHP-00007-E04
2026-11-04T18:14:21Z | SHP-00007 | IN_TRANSIT -> OUT_FOR_DELIVERY | Mumbai      | evt=SHP-00007-E08
2026-11-05T08:52:57Z | SHP-00007 | OUT_FOR_DELIVERY -> DELIVERED | Mumbai       | evt=SHP-00007-E09
```

Timestamps are *event time* (simulated clock), and lines for different shipments interleave
because they are written in processing order. Use `grep SHP-00007 logs/shipment-events.log`
to follow one parcel; within a shipment the order is always correct.

---

## REST API

Start with `./run.sh --serve 8080 --delay-ms 100`. Listens on localhost only.

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | liveness |
| GET | `/stats` | counters, rejection reasons, bus statistics |
| GET | `/shipments?status=DELIVERED&limit=20` | list / filter |
| GET | `/shipments/{id}` | full tracking history of one shipment |
| POST | `/events?shipmentId=..&type=..&location=..` | publish an event (optional `eventId`; `origin` and `destination` for `SHIPMENT_REGISTERED`) |

```bash
curl http://127.0.0.1:8080/shipments/SHP-00001

# register a new parcel, then scan it twice with the same eventId to see idempotency
curl -X POST "http://127.0.0.1:8080/events?shipmentId=DEMO-1&type=SHIPMENT_REGISTERED&origin=Hyderabad&destination=Pune&location=Hyderabad"
curl -X POST "http://127.0.0.1:8080/events?shipmentId=DEMO-1&type=PICKUP_SCANNED&location=Hyderabad&eventId=scan-1"
curl -X POST "http://127.0.0.1:8080/events?shipmentId=DEMO-1&type=PICKUP_SCANNED&location=Hyderabad&eventId=scan-1"
curl http://127.0.0.1:8080/shipments/DEMO-1       # one PICKED_UP entry, not two
```

`POST /events` answers **202 Accepted**, meaning "queued", not "applied". The outcome appears
in the shipment, the logs and `/stats` a moment later. That is the event-driven model.

---

## Testing

`./test.sh` runs 20 tests with no test framework (each `test("name", ...)` converts directly to a
JUnit 5 `@Test` method). GitHub Actions runs the suite and a 5,000-shipment simulation on every
push, on Linux, Windows and macOS with JDK 17 and 21. The ones that matter most:

| Test | What it proves |
|---|---|
| events with the same key are handled in publish order | partitioning preserves per-shipment ordering under 8 concurrent producers |
| same event sent 8 threads x 100 times is applied exactly once | idempotency holds under contention |
| bounded queues apply backpressure without losing events | tiny queues + slow handler: producers block, zero events dropped |
| shutdown drains everything already published | graceful shutdown loses nothing |
| a failing handler does not kill the worker | fault isolation + dead letters |
| 300 shipments, 8 producers: sent = applied + rejected | end-to-end reconciliation |
| same seed gives identical histories with 1, 2 and 8 threads | thread count never changes any shipment's outcome |

The suite was also checked against two deliberate bugs (duplicate detection disabled; events routed
to random partitions instead of by key). Each break made 3 tests fail, so the tests do detect the
bugs they are meant to detect.

---

## Measured results

Measured on a 2-core Linux machine (numbers vary with hardware):

| Run | Result |
|---|---|
| 200 shipments, 4 producers, 4 partitions | 1,708 events, 1,559 applied, 149 rejected, reconciled |
| 5,000 shipments, 8 producers, 8 partitions | 44,656 events, 41,278 applied, 3,378 rejected, reconciled, ~0.8 s |

**When do more threads help?** `PartitionScalingDemo` (run
`java -cp out com.logistics.PartitionScalingDemo`) gives each event ~1 ms of simulated I/O, like a
database call:

| partitions | events/sec | speed-up |
|---|---|---|
| 1 | 904 | 1.0x |
| 2 | 1,799 | 2.0x |
| 4 | 3,617 | 4.0x |
| 8 | 7,314 | 8.1x |

On the plain simulation, extra threads do **not** make it faster: one partition was as quick as, or
quicker than, eight (roughly 50,000 to 70,000 events/sec either way). The machine had only 2 CPU
cores, and each event is a few microseconds of in-memory work, so the run is CPU-bound and over in
under a second; more threads than cores just add context switching. Two other suspects were tested
(flushing the log file on every line, and the domain bus having only 2 workers) and neither explained
it. Partitioning pays off when handlers **wait**, such as on database or network calls: then threads
overlap the waiting, as the table above shows, and per-shipment order is still preserved.

With more cores the plain simulation will behave differently; the CI log of each run shows the
numbers for GitHub's runners.

---

## Project structure

```
src/main/java/com/logistics/
  Main.java                    command line entry point
  LogisticsSystem.java         wires everything together (read this first)
  model/                       ShipmentStatus (state machine), EventType, Shipment, snapshots
  event/                       Event, TrackingEvent (input), ShipmentStatusChanged, EventRejected
  bus/EventBus.java            partitioned multi-threaded pub/sub bus
  service/TrackingService.java accept-or-reject logic, the only writer of state
  repository/                  ShipmentRepository interface + in-memory implementation
  listener/                    AuditLog, Metrics, Notification subscribers
  simulation/                  ShipmentSimulator, config, result
  report/ReportGenerator.java  summary report, CSV, reconciliation
  api/TrackingHttpServer.java  REST API on the JDK's built-in HTTP server
  util/LineWriter.java         thread-safe line-by-line file writer
src/test/java/com/logistics/
  AllTests.java                the test suite
  PartitionScalingDemo.java    when do more threads help?
```

About 2,000 lines of main code and 600 lines of tests.

---

## Limitations and next steps

- **In-memory only.** Restarting loses all state. Next step: a `JdbcShipmentRepository` (SQLite or
  PostgreSQL) behind the existing `ShipmentRepository` interface.
- **Single JVM.** The bus is in-process. A distributed version would put Kafka or RabbitMQ in
  place of `EventBus`; the partition-by-key idea carries over directly (Kafka partitions work the same way).
- **Duplicate detection memory grows** with the number of events per shipment. Fine here; production
  would use a time-windowed or persisted dedup store.
- **No retries or persistent dead-letter queue.** Failed handlers are recorded in memory only.
- **No authentication** on the REST API (it is bound to localhost).
- **Simulated scanners.** There is no real hardware, GPS or external carrier integration.
- **Tests use a hand-rolled runner** because the build is dependency-free; migrate to Maven + JUnit 5.
