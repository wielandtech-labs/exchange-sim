# Benchmarks

Measured on 2026-12-29 with the load tester in this repository. The load
generator and the exchange shared one 4-core virtual machine, so every figure
includes the cost of generating the load.

| | |
| --- | --- |
| CPU | 4 virtual cores, Intel Xeon at 2.10 GHz |
| Memory | 16 GB |
| OS | Linux 6.18 |
| Go | 1.27.5 |

## Results against the targets

| Metric | Target | Stretch | Measured | |
| --- | --- | --- | --- | --- |
| p99 matching latency, single symbol, 100K orders/s | < 10 µs | < 5 µs | under 10 µs on the matching goroutine (99.24% of requests); **69.6 µs** end to end | Met for matching alone, missed end to end |
| Throughput, single symbol | 100K/s | 500K/s | **425K/s** | Target met |
| Throughput, 10 symbols | 500K/s | 1M/s | **447K/s** | Missed |
| Max GC pause | < 1 ms | < 500 µs | **0.48 ms** in-process, **0.3 to 2.7 ms** in the server at 40K/s ([details](#pauses-in-the-server)) | Met in-process, in the server in 3 of 4 runs |
| Memory per 1M resting orders | < 500 MB | < 200 MB | **143 MB** | Stretch met |

Throughput counts every request, cancels included. The first four rows are
in-process runs except where the server is named.

## In-process engine

Requests go straight to the engine's Go API. The latency covers the symbol's
inbox, matching, the output channels and the goroutine switches between them.

| Run | Workers | Requests/s | p50 | p95 | p99 | p999 | max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 symbol at 100K/s | 8 | 100,020 | 13.5 µs | 38.8 µs | 69.6 µs | 411 µs | 4.4 ms |
| 1 symbol, unlimited | 256 | 424,796 | 502 µs | 734 µs | 1.05 ms | 1.94 ms | 4.6 ms |
| 10 symbols at 500K/s | 512 | 446,939 | 432 µs | 1.24 ms | 1.63 ms | 2.48 ms | 9.5 ms |

In the last two runs the machine is saturated, so their latencies are mostly
queueing. Latency also rises with the number of workers at the same rate: in a
shorter run at 100K/s, 64 workers saw a p50 of 43 µs, against 13.5 µs with 8.

The engine also times itself, without queueing. The share of requests that spent
at most this long on the matching goroutine:

| Run | 1 µs | 5 µs | 10 µs | 50 µs | 100 µs |
| --- | --- | --- | --- | --- | --- |
| 1 symbol at 100K/s | 20.56% | 96.77% | 99.24% | 99.96% | 99.99% |
| 1 symbol, unlimited | 45.05% | 96.79% | 99.11% | 99.97% | 99.99% |
| 10 symbols at 500K/s | 24.04% | 98.67% | 99.51% | 99.99% | 99.995% |

## Server over WebSocket

This is the full path: JSON, the loopback network, the order entry API, matching
and execution reports, with the server and the load tester as separate processes.
Three symbols, on a freshly started server for each run.

| Run | Workers | Requests/s | p50 | p95 | p99 | p999 | max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 20K/s | 16 | 20,030 | 187 µs | 482 µs | 781 µs | 2.99 ms | 6.9 ms |
| 40K/s | 64 | 39,993 | 329 µs | 1.32 ms | 2.57 ms | 5.79 ms | 14.9 ms |
| Unlimited | 64 | 54,425 | 1.07 ms | 2.30 ms | 3.68 ms | 6.45 ms | 22.0 ms |

The matching goroutine also has a longer tail here than in process. A Docker Compose
stack on a different 4-core VM (Intel Xeon at 2.60 GHz, Go 1.23.12), with 6 symbols and
only 5,000 requests/s, matched 96.9% of requests within 10 µs and 99.4% within 50 µs.

The ceiling on this machine is about 54K requests/s, an eighth of what the engine
reaches alone, so transport and serialization dominate rather than matching.

## Garbage collection

| Run | Pauses in 20 s | Total | Longest |
| --- | --- | --- | --- |
| In-process, 1 symbol at 100K/s | 8 | 2.00 ms | 0.37 ms |
| In-process, 1 symbol, unlimited | 5 | 1.37 ms | 0.48 ms |
| In-process, 10 symbols at 500K/s | 2 | 0.44 ms | 0.41 ms |
| WebSocket, 20K/s | 22 | 6.96 ms | 0.98 ms |
| WebSocket, 40K/s | 35 | 26.53 ms | 5.25 ms |
| WebSocket, unlimited | 46 | 33.70 ms | 5.32 ms |

The in-process figures cover the load generator too, since it shares the heap. The
WebSocket rows predate the changes described next.

### Pauses in the server

Measured on 2026-12-30 on a different 4-core VM (Intel Xeon at 2.10 GHz, Go 1.27.5),
shared with the load generator as before. The previous version and the current one
took turns, with a fresh server for each run:

| Load | Version | Runs | Collections per run | Longest pause in each run | p99 | Peak memory |
| --- | --- | --- | --- | --- | --- | --- |
| 40K/s, 20 s | Previous | 4 | 34 to 36 | 4.54, 1.49, 3.83, 4.59 ms | 1.59 to 2.52 ms | |
| 40K/s, 20 s | Current | 4 | 3 to 4 | 0.26, 0.98, 0.36, 2.70 ms | 0.97 to 1.25 ms | |
| Unlimited, 15 s | Previous | 2 | 39 to 43 | 1.88, 2.24 ms | 2.86 to 3.49 ms | 115 MB |
| Unlimited, 15 s | Current | 2 | 5 | 2.85, 0.79 ms | 2.83 to 2.91 ms | 215 to 239 MB |
| 20K/s, 12 s | Previous | 2 | 15 to 16 | 0.30, 0.40 ms | 593 to 644 µs | 92 MB |
| 20K/s, 12 s | Current | 2 | 1 | 0.22, 0.18 ms | 549 to 641 µs | 158 to 159 MB |

**Cause.** The collector does almost no work during a long pause. It is waiting for a
thread that has no CPU. A trace of the kernel scheduler showed two reasons:

- The virtual CPU of a thread it needs is not running at all. In one pause of 5.2 ms, a
  single CPU did nothing for 5.1 ms while the others were nearly idle. This comes from
  the VM: with no exchange running, four threads that only read the clock saw gaps of up
  to 6.4 ms.
- The thread is queued behind other threads of the server or the load generator, which
  compete for the same four cores.

**Fix.** The server cannot shorten such a wait, only run into it less often. It now
allocates about two thirds less under this load, and lets the heap grow to 5 times the live data
instead of 2 (`GOGC=400`), so it collects about a tenth as often. The cost is memory.

**What remains.** A pause can still exceed 1 ms if a collection coincides with a stall. On
this VM no setting can rule that out. It would take dedicated cores, with the load
generator on another machine, to tell how long the pauses are without this interference.

`sync.Pool` for orders pays off on the matching path. Per pair of orders that
trade with each other (`BenchmarkOrderPool`):

| Orders | Time | Allocated |
| --- | --- | --- |
| From the pool | 549 ns | 0 B, 0 allocations |
| Allocated each time | 762 ns | 277 B, 2 allocations |

## Order book operations

`go test -bench . -benchmem ./engine`, with nothing consuming the output events:

| Benchmark | Time | Allocated |
| --- | --- | --- |
| AddLimitOrder | 836 ns | 187 B |
| MatchLimitOrder | 896 ns | 20 B |
| CancelOrder | 821 ns | 16 B |
| Snapshot10 | 451 ns | 480 B |
| Snapshot50 | 1,659 ns | 2,560 B |
| MixedWorkload (60% limit, 20% market, 20% cancel) | 521 ns | 62 B |

The first three keep up to a million orders in the book, so they include cache
misses and the growth of the order index. The mixed workload keeps a small book.

### Cost of the metrics

`BenchmarkMetricsOverhead` runs the mixed workload directly on the book, and then
through the matcher's request handling, which times each request and updates the
Prometheus metrics. Measured on 2026-12-30 on a different 4-core VM (Intel Xeon at
2.30 GHz, Go 1.27.5), as the median of 8 runs that alternated between the two versions:

| Path | Time | Added |
| --- | --- | --- |
| Book alone | 293 ns | |
| Previous version, which updated Prometheus on every request | 447 ns | 154 ns (53%) |
| Now, with more requests waiting | 354 ns | 61 ns (21%) |
| Now, with an empty inbox | 426 ns | 133 ns (45%) |

With an empty inbox the matcher publishes its metrics after every request, once the
answer is out and nothing is waiting. With a backlog it publishes every 64 requests.
Most of the remaining 61 ns is reading the clock when a request finishes (27 ns) and
request handling that is not about metrics.

The end-to-end throughput did not change measurably: four alternating 4 s runs of each
version gave medians of 579K/s before and 584K/s after with 10 symbols, and 676K/s and
679K/s with one, while runs of the same version differed by up to 14%. This VM is
faster than the one behind the tables above, so compare these only with each other.

## Methodology

- **Order flow.** 60% limit orders, 20% market orders and 20% cancels, arriving
  as a Poisson process. Each symbol's mid price follows a random walk from 100.00,
  with a tick of 0.01. Limit prices run from 10 ticks on the passive side of the
  mid to 2 ticks on the aggressive side, which keeps the book's size roughly
  stable. Quantities are 1 to 100. Seeds are fixed, but the interleaving of
  workers is not, so runs differ slightly.
- **Closed loop.** Each worker sends a request, waits for the answer, then sends
  the next when it is due. A worker that is behind schedule sends immediately.
- **Latency** runs from just before the request is serialized to the receipt of
  the first response to it. For an order that is the `new` or `rejected` report,
  which the engine emits before any fills of that same order. The report therefore
  includes waiting for all earlier matching, but not the order's own fills.
- **Coordinated omission.** A worker stuck behind a slow answer does not send the
  requests that were due meanwhile, which would hide the slow period. Latencies
  are recorded in an HDR histogram that adds the missing samples, based on the
  expected time between one worker's requests. The load tester prints uncorrected
  figures as well. Runs with an unlimited rate have no schedule to correct for, so
  their latencies are uncorrected.
- **Time on the matching goroutine** comes from the engine's
  `exchange_matching_latency_nanoseconds` histogram. It only has the buckets shown
  above, so it gives shares rather than exact percentiles.
- **GC pauses** are those of the process that hosts the engine.
- Each run lasted 20 seconds, with nothing else running.

## Reproducing

```sh
go build -o bin/ ./cmd/exchange ./cmd/loadtest

# In-process engine
bin/loadtest -target engine -workers 8 -duration 20s
bin/loadtest -target engine -workers 256 -rate 0 -duration 20s
bin/loadtest -target engine -scenario multi-symbol -duration 20s

# Server over WebSocket; restart the server between runs, since orders stay in its books
LOG_LEVEL=warn bin/exchange &
bin/loadtest -rate 20000 -workers 16 -duration 20s
bin/loadtest -rate 40000 -duration 20s
bin/loadtest -rate 0 -duration 20s

# Order book operations, the order pool and memory per resting order
go test -run '^$' -bench . -benchmem ./engine
```

`bin/loadtest -h` lists all options. `-json report.json` also writes the report as JSON.

CI fails when the p99 of the mixed workload is more than 10% worse than on the
previous commit of `main`, both measured in the same job. To run that check here:
`scripts/bench-regression.sh origin/main`.
