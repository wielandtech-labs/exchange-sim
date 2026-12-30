# Design

This document records the main design decisions, the alternatives and what each choice
costs. The figures come from [BENCHMARKS.md](BENCHMARKS.md).

## The path of an order

1. The API parses the order, assigns its ID and stores it for status queries.
2. `Exchange` finds the symbol's `Matcher` and puts the order in its inbox, a buffered
   channel. If the inbox is full, the order is refused.
3. The matcher's goroutine takes requests from the inbox one at a time and applies them
   to its `OrderBook`.
4. The book emits trades, execution reports and price level (L2) updates to three
   buffered channels.
5. Forwarding goroutines merge the channels of all symbols into three streams. The API
   consumes the execution reports, and the feed hub consumes the trades and L2 updates.

## 1. One goroutine per symbol

**Decision.** Each symbol's book belongs to a single goroutine. Everything that touches
the book, including cancels and snapshots, goes through that goroutine's inbox.

**Why.** Matching is sequential by nature: the result of an order depends on every order
before it. A single owner gives that order for free, needs no mutex around the book, and
lets symbols run in parallel. The engine package is also easy to reason about, since the
book is ordinary single-threaded code.

**Alternatives.**

- *A mutex per book* would avoid a goroutine switch, and could be faster for a symbol
  with little traffic. Under contention, though, each submitter waits for the matching of
  others, and does so while holding up its own connection.
- *A lock-free ring buffer*, as in the LMAX Disruptor, would replace the channel. A Go
  channel has a short internal lock and parks idle receivers, and both cost time. A ring
  buffer with a spinning consumer avoids them, but occupies a whole core per symbol.

**Cost.** Handing requests between goroutines takes longer than matching them. At 100K
requests/s, 99.24%
of requests spend at most 10 µs being matched, while p99 with the queueing and switches is
69.6 µs. It also means that one symbol cannot use more than one core.

## 2. Fixed-point prices

**Decision.** Prices are `int64` values in units of 0.0001. The API accepts them as
decimal strings and parses them without going through a float.

**Why.** Equal prices must compare as equal, because they share a price level. With floats,
0.1 + 0.2 and 0.3 would be different levels. Average fill prices come from an exact
128-bit sum of price times quantity, and are only rounded at the end.

**Cost.** Four decimal places are fixed for all symbols, which is too coarse for some
crypto pairs.

## 3. A B-tree of levels with linked lists of orders

**Decision.** Each side of the book is a B-tree of price levels. Each level is a doubly
linked list whose links are fields of the orders themselves. A map finds orders by ID.

**Why.** The operations that matter are finding the best price, adding to the back of a
level, taking from its front, and canceling from anywhere. With this structure, a cancel
is a map lookup and an unlink, whatever the length of the queue. Only creating or removing
a level changes the tree, in O(log levels).

**Alternatives.** An array indexed by price tick is faster, since it needs no search. It
requires a bounded price range per symbol, though, and wastes memory when prices are
sparse. For real instruments with known limits, it would be the next thing to try.

**Cost.** Lists and maps scatter orders through memory. The benchmarks that keep up to a
million orders in the book take 0.8 to 0.9 µs per operation, against 0.5 µs for the mixed
workload with a small book.

## 4. Pooled orders

**Decision.** Orders come from a `sync.Pool`, and the book returns them once they are
filled, canceled or rejected.

**Why.** Orders are the main allocation in matching. For each pair of orders that trade
with each other:

| Orders | Time | Allocated |
| --- | --- | --- |
| From the pool | 549 ns | 0 B, 0 allocations |
| Allocated each time | 762 ns | 277 B, 2 allocations |

**Cost.** Ownership has to be strict. The book owns an order from the moment it is
submitted, and nothing else may hold a pointer to it afterwards. This is why the book
emits events as values that copy what they need.

The pool does not make garbage collection disappear. The engine alone stays under the 1 ms
target with a longest pause of 0.48 ms, but the full server also allocates for the messages
it reads and writes, and its pauses reached 5 ms. Those were spent waiting for threads that
had no CPU, so the remedy was to collect less often: read buffers are reused, execution
reports are encoded by hand, and the heap may grow to 5 times the live data. In four runs
at 40K requests/s, the longest pause was then 0.26 to 2.70 ms, with about twice the memory in
use at peak. [BENCHMARKS.md](BENCHMARKS.md#pauses-in-the-server) has the analysis.

## 5. Bounded queues everywhere

**Decision.** Every queue has a fixed size, and each has a rule for when it is full.

| Queue | When full |
| --- | --- |
| Matcher inbox | The request is refused, and the client gets a 503 |
| Engine outputs | Matching waits for the consumer (`OverflowBlock`), or the event is dropped and counted (`OverflowDrop`) |
| Client connection | The client is disconnected |

**Why.** An unbounded queue turns overload into growing latency and then into running out
of memory. With these rules, a slow client only affects itself. If the server as a whole
falls behind, the outputs fill up, then the inboxes, and new requests are refused.

The server uses `OverflowBlock`, because a lost execution report would leave a client with
a wrong view of its order. This is safe only because the two consumers never wait for a
client. `OverflowDrop` is there for programs that use the engine as a library and prefer
matching never to wait.

**Cost.** A disconnected market data client has to subscribe again and start from a new
snapshot.

## 6. Market data from a copy of the book

**Decision.** The feed hub keeps its own copy of each book, rebuilt from the L2 updates,
and sends subscribers snapshots of that copy.

**Why.** A subscriber needs a snapshot followed by exactly the updates after it. If the
snapshot came from the matcher, updates already on their way would overlap with it, and
the client would need sequence numbers to sort that out. The hub's copy sits at an exact
position in the stream it is sending. Subscribing also puts no load on the matcher.

**Cost.** Memory for a second copy of the price levels, though not of the orders.

## 7. JSON on the wire

**Decision.** All messages are JSON.

**Why.** It can be read in a browser or with `curl`, and every language supports it.

**Alternatives.** Exchanges use compact binary protocols, such as ITCH and OUCH at Nasdaq
or Simple Binary Encoding at CME, whose fixed layouts need almost no parsing. FIX in its
classic form is text of `tag=value` pairs, which must be scanned and converted much like
JSON. MessagePack would be a smaller step: more compact than JSON, but still
self-describing.

**Cost.** On the same machine, the engine handles 425K requests/s in process and the
server 54K over WebSocket. JSON is part of that gap, together with the network stack and
the load generator, and the project does not measure them separately. No alternative encoding has been benchmarked here.

## 8. How latency is measured

**Decision.** The load tester measures from the client's side, corrects for coordinated
omission, and reports percentiles from an HDR histogram. The engine's own histogram is
reported separately, as time on the matching goroutine.

**Why.**

- *Two figures.* Time on the matching goroutine shows how efficient the book is. Only the
  time from request to response shows what a client experiences, so the first is never
  presented as the second.
- *Coordinated omission.* A load generator that waits for each answer sends less while the
  system is slow, and so barely records its worst moments. Gil Tene gave the problem its
  name. Here, orders have scheduled arrival times, and the histogram adds the samples that
  a delayed worker should have sent.
- *Percentiles, not averages.* An average hides the tail. Prometheus histograms have a few
  fixed buckets, which is enough for dashboards, but percentiles between two buckets are
  interpolated. An HDR histogram keeps a fixed relative precision over the whole range.
- *Monotonic clock.* `time.Since` uses it, so clock adjustments do not distort results. It
  measures elapsed time rather than CPU time, and so includes any time the goroutine was
  not running, which clients experience too.

**Cost.** Client and server share four cores in these benchmarks, so the results include
the cost of generating the load.

## 9. What observability costs

**Decision.** The matcher times and counts every request in plain variables that only its
goroutine writes. It publishes them to atomics, which scrapes read, whenever its inbox is
empty and at least every 64 requests. Nothing on that path logs.

**Why.** Updating Prometheus counters, gauges and histograms directly takes about ten
atomic writes per request. Only one goroutine writes these values, so they do not need
that until something reads them. The inbox length and the runtime metrics are only read
when Prometheus scrapes them.

**Cost.** `BenchmarkMetricsOverhead` runs the mixed workload with and without the matcher's
instrumentation. Under load it adds 61 ns to a 293 ns operation, or 21%, against 154 ns
when every request updated Prometheus directly. An idle matcher adds 133 ns, but about half
of that comes after the request is answered. What is left is mostly the clock: the book
needs one reading per request anyway, and measuring the duration takes a second.

- *Staleness.* A scrape can miss up to 63 requests while the matcher is busy, or for as
  long as a full output channel blocks it. The inbox length is always current.
- *Consistency.* A scrape that overlaps a publish can mix values from before and after it.
  A histogram's count always matches its buckets, but its sum can be slightly off.
- *Sampling.* Timing one request in N would remove most of the clock cost too, at the price
  of missing rare slow requests.

## 10. One replica is one exchange

**Decision.** The books live in memory in one process. The Helm chart runs one replica,
leaves autoscaling off and replaces the old pod before starting a new one.

**Why.** Two pods with a book for the same symbol would be two markets whose orders never
meet. Adding replicas therefore does not scale an exchange.

**Alternatives.** To scale out, symbols would be split between pods, with a gateway that
routes by symbol. The engine already treats symbols independently, so only the routing
would move.

**Cost.** Upgrades interrupt trading, and a restart loses the books. A real exchange writes
every input to a log before matching it and replays that log to recover or to run a
standby. Because each matcher processes its inbox strictly in order, such a log would fit
in front of it.

## Left out

Authentication, persistence, risk checks and regulatory features are out of scope.
Self-trade prevention is a possible addition: orders would need an owner, which the engine
does not know about today.
