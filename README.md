# exchange-sim

A high-performance limit order book and matching engine in Go, with market data
streaming, full observability and Kubernetes deployment.

**p99 under 10 µs to match an order | 425K requests/s on one symbol | Prometheus and Grafana | Helm chart**

The 10 µs covers matching alone, with the engine running in process at 100K
requests/s. Including queueing and goroutine switches, p99 is 69.6 µs. See
[Performance](#performance).

```mermaid
flowchart LR
    entry["Order entry<br/>REST, WebSocket"]
    subgraph engine [Matching engine]
        router["Exchange<br/>routes by symbol"]
        m1["AAPL matcher<br/>one goroutine, one book"]
        m2["MSFT matcher<br/>one goroutine, one book"]
        m3["..."]
    end
    reports["Execution reports<br/>WebSocket"]
    hub["Feed hub<br/>fans out to subscribers"]
    feed["Market data<br/>WebSocket"]

    entry --> router
    router -- inbox --> m1 & m2 & m3
    m1 & m2 & m3 --> reports
    m1 & m2 & m3 -- "trades, L2" --> hub --> feed
```

Prometheus scrapes the engine and the API, and Grafana shows the results.

## Quick start

With Docker, this starts the exchange, Prometheus and Grafana:

```sh
docker compose up --build -d
docker compose exec exchange /loadtest -rate 5000 -duration 60s   # generate some trading
```

| | |
| --- | --- |
| Grafana, no login needed | <http://localhost:3000> |
| REST and WebSocket API | <http://localhost:8080/api/v1/symbols> |
| Prometheus | <http://localhost:9090> |

On Kubernetes:

```sh
helm install exchange-sim deploy/helm/exchange-sim
```

It requests 2 CPUs and 2 GiB of memory by default. See
[values.yaml](deploy/helm/exchange-sim/values.yaml) for the options, including the
labels that a Prometheus Operator may need to find it.

Without either, `go run ./cmd/exchange` needs only Go 1.23 or later.

## Performance

Measured on a shared 4-core VM (Intel Xeon at 2.10 GHz), with the load generator
running on the same four cores.

| Metric | Target | Measured | |
| --- | --- | --- | --- |
| p99 latency at 100K/s, matching alone | < 10 µs | **< 10 µs** (99.24% of requests) | Met |
| p99 latency at 100K/s, end to end in process | < 10 µs | **69.6 µs** | Missed |
| Throughput, 1 symbol | 100K/s | **425K/s** | Met |
| Throughput, 10 symbols | 500K/s | **447K/s** | Missed |
| Longest GC pause, engine in process | < 1 ms | **0.48 ms** | Met |
| Longest GC pause, server at 40K/s over WebSocket | < 1 ms | **0.3 to 2.7 ms** in four runs on another VM | Met in 3 of 4 |
| Memory for 1M resting orders | < 500 MB | **143 MB** | Met |

These rows drive the engine through its Go API, except where the server is named.
Over WebSocket, with JSON and the network stack included, the same machine peaks
at 54K requests/s, and p99 is 781 µs at 20K/s. Matching itself also has a longer tail
in the server than in process: under the light load of the quick start, on another VM,
96.9% of requests were matched within 10 µs.

[docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the full results, the methodology and
the commands to reproduce them.

## Architecture

- **One goroutine per symbol owns that symbol's book.** Requests reach it through a
  buffered channel, so matching takes no mutex and symbols never contend for a book.
- **Prices are `int64` with four decimal places.** Price comparisons are exact, and no
  floating point is involved in matching.
- **A B-tree of price levels, each a linked list of orders.** The best price is quick
  to find, matching is first in, first out at each price, and a cancel unlinks its
  order in O(1). Orders are recycled through a `sync.Pool`, which cuts the time to
  trade two orders by 28%.
- **Slow clients cannot stall matching.** Each connection has a bounded buffer and is
  disconnected when it overflows. If the engine itself falls behind, new requests are
  refused instead of queueing without limit.

[docs/DESIGN.md](docs/DESIGN.md) explains these choices, their alternatives and what
they cost.

## API

| | |
| --- | --- |
| `POST /api/v1/orders` | Submit a limit, market, IOC or FOK order |
| `GET /api/v1/orders/{orderID}` | Order status |
| `DELETE /api/v1/orders/{orderID}` | Cancel an order |
| `GET /api/v1/book/{symbol}` | Aggregated order book |
| `GET /api/v1/trades/{symbol}` | Last 100 trades |
| `GET /api/v1/symbols` | Tradable symbols |
| `WS /api/v1/ws/orders` | Order entry and execution reports |
| `WS /api/v1/ws/feed` | Order book and trade streams |
| `GET /health`, `/ready`, `/metrics` | Probes and Prometheus metrics |

```sh
curl -X POST localhost:8080/api/v1/orders \
  -d '{"symbol": "AAPL", "side": "buy", "type": "limit", "price": "150.25", "qty": 100}'
```

[docs/API.md](docs/API.md) describes the messages, errors, limits and configuration.

## Dashboards

Three Grafana dashboards cover engine performance, the state of the books, and the
API. This is the first one while the server handles 40,000 requests/s over WebSocket:

![Engine performance dashboard under load](docs/images/engine-performance.png)

On a cluster with the Prometheus Operator, the chart also installs
[alerts](deploy/helm/exchange-sim/templates/prometheusrule.yaml) for an exchange that
is down, stalled, overloaded or slow, for API errors, and for a crossed book.

## Development

```sh
go build ./...
go test -race ./...
golangci-lint run
```

CI runs these, compares the p99 of the matching benchmark with the previous commit on
`main`, and tests the image with Docker Compose and on a Kubernetes cluster.

| Directory | |
| --- | --- |
| `engine/` | Order book, matchers and the exchange that routes to them |
| `api/` | REST and WebSocket servers |
| `feed/` | Market data distribution |
| `loadtest/` | Order flow generator and latency reports |
| `cmd/` | The `exchange` server and the `loadtest` command |
| `deploy/` | Dockerfile, Helm chart, Prometheus and Grafana configuration |

## Scope

This is a simulator. It has no authentication, persistence, risk checks or
self-trade prevention, and restarting it empties the books.
