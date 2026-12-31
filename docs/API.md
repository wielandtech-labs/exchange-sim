# API

The server listens on port 8080. Bodies and messages are JSON.

- **Prices** are strings with up to four decimal places, such as `"150.25"`. Responses
  always have four.
- **Quantities** are integers from 1 to 1,000,000,000,000.
- **Timestamps** are UTC with microseconds.
- **There is no authentication.** Any client can see and cancel any order over REST.

## Orders

| Type | Behavior |
| --- | --- |
| `limit` | Trades at its price or better. Any remainder rests in the book. |
| `market` | Trades at any price. Any remainder is canceled. Rejected if the other side is empty. |
| `ioc` | Like `limit`, but any remainder is canceled. |
| `fok` | Fills completely at its price or better, or is rejected. |

An order's status is `new`, `partially_filled`, `filled`, `canceled` or `rejected`.

## REST

### `POST /api/v1/orders`

```json
{"symbol": "AAPL", "side": "buy", "type": "limit", "price": "150.25", "qty": 100}
```

`side` is `buy` or `sell`. `price` is ignored for market orders and required otherwise.
The response is `201 Created`:

```json
{"order_id": 1, "symbol": "AAPL", "side": "buy", "type": "limit", "price": "150.2500",
 "qty": 100, "status": "new", "timestamp": "2026-12-28T19:30:00.000000Z"}
```

This confirms that the order is queued. Matching happens afterwards, so the status here
is always `new`, even for an order that is then filled or rejected. Get the outcome from
the order's status, or enter orders over WebSocket.

### `GET /api/v1/orders/{orderID}`

Returns the fields above with the current status, plus `filled_qty` and, after the first
fill, `avg_fill_px`. The server remembers all live orders and about 100,000 finished ones.

### `DELETE /api/v1/orders/{orderID}`

Returns `200` once the order is canceled, or `404` if it does not exist or has already
finished.

```json
{"order_id": 1, "symbol": "AAPL", "status": "canceled"}
```

### `GET /api/v1/book/{symbol}?depth=10`

Returns the best price levels of each side, best first. `depth` is 1 to 1000, by default
10. `count` is the number of orders at that price.

```json
{"symbol": "AAPL",
 "bids": [{"price": "150.2500", "qty": 500, "count": 3}],
 "asks": [{"price": "150.2600", "qty": 300, "count": 2}],
 "timestamp": "2026-12-28T19:30:00.000000Z"}
```

### `GET /api/v1/trades/{symbol}`

Returns up to 100 trades, newest first. `aggressor` is the side of the incoming order.

```json
{"symbol": "AAPL",
 "trades": [{"trade_id": 7, "price": "150.2500", "qty": 50, "aggressor": "buy",
             "timestamp": "2026-12-28T19:30:00.000000Z"}]}
```

Trade IDs are unique within a symbol.

### `GET /api/v1/symbols`

```json
{"symbols": ["AAPL", "MSFT", "GOOG"]}
```

### Operations

`GET /health` is the liveness probe, `GET /ready` the readiness probe, and
`GET /metrics` serves Prometheus metrics. The metrics are also on port 8081.

## Order entry over WebSocket

Connect to `/api/v1/ws/orders` and send:

```json
{"action": "new_order", "symbol": "AAPL", "side": "buy", "type": "limit", "price": "150.25", "qty": 100}
{"action": "cancel", "order_id": 1}
```

The server sends an execution report for each change to an order entered on this
connection:

```json
{"type": "exec_report", "order_id": 1, "symbol": "AAPL", "side": "buy", "status": "filled",
 "filled_qty": 100, "avg_fill_px": "150.2500", "trade_id": 7, "timestamp": "2026-12-28T19:30:00.000000Z"}
```

- The first report for an order is `new` or `rejected`. Each fill then adds a report with
  a `trade_id`.
- `filled_qty` and `avg_fill_px` are totals for the order so far.
- Reports carry the server's order ID, not one chosen by the client.
- A connection can only cancel its own orders. They stay in the book when it closes, and
  can then be canceled over REST.

## Market data over WebSocket

Connect to `/api/v1/ws/feed` and choose channels, named `book.<symbol>` and
`trades.<symbol>`:

```json
{"action": "subscribe", "channels": ["book.AAPL", "trades.AAPL"]}
{"action": "unsubscribe", "channels": ["trades.AAPL"]}
```

A book channel starts with a snapshot of the whole book, followed by every later change:

```json
{"type": "book_snapshot", "symbol": "AAPL", "bids": [], "asks": [], "timestamp": "..."}
{"type": "book_update", "symbol": "AAPL", "side": "bid", "price": "150.2500", "qty": 300, "timestamp": "..."}
{"type": "trade", "symbol": "AAPL", "price": "150.2500", "qty": 50, "aggressor": "buy", "timestamp": "..."}
```

`qty` in an update is the new total at that price, and 0 removes the level. If any
channel in a request is unknown, none are subscribed.

## Errors

REST errors have this body. Over WebSocket the same object also has `"type": "error"`.

```json
{"error": "invalid_order", "message": "price required for limit orders"}
```

| Status | `error` | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Malformed JSON, or an unknown action or parameter value |
| 400 | `invalid_order` | A missing or invalid order field |
| 400 | `unknown_channel` | No such market data channel |
| 400 or 404 | `unknown_symbol` | 400 when submitting an order, 404 when the symbol is in the URL |
| 404 | `order_not_found` | The order does not exist or, for a cancel, has finished |
| 404 | `not_found` | No such endpoint |
| 405 | `method_not_allowed` | The endpoint does not support this method |
| 429 | `rate_limited` | Over the request limit |
| 503 | `overloaded` | The symbol's queue is full |
| 503 | `unavailable` | Starting or shutting down |

Responses with status 429 and 503 have a `Retry-After` header.

## Limits

- Each client IP may make 1000 requests per second to `/api/v1`, with bursts of 100.
  Clients behind one proxy share this limit. Opening a WebSocket counts as one request,
  and the messages on it are not limited.
- Request bodies and WebSocket messages may be up to 64 KiB.
- A WebSocket client that reads too slowly is disconnected with close code 1008. This
  happens when 256 market data messages or 4096 order messages are waiting for it.
- A WebSocket client must answer pings, as standard libraries do, or it is disconnected
  after 60 seconds of silence.
- Browsers can only open a WebSocket from a page on the same origin.

## Configuration

The server reads environment variables. An invalid value stops it at startup.

| Variable | Default | |
| --- | --- | --- |
| `EXCHANGE_SYMBOLS` | `AAPL,MSFT,GOOG` | Comma-separated symbols |
| `EXCHANGE_INBOX_SIZE` | `65536` | Requests that can wait per symbol |
| `EXCHANGE_OUTPUT_BUF_SIZE` | `16384` | Buffer of each engine output |
| `API_PORT` | `8080` | REST and WebSocket port |
| `METRICS_PORT` | `8081` | Prometheus metrics port |
| `RATE_LIMIT_RPS` | `1000` | Requests per second per client IP |
| `RATE_LIMIT_BURST` | `100` | Burst size per client IP |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error`. `debug` logs every order. |
| `LOG_FORMAT` | `json` | `json` or `text` |
| `GOGC` | `400` | Heap growth between garbage collections, in percent. Lower values save memory but pause more often. |
