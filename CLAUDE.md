# exchange-sim

A Go limit order book and matching engine. Portfolio project targeting Chicago HFT/prop trading firms.

## Docs

Read these before starting work:

- **Handoff** (build order, constraints, quality bar): https://docs.google.com/document/d/1giyKuGi8hqzTfHeeSiusKqad6lFmke9LvKx5zAEz-6E/edit
- **Specsheet** (types, APIs, metrics, tests, infra): https://docs.google.com/document/d/1JS8_5w1VnphZPcN0_ddrgT3EQ-1P_w6G3jztUKr3FTY/edit
- **Proposal** (architecture, talking points, target firms): https://docs.google.com/document/d/1SGWH3dtmNjkTcW9CYnbLrcynY2Dh7QnBC6_k5oei2MM/edit

The specsheet is the source of truth for implementation. The handoff tells you what order to build in.

## Workflow

1. Read the handoff doc to understand where you are in the build
2. Check which phases are done (look at what exists in the repo)
3. Continue with the next incomplete phase
4. Each phase must compile and pass tests before moving on
5. Commit after each phase completes

## Constraints

- Go 1.23+, no CGo
- No mutexes on the matching hot path (channel-per-symbol)
- Fixed-point pricing (int64, 4 decimal places)
- sync.Pool for Order allocation
- `go test -race ./...` must pass at all times
- `golangci-lint run` must be clean
- Only the dependencies listed in the specsheet

## Owner

Raphael Wieland (raphael@wielandtech.com)
GitHub org: wielandtech-labs
