// Command loadtest benchmarks the exchange with synthetic order flow and prints
// a report.
//
// By default it drives a running server over WebSocket. With -target engine it
// drives a matching engine inside its own process instead, which leaves out the
// network and JSON. Run with -h for the options.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/wielandtech-labs/exchange-sim/loadtest"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case errors.Is(err, flag.ErrHelp):
	case err != nil:
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	// The scenario supplies the defaults of the other flags, so it is read first.
	scenario := "single-symbol"
	for i, a := range args {
		name, value, inline := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if name == "scenario" && strings.HasPrefix(a, "-") {
			if inline {
				scenario = value
			} else if i+1 < len(args) {
				scenario = args[i+1]
			}
		}
	}
	cfg, err := loadtest.Scenario(scenario)
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.String("scenario", scenario, "preset that the other flags adjust: "+strings.Join(loadtest.ScenarioNames(), " or "))
	target := fs.String("target", "ws", "ws for a running server, engine for an in-process engine")
	apiURL := fs.String("url", "http://localhost:8080", "server API")
	metricsURL := fs.String("metrics-url", "http://localhost:8081/metrics", "server metrics; empty to do without")
	symbols := fs.String("symbols", "", "comma-separated symbols (default: the scenario's, or all of the server's)")
	jsonPath := fs.String("json", "", "also write the report as JSON to this file")
	fs.Float64Var(&cfg.OrdersPerSecond, "rate", cfg.OrdersPerSecond, "target requests per second; 0 for as many as possible")
	fs.DurationVar(&cfg.Duration, "duration", cfg.Duration, "how long to send")
	fs.IntVar(&cfg.Workers, "workers", cfg.Workers, "concurrent senders, each with one request outstanding")
	fs.Uint64Var(&cfg.Seed, "seed", cfg.Seed, "seed for random choices")
	fs.Float64Var(&cfg.OrderMix.LimitPct, "limit", cfg.OrderMix.LimitPct, "share of limit orders")
	fs.Float64Var(&cfg.OrderMix.MarketPct, "market", cfg.OrderMix.MarketPct, "share of market orders")
	fs.Float64Var(&cfg.OrderMix.CancelPct, "cancel", cfg.OrderMix.CancelPct, "share of cancels")
	fs.Float64Var(&cfg.PriceModel.BasePrice, "price", cfg.PriceModel.BasePrice, "starting mid price")
	fs.Float64Var(&cfg.PriceModel.TickSize, "tick", cfg.PriceModel.TickSize, "minimum price increment")
	fs.IntVar(&cfg.PriceModel.Spread, "spread", cfg.PriceModel.Spread, "largest distance of a limit price from the mid, in ticks")
	fs.Float64Var(&cfg.PriceModel.Volatility, "volatility", cfg.PriceModel.Volatility, "standard deviation of the mid's move per order")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *symbols != "" {
		cfg.Symbols = strings.Split(*symbols, ",")
	}

	var t loadtest.Target
	switch *target {
	case "engine":
		if cfg.Workers < 1 {
			return errors.New("at least one worker is required")
		}
		e := loadtest.NewEngineTarget(cfg.Symbols, cfg.Workers)
		defer e.Close()
		t = e
	case "ws":
		ws, err := loadtest.NewWebSocketTarget(*apiURL, *metricsURL)
		if err != nil {
			return err
		}
		if *symbols == "" {
			if cfg.Symbols, err = ws.Symbols(ctx); err != nil {
				return err
			}
		}
		t = ws
	default:
		return fmt.Errorf("target must be ws or engine, not %q", *target)
	}

	_, _ = fmt.Fprintf(stderr, "Sending to %d symbols for %s...\n", len(cfg.Symbols), cfg.Duration)
	report, err := loadtest.Run(ctx, cfg, t)
	if err != nil {
		return err
	}
	if err := report.WriteText(stdout); err != nil {
		return err
	}
	if *jsonPath == "" {
		return nil
	}
	f, err := os.Create(*jsonPath)
	if err != nil {
		return err
	}
	return errors.Join(report.WriteJSON(f), f.Close())
}
