package main

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// config is the server configuration, read from environment variables.
type config struct {
	symbols       []string
	inboxSize     int
	outputBufSize int
	apiPort       int
	metricsPort   int
	rateLimitRPS  float64
	rateBurst     int
	logLevel      slog.Level
	logFormat     string
}

// Symbols appear in URL paths, so they are limited to characters that are safe there.
var validSymbol = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// loadConfig reads the configuration, reporting every invalid variable at once.
// An unset or empty variable selects its default.
func loadConfig(getenv func(string) string) (config, error) {
	var errs []error
	get := func(name, def string) string {
		if v := strings.TrimSpace(getenv(name)); v != "" {
			return v
		}
		return def
	}
	integer := func(name string, def, lo, hi int) int {
		v, err := strconv.Atoi(get(name, strconv.Itoa(def)))
		if err != nil || v < lo || v > hi {
			errs = append(errs, fmt.Errorf("%s must be an integer between %d and %d", name, lo, hi))
		}
		return v
	}

	cfg := config{
		inboxSize:     integer("EXCHANGE_INBOX_SIZE", 65536, 1, 1<<24),
		outputBufSize: integer("EXCHANGE_OUTPUT_BUF_SIZE", 16384, 1, 1<<24),
		apiPort:       integer("API_PORT", 8080, 0, 65535),
		metricsPort:   integer("METRICS_PORT", 8081, 0, 65535),
		rateBurst:     integer("RATE_LIMIT_BURST", 100, 1, math.MaxInt32),
		logFormat:     strings.ToLower(get("LOG_FORMAT", "json")),
	}
	for _, s := range strings.Split(get("EXCHANGE_SYMBOLS", "AAPL,MSFT,GOOG"), ",") {
		s = strings.TrimSpace(s)
		if !validSymbol.MatchString(s) {
			errs = append(errs, fmt.Errorf("EXCHANGE_SYMBOLS contains invalid symbol %q", s))
		}
		cfg.symbols = append(cfg.symbols, s)
	}
	var err error
	cfg.rateLimitRPS, err = strconv.ParseFloat(get("RATE_LIMIT_RPS", "1000"), 64)
	if err != nil || !(cfg.rateLimitRPS > 0) || math.IsInf(cfg.rateLimitRPS, 0) {
		errs = append(errs, errors.New("RATE_LIMIT_RPS must be a positive number"))
	}
	if err := cfg.logLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, errors.New("LOG_LEVEL must be debug, info, warn or error"))
	}
	if cfg.logFormat != "json" && cfg.logFormat != "text" {
		errs = append(errs, errors.New("LOG_FORMAT must be json or text"))
	}
	return cfg, errors.Join(errs...)
}

func (c config) logger(w io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: c.logLevel}
	if c.logFormat == "text" {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}
