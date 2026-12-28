package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func env(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig(env(nil))
	require.NoError(t, err)
	assert.Equal(t, config{
		symbols: []string{"AAPL", "MSFT", "GOOG"}, inboxSize: 65536, outputBufSize: 16384,
		apiPort: 8080, metricsPort: 8081, rateLimitRPS: 1000, rateBurst: 100,
		logLevel: slog.LevelInfo, logFormat: "json",
	}, cfg)

	cfg, err = loadConfig(env(map[string]string{
		"EXCHANGE_SYMBOLS": "BTC-USD, BRK.B", "EXCHANGE_INBOX_SIZE": "10", "RATE_LIMIT_RPS": "0.5",
		"LOG_LEVEL": "debug", "LOG_FORMAT": "text",
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"BTC-USD", "BRK.B"}, cfg.symbols)
	assert.Equal(t, 10, cfg.inboxSize)
	assert.Equal(t, 0.5, cfg.rateLimitRPS)
	assert.Equal(t, slog.LevelDebug, cfg.logLevel)

	bad := map[string]string{
		"EXCHANGE_SYMBOLS": "AAPL,,A/B", "EXCHANGE_INBOX_SIZE": "0", "EXCHANGE_OUTPUT_BUF_SIZE": "x",
		"API_PORT": "70000", "METRICS_PORT": "-1", "RATE_LIMIT_RPS": "NaN", "RATE_LIMIT_BURST": "0",
		"LOG_LEVEL": "loud", "LOG_FORMAT": "xml",
	}
	_, err = loadConfig(env(bad))
	require.Error(t, err)
	for name := range bad {
		assert.ErrorContains(t, err, name)
	}
}

func TestRunServesAndShutsDown(t *testing.T) {
	cfg, err := loadConfig(env(nil))
	require.NoError(t, err)
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return l
	}
	apiL, metricsL := listen(), listen()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), apiL, metricsL) }()

	apiURL := "http://" + apiL.Addr().String()
	resp, err := http.Post(apiURL+"/api/v1/orders", "application/json",
		strings.NewReader(`{"symbol":"GOOG","side":"buy","type":"limit","price":"1","qty":1}`))
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
	for _, url := range []string{apiURL + "/metrics", "http://" + metricsL.Addr().String() + "/metrics"} {
		resp, err := http.Get(url)
		require.NoError(t, err)
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		assert.Contains(t, string(body), "exchange_orders_total", url)
	}

	cancel()
	select {
	case err := <-result:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown timed out")
	}
}
