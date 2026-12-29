package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wielandtech-labs/exchange-sim/loadtest"
)

func TestRunWritesReports(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.json")
	var out bytes.Buffer
	err := run(context.Background(), []string{
		"-target", "engine", "-scenario", "multi-symbol", "-rate", "1000", "-workers", "4", "-duration", "200ms", "-json", path,
	}, &out, io.Discard)
	require.NoError(t, err)
	assert.Contains(t, out.String(), "in-process, 10 symbols, 4 workers")

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var r loadtest.Report
	require.NoError(t, json.Unmarshal(data, &r))
	assert.Equal(t, 1000.0, r.TargetRate)
	assert.Positive(t, r.Orders)
}

func TestRunRejectsBadArguments(t *testing.T) {
	for want, args := range map[string][]string{
		"unknown scenario":    {"--scenario=nope"},
		"target must be":      {"-target", "fix"},
		"unexpected argument": {"extra"},
		"at least one worker": {"-target", "engine", "-workers", "0"},
		"must look like":      {"-url", "localhost"},
		"flag provided but":   {"-nope"},
		"order mix":           {"-target", "engine", "-limit", "1"},
		"duration must be":    {"-target", "engine", "-duration", "0s"},
	} {
		assert.ErrorContains(t, run(context.Background(), args, io.Discard, io.Discard), want)
	}
	assert.ErrorIs(t, run(context.Background(), []string{"-h"}, io.Discard, io.Discard), flag.ErrHelp)
}
