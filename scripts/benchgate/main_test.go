package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompare(t *testing.T) {
	const base = `goos: linux
BenchmarkP99-4   300000   500.0 ns/op   1200 p99-ns
BenchmarkP99-4   300000   480.0 ns/op   1000 p99-ns
BenchmarkOther-4   300000   480.0 ns/op
PASS
`
	tests := []struct {
		name, base, head, wantErr, wantOut string
	}{
		{"within the limit", base, "BenchmarkP99-4 1 9 ns/op 1090 p99-ns", "", "+9.0%"},
		{"faster", base, "BenchmarkP99-4 1 9 ns/op 500 p99-ns", "", "-50.0%"},
		{"slow outliers ignored", base, "BenchmarkP99-4 1 5000 p99-ns\nBenchmarkP99-4 1 1000 p99-ns", "", "+0.0%"},
		{"regression", base, "BenchmarkP99-4 1 9 ns/op 1110 p99-ns", "p99 rose 11.0%", "+11.0%"},
		{"new benchmark", "PASS", "BenchmarkP99-4 1 9 ns/op 1110 p99-ns", "", "new"},
		{"nothing measured", base, "PASS", "no p99-ns results", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := parse(strings.NewReader(tt.base))
			require.NoError(t, err)
			h, err := parse(strings.NewReader(tt.head))
			require.NoError(t, err)

			var out strings.Builder
			err = compare(b, h, &out)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			assert.Contains(t, out.String(), tt.wantOut)
		})
	}
}

func TestParseRejectsBadValue(t *testing.T) {
	_, err := parse(strings.NewReader("BenchmarkP99-4 1 abc p99-ns"))
	require.Error(t, err)
}
