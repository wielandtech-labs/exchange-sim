package engine

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFormatPriceIsExact(t *testing.T) {
	for price, want := range map[int64]string{
		0:             "0.0000",
		7:             "0.0007",
		1502500:       "150.2500",
		-12345:        "-1.2345",
		math.MaxInt64: "922337203685477.5807",
		math.MinInt64: "-922337203685477.5808",
	} {
		assert.Equal(t, want, FormatPrice(price))
	}
}

func TestParsePrice(t *testing.T) {
	for s, want := range map[string]int64{
		"150.2500": 1502500, "150.25": 1502500, "150": 1500000, "0.0001": 1, "0": 0,
		"922337203685477.5807": math.MaxInt64,
	} {
		got, err := ParsePrice(s)
		require.NoError(t, err, s)
		assert.Equal(t, want, got, s)
	}
	for _, s := range []string{
		"", ".", ".5", "5.", "1.23456", "-1", "+1", "1e3", "1_000", " 1", "1.2.3", "1.-5", "NaN", "0x10",
		"922337203685477.5808",
	} {
		_, err := ParsePrice(s)
		assert.ErrorIs(t, err, ErrInvalidOrder, s)
	}
}
