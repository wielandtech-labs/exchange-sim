package loadtest

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// scenarios adapt the default flow to the specified throughput targets.
var scenarios = map[string]func(*GeneratorConfig){
	"single-symbol": func(*GeneratorConfig) {},
	"multi-symbol": func(c *GeneratorConfig) {
		c.Symbols = make([]string, 10)
		for i := range c.Symbols {
			c.Symbols[i] = fmt.Sprintf("SYM%d", i)
		}
		c.OrdersPerSecond = 500_000
		c.Workers = 512
	},
}

// Scenario returns a predefined configuration.
func Scenario(name string) (GeneratorConfig, error) {
	cfg := DefaultConfig()
	adapt, ok := scenarios[name]
	if !ok {
		return cfg, fmt.Errorf("unknown scenario %q (available: %s)", name, strings.Join(ScenarioNames(), ", "))
	}
	adapt(&cfg)
	return cfg, nil
}

// ScenarioNames lists the predefined configurations.
func ScenarioNames() []string { return slices.Sorted(maps.Keys(scenarios)) }
