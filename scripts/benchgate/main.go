// Command benchgate compares two sets of benchmark results and fails if the
// 99th percentile latency of any benchmark got worse by more than 10%.
//
//	benchgate base.txt head.txt
//
// Both files hold `go test -bench` output with any number of runs. Each
// side is represented by the 10th percentile of its runs: noise on a shared machine
// mostly adds time, so the fast runs are the most repeatable, except for the very
// fastest.
package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
)

const (
	gatedUnit     = "p99-ns"
	maxRegression = 0.10
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: benchgate base.txt head.txt")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "benchgate:", err)
		os.Exit(1)
	}
}

func run(basePath, headPath string, out io.Writer) error {
	base, err := readFile(basePath)
	if err != nil {
		return err
	}
	head, err := readFile(headPath)
	if err != nil {
		return err
	}
	return compare(base, head, out)
}

func readFile(path string) (map[string][]float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return parse(f)
}

// parse returns the gated values of each benchmark, one per run.
func parse(r io.Reader) (map[string][]float64, error) {
	runs := make(map[string][]float64)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		// Name, iterations, then pairs of value and unit.
		f := strings.Fields(sc.Text())
		if len(f) < 4 || !strings.HasPrefix(f[0], "Benchmark") {
			continue
		}
		for i := 2; i+1 < len(f); i += 2 {
			if f[i+1] != gatedUnit {
				continue
			}
			v, err := strconv.ParseFloat(f[i], 64)
			if err != nil || v <= 0 {
				return nil, fmt.Errorf("%s: invalid %s value %q", f[0], gatedUnit, f[i])
			}
			runs[f[0]] = append(runs[f[0]], v)
		}
	}
	return runs, sc.Err()
}

// typical returns the 10th percentile of runs.
func typical(runs []float64) float64 {
	sorted := slices.Sorted(slices.Values(runs))
	return sorted[(len(sorted)-1)/10]
}

// compare writes a Markdown table and reports every regression. A benchmark that
// the base lacks passes, but the head must have at least one.
func compare(base, head map[string][]float64, out io.Writer) error {
	if len(head) == 0 {
		return fmt.Errorf("no %s results to check", gatedUnit)
	}
	var names []string
	for name := range head {
		names = append(names, name)
	}
	slices.Sort(names)

	var errs []error
	table := "| Benchmark | Base p99 | New p99 | Change |\n| --- | --- | --- | --- |\n"
	for _, name := range names {
		h := typical(head[name])
		baseRuns, ok := base[name]
		if !ok {
			table += fmt.Sprintf("| %s | none | %.0f ns | new |\n", name, h)
			continue
		}
		b := typical(baseRuns)
		change := h/b - 1
		table += fmt.Sprintf("| %s | %.0f ns | %.0f ns | %+.1f%% |\n", name, b, h, 100*change)
		if change > maxRegression {
			errs = append(errs, fmt.Errorf("%s: p99 rose %.1f%%, more than the %.0f%% allowed",
				name, 100*change, 100*maxRegression))
		}
	}
	if _, err := io.WriteString(out, table); err != nil {
		return err
	}
	return errors.Join(errs...)
}
