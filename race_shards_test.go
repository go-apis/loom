//go:build race

package loom

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// raceShards is how many processes a whole run of this package with -race is
// spread over.
const raceShards = 8

// TestMain spreads `go test -race -count=1 .` over processes. Nearly all of its
// time goes to SQLite, whose Go port has locks that a whole process shares, so
// tests that run in parallel in one process hardly gain from it, and one after
// the other they come close to go test's ten minutes, or past them.
//
// Each test runs once, in a process that gets the flags of this one, -timeout
// among them. Everything else runs here as ever: a selection by -run or -skip,
// benchmarks, profiles, and a run whose result go test may cache, as it could
// not see which files the other processes read.
func TestMain(m *testing.M) {
	flag.Parse()
	if !shardable() {
		os.Exit(m.Run())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGQUIT)
	code := runShards(ctx)
	stop()
	os.Exit(code)
}

func shardable() bool {
	for name, plain := range map[string]string{"run": "", "skip": "", "bench": "", "list": "", "fuzz": "", "count": "1", "shuffle": "off",
		"testlogfile": "", "coverprofile": "", "gocoverdir": "", "cpuprofile": "", "memprofile": "", "blockprofile": "", "mutexprofile": "", "trace": ""} {
		if f := flag.Lookup("test." + name); f != nil && f.Value.String() != plain {
			return false
		}
	}
	return runtime.NumCPU() >= raceShards
}

func runShards(ctx context.Context) int {
	list, err := exec.CommandContext(ctx, os.Args[0], "-test.list=.").Output()
	if err != nil {
		fmt.Println("listing the tests failed:", err)
		return 1
	}
	var shards [raceShards][]string
	n := 0
	for name := range strings.Lines(string(list)) {
		if name = strings.TrimSpace(name); name != "" && !strings.HasPrefix(name, "Benchmark") {
			shards[n%raceShards] = append(shards[n%raceShards], regexp.QuoteMeta(name))
			n++
		}
	}
	var printing sync.Mutex
	var running sync.WaitGroup
	code := 0
	for _, names := range shards {
		running.Go(func() {
			var out bytes.Buffer
			cmd := exec.CommandContext(ctx, os.Args[0], append(os.Args[1:len(os.Args):len(os.Args)], "-test.run=^("+strings.Join(names, "|")+")$")...)
			cmd.Stdout, cmd.Stderr = &out, &out
			err := cmd.Run()
			printing.Lock()
			defer printing.Unlock()
			_, _ = os.Stdout.Write(out.Bytes())
			if err != nil {
				fmt.Println("a shard failed:", err)
				code = 1
			}
		})
	}
	running.Wait()
	return code
}
