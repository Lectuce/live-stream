package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var result any
	var err error
	switch os.Args[1] {
	case "seed":
		result, err = runSeed(os.Args[2:])
	case "cleanup":
		result, err = runCleanup(os.Args[2:])
	case "replay":
		result, err = runReplay(os.Args[2:])
	case "reliability":
		result, err = runReliability(os.Args[2:])
	case "feed":
		result, err = runFeed(os.Args[2:])
	case "review":
		result, err = runReview(os.Args[2:])
	case "community":
		result, err = runCommunity(os.Args[2:])
	case "sweep":
		result, err = runSweep(os.Args[2:])
	case "suite":
		result, err = runSuite(os.Args[2:])
	case "help", "-h", "--help":
		usage()
		return
	default:
		usage()
		fmt.Fprintf(os.Stderr, "\nunknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
	if result != nil {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if encodeErr := encoder.Encode(result); encodeErr != nil && err == nil {
			err = encodeErr
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "resume-bench:", err)
		var failed *verificationError
		if errors.As(err, &failed) {
			os.Exit(3)
		}
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: go run ./cmd/resume-bench <command> [options]

Commands:
  seed         Insert namespaced benchmark data (chunked TX) + Redis sessions & write manifest
  reliability  Measure 10,000-like Kafka replay dedup & 30s consumer outage recovery (T3-T2 + WS)
  replay       Run concurrent Replay HTTP benchmarks across Redis/MySQL cursors & report P50/P95/P99
  feed         Verify static/dynamic Feed dup/miss rates & benchmark 100-concurrency page-1 vs next-page
  review       Measure 1,000-round stale/concurrent video review accuracy & upload/review/publish stages
  community    Verify 100x idempotency, chaos like/unlike DB truth & separated 100~500 RW P95
  sweep        Sweep increasing concurrency steps per endpoint to find max concurrency & RPS within P99 SLA
  suite        Run warmup + >=3 rounds across suites and save 4-condition JSON/Markdown report
  cleanup      Remove only the IDs and Redis sessions recorded in a seed manifest`)
}

type verificationError struct{ message string }

func (e *verificationError) Error() string { return e.message }

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	return fs
}
