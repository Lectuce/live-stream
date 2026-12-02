package main

import (
	"testing"
	"time"
)

func TestSummarizeLatenciesNearestRank(t *testing.T) {
	values := make([]time.Duration, 100)
	for i := range values {
		values[i] = time.Duration(i+1) * time.Millisecond
	}
	got := summarizeLatencies(values)
	if got.P50MS != 50 || got.P95MS != 95 || got.P99MS != 99 || got.MinMS != 1 || got.MaxMS != 100 {
		t.Fatalf("unexpected summary: %+v", got)
	}
}

func TestCompareFeedDetectsEveryFailureClass(t *testing.T) {
	got := compareFeed("video", "static", "snapshot", []uint64{1, 2, 3}, []uint64{1, 2, 3}, []uint64{1, 3, 3, 4}, 2, nil)
	if got.Passed || got.DuplicateCount != 1 || got.MissingCount != 1 || got.ExtraCount != 1 || got.OrderMatches {
		t.Fatalf("unexpected comparison: %+v", got)
	}
}

func TestCompareFeedPassesExactSequence(t *testing.T) {
	got := compareFeed("live", "static", "snapshot", []uint64{1, 2}, []uint64{1, 2}, []uint64{1, 2}, 1, []time.Duration{time.Millisecond})
	if !got.Passed || !got.OrderMatches || got.MissingCount != 0 || got.ExtraCount != 0 || got.DuplicateCount != 0 {
		t.Fatalf("unexpected comparison: %+v", got)
	}
}

func TestParseConcurrencyListAndSyntheticIP(t *testing.T) {
	got, err := parseConcurrencyList("100, 500, 1000", 10)
	if err != nil || len(got) != 3 || got[0] != 100 || got[2] != 1000 {
		t.Fatalf("unexpected concurrency list: %v %v", got, err)
	}
	if _, err := parseConcurrencyList("100,0", 10); err == nil {
		t.Fatal("expected error for zero concurrency")
	}
	if ip1, ip2 := syntheticClientIP(1), syntheticClientIP(2); ip1 == ip2 || ip1 == "" {
		t.Fatalf("expected distinct synthetic IPs: %s vs %s", ip1, ip2)
	}
}

func TestBoundedCandidatesUsesProductionLimit(t *testing.T) {
	ids := make([]uint64, 501)
	if got := boundedCandidates(ids); len(got) != 500 {
		t.Fatalf("got %d candidates", len(got))
	}
}

func TestSweepEvaluationAndBestStepSelection(t *testing.T) {
	okStep := evaluateSweepStep(100, httpBenchResult{
		Requests:     500,
		RequestsPerS: 620,
		ErrorRate:    0,
		Latency:      latencySummary{Count: 500, P99MS: 480},
	}, 1000, 0.01)
	if !okStep.Passed {
		t.Fatalf("expected c=100 step to pass, got failure=%s", okStep.FailureWhy)
	}

	okHigherStep := evaluateSweepStep(200, httpBenchResult{
		Requests:     600,
		RequestsPerS: 590,
		ErrorRate:    0.005,
		Latency:      latencySummary{Count: 597, P99MS: 920},
	}, 1000, 0.01)
	if !okHigherStep.Passed {
		t.Fatalf("expected c=200 step to pass, got failure=%s", okHigherStep.FailureWhy)
	}

	breachStep := evaluateSweepStep(300, httpBenchResult{
		Requests:     900,
		RequestsPerS: 540,
		ErrorRate:    0.02,
		Latency:      latencySummary{Count: 882, P99MS: 1250},
	}, 1000, 0.01)
	if breachStep.Passed || breachStep.FailureWhy == "" {
		t.Fatalf("expected c=300 step to fail with reason, got %+v", breachStep)
	}

	summary := summarizeSweepTarget("root_comment_list", []sweepStepResult{okStep, okHigherStep, breachStep}, breachStep.FailureWhy)
	if summary.MaxConcurrency != 200 || summary.MaxConcRPS != 590 {
		t.Fatalf("expected max concurrency 200 (rps 590), got %+v", summary)
	}
	if summary.PeakPassingRPS != 620 || summary.PeakPassingConc != 100 {
		t.Fatalf("expected peak passing RPS 620 at c=100, got %+v", summary)
	}
}
