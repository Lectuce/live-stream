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
