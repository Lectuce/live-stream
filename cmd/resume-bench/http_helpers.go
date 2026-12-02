package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const defaultBaseURL = "http://127.0.0.1:9000"

type latencySummary struct {
	Count int     `json:"count"`
	MinMS float64 `json:"min_ms"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

type httpBenchResult struct {
	Name          string         `json:"name"`
	Requests      int            `json:"requests"`
	Concurrency   int            `json:"concurrency"`
	DurationMS    float64        `json:"duration_ms"`
	RequestsPerS  float64        `json:"requests_per_second"`
	StatusCounts  map[string]int `json:"status_counts"`
	Timeouts      int            `json:"timeouts"`
	NetworkErrors int            `json:"network_errors"`
	ErrorCount    int            `json:"error_count"`
	ErrorRate     float64        `json:"error_rate"`
	Latency       latencySummary `json:"latency"`
	ErrorSamples  []string       `json:"error_samples,omitempty"`
}

type httpObs struct {
	status  int
	latency time.Duration
	err     error
	timeout bool
}

func newBenchHTTPClient(timeout time.Duration, maxConns int) *http.Client {
	if maxConns < 128 {
		maxConns = 128
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        maxConns * 2,
			MaxIdleConnsPerHost: maxConns * 2,
			MaxConnsPerHost:     maxConns * 2,
			IdleConnTimeout:     90 * time.Second,
		},
	}
}

func doJSONRequest(ctx context.Context, client *http.Client, method, urlStr, sid, xff string, payload any, out any) (int, []byte, time.Duration, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, 0, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, urlStr, bodyReader)
	if err != nil {
		return 0, nil, 0, err
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if sid != "" {
		req.Header.Set("Cookie", "sid="+sid)
	}
	if xff != "" {
		req.Header.Set("X-Forwarded-For", xff)
	}

	started := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(started)
	if err != nil {
		return 0, nil, elapsed, err
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if readErr != nil {
		return resp.StatusCode, nil, elapsed, readErr
	}
	if out != nil && len(raw) > 0 && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if decodeErr := json.Unmarshal(raw, out); decodeErr != nil {
			return resp.StatusCode, raw, elapsed, decodeErr
		}
	}
	return resp.StatusCode, raw, elapsed, nil
}

func syntheticClientIP(index int) string {
	idx := index%65000 + 1
	return fmt.Sprintf("10.%d.%d.%d", 1+(idx>>16)&0xff, (idx>>8)&0xff, idx&0xff)
}

func runConcurrentHTTPLoad(name string, client *http.Client, requests, concurrency int, call func(seq int) (int, time.Duration, error)) httpBenchResult {
	if concurrency > requests {
		concurrency = requests
	}
	if concurrency < 1 {
		concurrency = 1
	}
	observations := make(chan httpObs, requests)
	var next atomic.Int64
	var wg sync.WaitGroup
	started := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				seq := int(next.Add(1)) - 1
				if seq >= requests {
					return
				}
				status, latency, err := call(seq)
				obs := httpObs{status: status, latency: latency, err: err}
				if err != nil && errorsIsTimeout(err) {
					obs.timeout = true
				}
				observations <- obs
			}
		}()
	}
	wg.Wait()
	close(observations)
	elapsed := time.Since(started)

	res := httpBenchResult{
		Name:         name,
		Requests:     requests,
		Concurrency:  concurrency,
		DurationMS:   milliseconds(elapsed),
		RequestsPerS: float64(requests) / max(0.001, elapsed.Seconds()),
		StatusCounts: map[string]int{"200": 0, "429": 0, "503": 0},
	}
	okLatencies := make([]time.Duration, 0, requests)
	for obs := range observations {
		if obs.err != nil {
			if obs.timeout {
				res.Timeouts++
			} else {
				res.NetworkErrors++
			}
			res.ErrorCount++
			if len(res.ErrorSamples) < 5 {
				res.ErrorSamples = append(res.ErrorSamples, obs.err.Error())
			}
			continue
		}
		res.StatusCounts[strconv.Itoa(obs.status)]++
		if obs.status >= 200 && obs.status < 300 {
			okLatencies = append(okLatencies, obs.latency)
		} else {
			res.ErrorCount++
		}
	}
	if requests > 0 {
		res.ErrorRate = float64(res.ErrorCount) / float64(requests)
	}
	res.Latency = summarizeLatencies(okLatencies)
	return res
}

func errorsIsTimeout(err error) bool {
	type timeoutError interface{ Timeout() bool }
	if value, ok := err.(timeoutError); ok && value.Timeout() {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "timeout")
}

func summarizeLatencies(values []time.Duration) latencySummary {
	if len(values) == 0 {
		return latencySummary{}
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return latencySummary{
		Count: len(sorted),
		MinMS: milliseconds(sorted[0]),
		P50MS: milliseconds(percentile(sorted, .50)),
		P95MS: milliseconds(percentile(sorted, .95)),
		P99MS: milliseconds(percentile(sorted, .99)),
		MaxMS: milliseconds(sorted[len(sorted)-1]),
	}
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted))*fraction+.999999999) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func milliseconds(value time.Duration) float64 {
	return float64(value.Microseconds()) / 1000
}
