package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type replayCaseResult struct {
	Name          string                    `json:"name"`
	Concurrency   int                       `json:"concurrency"`
	RoomID        uint64                    `json:"room_id"`
	AfterSeq      uint64                    `json:"after_seq"`
	Requests      int                       `json:"requests"`
	DurationMS    float64                   `json:"duration_ms"`
	RequestsPerS  float64                   `json:"requests_per_second"`
	RedisHitRate  float64                   `json:"redis_hit_rate"`
	Status        map[string]int            `json:"status_counts"`
	Sources       map[string]int            `json:"source_counts"`
	Timeouts      int                       `json:"timeouts"`
	NetworkErrors int                       `json:"network_errors"`
	Successful    latencySummary            `json:"successful_latency"`
	BySource      map[string]latencySummary `json:"latency_by_source"`
	ErrorSamples  []string                  `json:"error_samples,omitempty"`
}

type replayObservation struct {
	status  int
	source  string
	latency time.Duration
	err     error
	timeout bool
}

func runReplay(args []string) (any, error) {
	fs := newFlagSet("replay")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	manifestPath := fs.String("manifest", "", "seed manifest (recommended)")
	caseName := fs.String("case", "both", "redis, mysql, or both")
	roomID := fs.Uint64("room-id", 0, "room ID when no manifest is used")
	afterSeq := fs.Uint64("after-seq", 0, "cursor when no manifest is used")
	requests := fs.Int("requests", 1000, "requests per case")
	concurrency := fs.Int("concurrency", 100, "concurrent HTTP workers (used if --concurrencies empty)")
	concurrenciesRaw := fs.String("concurrencies", "", "comma-separated concurrency levels, e.g. 100,500,1000")
	warmup := fs.Int("warmup", 50, "warmup requests before measurement")
	limit := fs.Int("limit", 100, "Replay page size")
	timeout := fs.Duration("timeout", 5*time.Second, "per-request timeout")
	cookie := fs.String("cookie", "", "optional Cookie header")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *requests < 1 || *concurrency < 1 || *limit < 1 || *timeout <= 0 {
		return nil, fmt.Errorf("requests, concurrency, limit and timeout must be positive")
	}
	concurrencies, err := parseConcurrencyList(*concurrenciesRaw, *concurrency)
	if err != nil {
		return nil, err
	}

	type testCase struct {
		name        string
		room, after uint64
	}
	cases := make([]testCase, 0, 2)
	if *manifestPath != "" {
		m, err := readManifest(*manifestPath)
		if err != nil {
			return nil, err
		}
		switch *caseName {
		case "redis":
			cases = append(cases, testCase{"redis", m.Replay.RoomID, m.Replay.RedisAfterSeq})
		case "mysql":
			cases = append(cases, testCase{"mysql", m.Replay.RoomID, m.Replay.MySQLAfterSeq})
		case "both":
			cases = append(cases, testCase{"redis", m.Replay.RoomID, m.Replay.RedisAfterSeq}, testCase{"mysql", m.Replay.RoomID, m.Replay.MySQLAfterSeq})
		default:
			return nil, fmt.Errorf("--case must be redis, mysql, or both")
		}
	} else {
		if *roomID == 0 {
			return nil, fmt.Errorf("use --manifest or provide --room-id")
		}
		cases = append(cases, testCase{*caseName, *roomID, *afterSeq})
	}

	maxWorkers := 1
	for _, c := range concurrencies {
		if c > maxWorkers {
			maxWorkers = c
		}
	}
	client := newBenchHTTPClient(*timeout, maxWorkers)
	base := strings.TrimRight(*baseURL, "/")
	results := make([]replayCaseResult, 0, len(cases)*len(concurrencies))
	for _, c := range cases {
		if *warmup > 0 {
			_ = executeReplayCase(client, base, *cookie, c.name+"-warmup", c.room, c.after, *limit, *warmup, min(maxWorkers, *warmup))
		}
		for _, workers := range concurrencies {
			effectiveWorkers := min(workers, *requests)
			result := executeReplayCase(client, base, *cookie, c.name, c.room, c.after, *limit, *requests, effectiveWorkers)
			results = append(results, result)
		}
	}
	return map[string]any{"cases": results}, nil
}

func parseConcurrencyList(raw string, fallback int) ([]int, error) {
	if strings.TrimSpace(raw) == "" {
		return []int{fallback}, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, part := range parts {
		v, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || v < 1 {
			return nil, fmt.Errorf("invalid concurrency value %q", part)
		}
		out = append(out, v)
	}
	return out, nil
}

func executeReplayCase(client *http.Client, baseURL, cookie, name string, roomID, afterSeq uint64, limit, requests, concurrency int) replayCaseResult {
	values := url.Values{}
	values.Set("after_seq", strconv.FormatUint(afterSeq, 10))
	values.Set("limit", strconv.Itoa(limit))
	endpoint := fmt.Sprintf("%s/api/v1/rooms/%d/messages/replay?%s", baseURL, roomID, values.Encode())
	observations := make(chan replayObservation, requests)
	var next atomic.Int64
	var wg sync.WaitGroup
	started := time.Now()
	for worker := 0; worker < concurrency; worker++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				idx := int(next.Add(1))
				if idx > requests {
					return
				}
				begin := time.Now()
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, endpoint, nil)
				if cookie != "" {
					req.Header.Set("Cookie", cookie)
				}
				req.Header.Set("X-Forwarded-For", syntheticClientIP(idx))
				resp, err := client.Do(req)
				obs := replayObservation{latency: time.Since(begin), err: err}
				if err != nil {
					if errorsIsTimeout(err) {
						obs.timeout = true
					}
					observations <- obs
					continue
				}
				obs.status = resp.StatusCode
				body, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
				_ = resp.Body.Close()
				if readErr != nil {
					obs.err = readErr
				}
				if resp.StatusCode == http.StatusOK {
					var envelope struct {
						Data struct {
							Source string `json:"source"`
						} `json:"data"`
					}
					if decodeErr := json.Unmarshal(body, &envelope); decodeErr != nil {
						obs.err = decodeErr
					} else {
						obs.source = envelope.Data.Source
					}
				}
				observations <- obs
			}
		}(worker)
	}
	wg.Wait()
	close(observations)
	elapsed := time.Since(started)
	result := replayCaseResult{
		Name:         name,
		Concurrency:  concurrency,
		RoomID:       roomID,
		AfterSeq:     afterSeq,
		Requests:     requests,
		DurationMS:   milliseconds(elapsed),
		RequestsPerS: float64(requests) / max(0.001, elapsed.Seconds()),
		Status:       map[string]int{"200": 0, "429": 0, "503": 0},
		Sources:      map[string]int{"redis": 0, "mysql": 0},
		BySource:     map[string]latencySummary{},
	}
	success := make([]time.Duration, 0, requests)
	bySource := map[string][]time.Duration{}
	for obs := range observations {
		if obs.err != nil {
			if obs.timeout {
				result.Timeouts++
			} else {
				result.NetworkErrors++
			}
			if len(result.ErrorSamples) < 5 {
				result.ErrorSamples = append(result.ErrorSamples, obs.err.Error())
			}
			continue
		}
		result.Status[strconv.Itoa(obs.status)]++
		if obs.status == http.StatusOK {
			success = append(success, obs.latency)
			result.Sources[obs.source]++
			bySource[obs.source] = append(bySource[obs.source], obs.latency)
		}
	}
	if result.Status["200"] > 0 {
		result.RedisHitRate = float64(result.Sources["redis"]) / float64(result.Status["200"])
	}
	result.Successful = summarizeLatencies(success)
	for source, values := range bySource {
		result.BySource[source] = summarizeLatencies(values)
	}
	return result
}
