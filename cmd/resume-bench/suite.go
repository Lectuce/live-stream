package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type environmentMeta struct {
	RecordedAt    time.Time `json:"recorded_at"`
	OS            string    `json:"os"`
	Arch          string    `json:"arch"`
	CPUCores      int       `json:"cpu_cores"`
	CPUModel      string    `json:"cpu_model,omitempty"`
	MemoryMB      int64     `json:"memory_mb,omitempty"`
	BandwidthNote string    `json:"bandwidth_note"`
	DataScale     seedScale `json:"data_scale"`
	Concurrency   map[string]int `json:"concurrency"`
	TotalSeconds  float64   `json:"total_duration_seconds"`
}

type suiteRoundReport struct {
	Round       int    `json:"round"`
	DurationMS  float64 `json:"duration_ms"`
	Reliability any    `json:"reliability,omitempty"`
	Replay      any    `json:"replay,omitempty"`
	Feed        any    `json:"feed,omitempty"`
	Review      any    `json:"review,omitempty"`
	Community   any    `json:"community,omitempty"`
	Error       string `json:"error,omitempty"`
}

type suiteReport struct {
	Environment environmentMeta    `json:"environment"`
	WarmupRan   bool               `json:"warmup_ran"`
	Rounds      []suiteRoundReport `json:"rounds"`
	Passed      bool               `json:"passed"`
}

func runSuite(args []string) (any, error) {
	fs := newFlagSet("suite")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	wsURL := fs.String("ws-url", "ws://127.0.0.1:9000/api/v1/ws", "WebSocket URL")
	diagURL := fs.String("diag-url", "http://127.0.0.1:6060", "diagnostics loopback URL")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	outputDir := fs.String("output-dir", "", "directory for suite-report.json and suite-report.md")
	suitesCSV := fs.String("suites", "replay,feed,review,community", "comma-separated suites: reliability,replay,feed,review,community")
	rounds := fs.Int("rounds", 3, "independent measurement rounds after warmup")
	skipWarmup := fs.Bool("skip-warmup", false, "skip warmup round")
	bandwidthNote := fs.String("bandwidth", "loopback", "network/bandwidth test condition note")
	replayConcs := fs.String("replay-concurrencies", "100,500,1000", "Replay concurrency levels")
	replayReqs := fs.Int("replay-requests", 1000, "Replay requests per level")
	feedConc := fs.Int("feed-concurrency", 100, "Feed concurrency")
	feedReqs := fs.Int("feed-requests", 500, "Feed concurrent requests per split")
	feedDynamic := fs.Bool("feed-dynamic", true, "include dynamic Feed churn audit")
	reviewRounds := fs.Int("review-rounds", 1000, "stale & concurrent review rounds")
	reviewConc := fs.Int("review-concurrency", 20, "concurrent reviewers per round")
	uploadSizes := fs.String("upload-sizes-mb", "", "optional large MP4 upload sizes (e.g. 50,200)")
	communityConc := fs.Int("community-concurrency", 100, "community HTTP concurrency (100..500)")
	communityReqs := fs.Int("community-requests", 500, "community HTTP requests per endpoint")
	outage := fs.Duration("outage", 30*time.Second, "Kafka outage duration in reliability suite")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *manifestPath == "" {
		return nil, fmt.Errorf("suite requires --manifest")
	}
	if *rounds < 1 {
		return nil, fmt.Errorf("--rounds must be >= 1")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	if *outputDir == "" {
		*outputDir = filepath.Join("test-results", "suite-"+time.Now().Format("20060102-150405"))
	}
	if err := os.MkdirAll(*outputDir, 0o755); err != nil {
		return nil, err
	}

	enabled := map[string]bool{}
	for _, s := range strings.Split(*suitesCSV, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			enabled[s] = true
		}
	}

	suiteStart := time.Now()
	base := strings.TrimRight(*baseURL, "/")

	if !*skipWarmup {
		fmt.Fprintln(os.Stderr, "[suite] running warmup...")
		if enabled["replay"] {
			_, _ = runReplay([]string{"--base-url", base, "--manifest", *manifestPath, "--case", "both", "--requests", "50", "--concurrency", "10", "--warmup", "0"})
		}
		if enabled["feed"] {
			_, _ = runFeed([]string{"--base-url", base, "--manifest", *manifestPath, "--kind", "all", "--load-requests", "40", "--concurrency", "10"})
		}
		if enabled["community"] {
			_, _ = runCommunity([]string{"--base-url", base, "--manifest", *manifestPath, "--http", "--idempotency-rounds", "1", "--chaos-requests", "20", "--rw-requests", "40", "--concurrency", "10"})
		}
	}

	report := suiteReport{
		Environment: collectEnvironmentMeta(m, *bandwidthNote, map[string]int{
			"feed": *feedConc, "review": *reviewConc, "community": *communityConc,
		}),
		WarmupRan: !*skipWarmup,
		Rounds:    make([]suiteRoundReport, 0, *rounds),
		Passed:    true,
	}

	for r := 1; r <= *rounds; r++ {
		roundStart := time.Now()
		rr := suiteRoundReport{Round: r}
		var errs []string
		fmt.Fprintf(os.Stderr, "[suite] round %d/%d started\n", r, *rounds)

		if enabled["reliability"] {
			fmt.Fprintf(os.Stderr, "[suite] round %d/%d -> reliability...\n", r, *rounds)
			res, err := runReliability([]string{
				"--base-url", base, "--ws-url", *wsURL, "--diag-url", *diagURL,
				"--manifest", *manifestPath, "--outage", outage.String(),
			})
			rr.Reliability = res
			if err != nil {
				errs = append(errs, "reliability: "+err.Error())
			}
		}
		if enabled["replay"] {
			fmt.Fprintf(os.Stderr, "[suite] round %d/%d -> replay...\n", r, *rounds)
			res, err := runReplay([]string{
				"--base-url", base, "--manifest", *manifestPath, "--case", "both",
				"--concurrencies", *replayConcs, "--requests", fmt.Sprint(*replayReqs), "--warmup", "20",
			})
			rr.Replay = res
			if err != nil {
				errs = append(errs, "replay: "+err.Error())
			}
		}
		if enabled["feed"] {
			fmt.Fprintf(os.Stderr, "[suite] round %d/%d -> feed...\n", r, *rounds)
			feedArgs := []string{
				"--base-url", base, "--manifest", *manifestPath, "--kind", "all",
				"--load-requests", fmt.Sprint(*feedReqs), "--concurrency", fmt.Sprint(*feedConc),
			}
			if *feedDynamic {
				feedArgs = append(feedArgs, "--dynamic")
			}
			res, err := runFeed(feedArgs)
			rr.Feed = res
			if err != nil {
				errs = append(errs, "feed: "+err.Error())
			}
		}
		if enabled["review"] {
			fmt.Fprintf(os.Stderr, "[suite] round %d/%d -> review...\n", r, *rounds)
			revArgs := []string{
				"--base-url", base, "--manifest", *manifestPath,
				"--stale-rounds", fmt.Sprint(*reviewRounds), "--concurrent-rounds", fmt.Sprint(*reviewRounds),
				"--review-concurrency", fmt.Sprint(*reviewConc),
			}
			if *uploadSizes != "" {
				revArgs = append(revArgs, "--upload-sizes-mb", *uploadSizes)
			}
			res, err := runReview(revArgs)
			rr.Review = res
			if err != nil {
				errs = append(errs, "review: "+err.Error())
			}
		}
		if enabled["community"] {
			fmt.Fprintf(os.Stderr, "[suite] round %d/%d -> community...\n", r, *rounds)
			res, err := runCommunity([]string{
				"--base-url", base, "--manifest", *manifestPath, "--http",
				"--concurrency", fmt.Sprint(*communityConc), "--rw-requests", fmt.Sprint(*communityReqs),
			})
			rr.Community = res
			if err != nil {
				errs = append(errs, "community: "+err.Error())
			}
		}

		rr.DurationMS = milliseconds(time.Since(roundStart))
		if len(errs) > 0 {
			rr.Error = strings.Join(errs, "; ")
			report.Passed = false
		}
		report.Rounds = append(report.Rounds, rr)
	}
	report.Environment.TotalSeconds = time.Since(suiteStart).Seconds()

	jsonBytes, _ := json.MarshalIndent(report, "", "  ")
	_ = os.WriteFile(filepath.Join(*outputDir, "suite-report.json"), append(jsonBytes, '\n'), 0o600)
	_ = os.WriteFile(filepath.Join(*outputDir, "suite-report.md"), []byte(renderSuiteMarkdown(report, *outputDir, *manifestPath, m.Namespace)), 0o600)

	if !report.Passed {
		return report, &verificationError{message: "one or more suite rounds failed"}
	}
	return report, nil
}

func collectEnvironmentMeta(m *manifest, bandwidth string, conc map[string]int) environmentMeta {
	meta := environmentMeta{
		RecordedAt:    time.Now(),
		OS:            runtime.GOOS,
		Arch:          runtime.GOARCH,
		CPUCores:      runtime.NumCPU(),
		BandwidthNote: bandwidth,
		DataScale:     m.Scale,
		Concurrency:   conc,
	}
	if raw, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "model name") {
				if parts := strings.SplitN(line, ":", 2); len(parts) == 2 {
					meta.CPUModel = strings.TrimSpace(parts[1])
					break
				}
			}
		}
	}
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					var kb int64
					fmt.Sscan(fields[1], &kb)
					meta.MemoryMB = kb / 1024
				}
				break
			}
		}
	}
	return meta
}

func renderSuiteMarkdown(r suiteReport, outDir, manifestPath, namespace string) string {
	var b strings.Builder
	b.WriteString("# Resume Metrics Suite Report\n\n")
	b.WriteString(fmt.Sprintf("- **Passed**: %v\n", r.Passed))
	b.WriteString(fmt.Sprintf("- **Warmup Ran**: %v\n", r.WarmupRan))
	b.WriteString(fmt.Sprintf("- **Independent Rounds**: %d\n", len(r.Rounds)))
	b.WriteString("\n## Test Conditions (Four Mandatory Elements)\n\n")
	b.WriteString(fmt.Sprintf("- **Server**: `%s/%s`, `%d` CPU cores", r.Environment.OS, r.Environment.Arch, r.Environment.CPUCores))
	if r.Environment.CPUModel != "" {
		b.WriteString(fmt.Sprintf(" (%s)", r.Environment.CPUModel))
	}
	if r.Environment.MemoryMB > 0 {
		b.WriteString(fmt.Sprintf(", `%d MB` RAM", r.Environment.MemoryMB))
	}
	b.WriteString(fmt.Sprintf(", bandwidth=`%s`\n", r.Environment.BandwidthNote))
	b.WriteString(fmt.Sprintf("- **Data Scale**: users=%d, rooms=%d, videos=%d, follows=%d, root_comments=%d, replies=%d, comment_likes=%d, danmas=%d\n",
		r.Environment.DataScale.Users, r.Environment.DataScale.Rooms, r.Environment.DataScale.Videos,
		r.Environment.DataScale.Follows, r.Environment.DataScale.RootComments, r.Environment.DataScale.ReplyComments,
		r.Environment.DataScale.CommentLikes, r.Environment.DataScale.Danmas))
	keys := make([]string, 0, len(r.Environment.Concurrency))
	for k := range r.Environment.Concurrency {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, r.Environment.Concurrency[k]))
	}
	b.WriteString(fmt.Sprintf("- **Concurrency**: %s\n", strings.Join(parts, ", ")))
	b.WriteString(fmt.Sprintf("- **Runtime**: recorded_at=`%s`, total_duration=`%.2fs`\n\n", r.Environment.RecordedAt.Format(time.RFC3339), r.Environment.TotalSeconds))
	b.WriteString(fmt.Sprintf("Full JSON saved at `%s`. Clean up fixture with:\n\n```bash\ngo run ./cmd/resume-bench cleanup --manifest %s --namespace %s --confirm-cleanup\n```\n", filepath.Join(outDir, "suite-report.json"), manifestPath, namespace))
	return b.String()
}
