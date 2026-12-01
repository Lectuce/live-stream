package diagnostics

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"live-stream/internal/model"
)

func TestDanmaTraceCorrelatesStages(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	if err := StartDanmaTrace(ctx, model.DanmaTraceConfig{
		Enabled: true, Path: path, SamplePerMillion: 1_000_000, BufferSize: 8, RoomID: 7,
	}); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1700000000, 123)
	RecordDanmaStage(7, "same-message", "ws_read", at)
	RecordDanmaStageFields(7, "same-message", "redis_end", at.Add(time.Millisecond), map[string]any{"attempt": 1})
	RecordDanmaStage(8, "filtered-room", "ws_read", at)
	cancel()

	deadline := time.Now().Add(time.Second)
	for active.Load() != nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	var events []DanmaTraceEvent
	for scanner.Scan() {
		var event DanmaTraceEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Stage != "ws_read" || events[1].Stage != "redis_end" {
		t.Fatalf("unexpected events: %+v", events)
	}
	if events[0].MessageID != events[1].MessageID || events[1].Fields["attempt"] != float64(1) {
		t.Fatalf("events were not correlated: %+v", events)
	}
}

func TestDanmaTraceDisabledDoesNotQueue(t *testing.T) {
	if err := StartDanmaTrace(context.Background(), model.DanmaTraceConfig{}); err != nil {
		t.Fatal(err)
	}
	RecordDanmaStage(1, "message", "ws_read", time.Now())
	if got := DanmaTraceMetrics(); got.Enabled || got.Queued != 0 {
		t.Fatalf("disabled trace has metrics: %+v", got)
	}
}
