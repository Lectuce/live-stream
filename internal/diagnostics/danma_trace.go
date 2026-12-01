package diagnostics

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"live-stream/internal/model"
)

type DanmaTraceEvent struct {
	At        time.Time      `json:"at"`
	UnixNano  int64          `json:"unix_nano"`
	RoomID    uint64         `json:"room_id"`
	MessageID string         `json:"message_id"`
	Stage     string         `json:"stage"`
	Fields    map[string]any `json:"fields,omitempty"`
}

type DanmaTraceSnapshot struct {
	Enabled bool   `json:"enabled"`
	Queued  int    `json:"queued"`
	Dropped uint64 `json:"dropped"`
	Written uint64 `json:"written"`
}

type danmaRecorder struct {
	events  chan DanmaTraceEvent
	sample  uint64
	roomID  uint64
	dropped atomic.Uint64
	written atomic.Uint64
}

var active atomic.Pointer[danmaRecorder]

// StartDanmaTrace starts the single JSONL writer. A full buffer drops only the
// diagnostic event; it never blocks the live message path.
func StartDanmaTrace(ctx context.Context, cfg model.DanmaTraceConfig) error {
	if !cfg.Enabled {
		active.Store(nil)
		return nil
	}
	if cfg.SamplePerMillion <= 0 || cfg.SamplePerMillion > 1_000_000 {
		return fmt.Errorf("diagnostics.danma_trace.sample_per_million must be within 1..1000000")
	}
	if cfg.BufferSize <= 0 {
		return fmt.Errorf("diagnostics.danma_trace.buffer_size must be positive")
	}
	if cfg.Path == "" {
		return fmt.Errorf("diagnostics.danma_trace.path cannot be empty")
	}
	path := cfg.Path
	if !filepath.IsAbs(path) {
		workingDirectory, err := os.Getwd()
		if err != nil {
			return fmt.Errorf("resolve danma trace path: %w", err)
		}
		path = filepath.Join(workingDirectory, path)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create danma trace directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open danma trace: %w", err)
	}
	recorder := &danmaRecorder{
		events: make(chan DanmaTraceEvent, cfg.BufferSize),
		sample: uint64(cfg.SamplePerMillion),
		roomID: cfg.RoomID,
	}
	active.Store(recorder)
	go recorder.run(ctx, file)
	return nil
}

func (r *danmaRecorder) run(ctx context.Context, file *os.File) {
	defer file.Close()
	writer := bufio.NewWriterSize(file, 64*1024)
	defer writer.Flush()
	encoder := json.NewEncoder(writer)
	flush := time.NewTicker(time.Second)
	defer flush.Stop()
	for {
		select {
		case event := <-r.events:
			if encoder.Encode(event) == nil {
				r.written.Add(1)
			}
		case <-flush.C:
			_ = writer.Flush()
		case <-ctx.Done():
			for {
				select {
				case event := <-r.events:
					if encoder.Encode(event) == nil {
						r.written.Add(1)
					}
				default:
					active.CompareAndSwap(r, nil)
					return
				}
			}
		}
	}
}

func (r *danmaRecorder) selected(roomID uint64, messageID string) bool {
	if messageID == "" || (r.roomID != 0 && r.roomID != roomID) {
		return false
	}
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(messageID))
	return hasher.Sum64()%1_000_000 < r.sample
}

func RecordDanmaStage(roomID uint64, messageID, stage string, at time.Time) {
	RecordDanmaStageFields(roomID, messageID, stage, at, nil)
}

func ShouldTraceDanma(roomID uint64, messageID string) bool {
	recorder := active.Load()
	return recorder != nil && recorder.selected(roomID, messageID)
}

func RecordDanmaStageFields(roomID uint64, messageID, stage string, at time.Time, fields map[string]any) {
	recorder := active.Load()
	if recorder == nil || !recorder.selected(roomID, messageID) {
		return
	}
	event := DanmaTraceEvent{At: at.UTC(), UnixNano: at.UnixNano(), RoomID: roomID, MessageID: messageID, Stage: stage, Fields: fields}
	select {
	case recorder.events <- event:
	default:
		recorder.dropped.Add(1)
	}
}

func DanmaTraceMetrics() DanmaTraceSnapshot {
	recorder := active.Load()
	if recorder == nil {
		return DanmaTraceSnapshot{}
	}
	return DanmaTraceSnapshot{Enabled: true, Queued: len(recorder.events), Dropped: recorder.dropped.Load(), Written: recorder.written.Load()}
}
