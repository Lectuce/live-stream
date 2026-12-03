package aireview

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"time"
)

const maxFrameBytes = 2 << 20

// ExtractVideoFrames samples up to maxFrames evenly spaced JPEG thumbnails
// (scaled to max width 640px) from videoPath using ffmpeg.
func ExtractVideoFrames(ctx context.Context, videoPath string, durationMS uint64, maxFrames int) ([][]byte, error) {
	if maxFrames <= 0 {
		maxFrames = 6
	}
	if maxFrames > 12 {
		maxFrames = 12
	}
	if _, err := os.Stat(videoPath); err != nil {
		return nil, fmt.Errorf("stat video media: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "ai-review-frames-*")
	if err != nil {
		return nil, fmt.Errorf("create temp frame dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	runCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	// Sample evenly across video duration; for very short or unknown-duration
	// clips fall back to selecting key/initial frames cleanly.
	durationSec := float64(durationMS) / 1000.0
	vf := "scale=640:-2"
	if durationSec > 2.0 {
		fps := float64(maxFrames) / durationSec
		if fps < 0.01 {
			fps = 0.01
		}
		vf = fmt.Sprintf("fps=%.4f,scale=640:-2", fps)
	}

	outPattern := filepath.Join(tmpDir, "frame_%03d.jpg")
	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-y",
		"-i", videoPath,
		"-vf", vf,
		"-frames:v", strconv.Itoa(maxFrames),
		"-q:v", "6",
		outPattern,
	}
	cmd := exec.CommandContext(runCtx, "ffmpeg", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, fmt.Errorf("ffmpeg is not installed: %w", err)
		}
		if runCtx.Err() != nil {
			return nil, fmt.Errorf("ffmpeg frame extraction timeout: %w", runCtx.Err())
		}
		return nil, fmt.Errorf("ffmpeg frame extraction failed (%v): %s", err, string(out))
	}

	entries, err := filepath.Glob(filepath.Join(tmpDir, "frame_*.jpg"))
	if err != nil {
		return nil, err
	}
	sort.Strings(entries)
	if len(entries) == 0 {
		return nil, errors.New("no video frames extracted")
	}

	frames := make([][]byte, 0, min(len(entries), maxFrames))
	for i, path := range entries {
		if i >= maxFrames {
			break
		}
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if len(data) == 0 || len(data) > maxFrameBytes {
			continue
		}
		frames = append(frames, data)
	}
	if len(frames) == 0 {
		return nil, errors.New("extracted frames were empty or oversized")
	}
	return frames, nil
}
