package kafka

import (
	"testing"
	"time"

	"live-stream/internal/model"
)

func TestCommentCreateWireSerializationPreservesRequestID(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	in := model.Comment{
		ID:          99887766,
		VideoID:     7,
		TargetType:  "video",
		TargetID:    7,
		UserID:      9,
		RequestID:   "req-preserve-123",
		Content:     "hello world",
		CreatedAt:   now,
		Version:     1,
		AuditStatus: "pending",
	}
	raw, err := encodeCommentCreateWire(in)
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	out, err := decodeCommentCreateWire(raw)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if out.ID != in.ID || out.RequestID != in.RequestID || out.UserID != in.UserID || out.Content != in.Content {
		t.Fatalf("wire roundtrip mismatch: got=%+v want=%+v", out, in)
	}
}
