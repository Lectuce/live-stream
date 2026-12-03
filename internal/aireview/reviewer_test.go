package aireview

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/anthropics/anthropic-sdk-go/option"
	"live-stream/internal/model"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestCheckTextRules(t *testing.T) {
	t.Setenv("AI_REVIEW_BLOCK_KEYWORDS", "违禁测试词")
	if blocked, _ := CheckTextRules("Go 语言并发实战", "详细讲解 channel"); blocked {
		t.Fatal("normal tech video should not be blocked")
	}
	if blocked, reason := CheckTextRules("最新博彩代理推广", ""); !blocked || reason == "" {
		t.Fatalf("expected built-in blocked rule, got blocked=%v reason=%q", blocked, reason)
	}
	if blocked, _ := CheckTextRules("普通标题", "包含违禁测试词的描述"); !blocked {
		t.Fatal("expected env keyword rule to trigger")
	}
}

func TestParseModerationResponse(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantDec string
		wantErr bool
	}{
		{
			name:    "plain json",
			raw:     `{"decision":"approved","confidence":0.96,"reason":"内容正常"}`,
			wantDec: "approved",
		},
		{
			name:    "graded risk json",
			raw:     `{"decision":"uncertain","risk_level":"medium","confidence":0.65,"risk_tags":["疑似擦边"],"reason":"需人工复审"}`,
			wantDec: "uncertain",
		},
		{
			name:    "fenced json",
			raw:     "```json\n{\"decision\":\"rejected\",\"confidence\":0.91,\"reason\":\"违规广告\"}\n```",
			wantDec: "rejected",
		},
		{
			name:    "invalid decision",
			raw:     `{"decision":"maybe","confidence":0.5,"reason":"x"}`,
			wantErr: true,
		},
		{
			name:    "out of range confidence",
			raw:     `{"decision":"approved","confidence":1.5,"reason":"x"}`,
			wantErr: true,
		},
		{
			name:    "non json",
			raw:     `looks fine to me`,
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := parseModerationResponse(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %+v", res)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Decision != tc.wantDec {
				t.Fatalf("expected decision=%s, got %s", tc.wantDec, res.Decision)
			}
		})
	}
}

func TestAnthropicReviewerMultimodalAndRetryFallback(t *testing.T) {
	var calls atomic.Int32
	var seenModels []string

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		var body struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
				} `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		seenModels = append(seenModels, body.Model)
		if len(body.Messages) != 1 || len(body.Messages[0].Content) != 3 {
			t.Fatalf("expected 2 image blocks + 1 text block, got %+v", body.Messages)
		}
		if body.Messages[0].Content[0].Type != "image" || body.Messages[0].Content[2].Type != "text" {
			t.Fatalf("unexpected content block types: %+v", body.Messages[0].Content)
		}

		w.Header().Set("Content-Type", "application/json")
		if n <= 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}`))
			return
		}
		_, _ = w.Write([]byte(`{
			"id":"msg_1",
			"type":"message",
			"role":"assistant",
			"model":"` + body.Model + `",
			"content":[{"type":"text","text":"{\"decision\":\"approved\",\"confidence\":0.95,\"reason\":\"画面和文案合规\"}"}],
			"stop_reason":"end_turn",
			"usage":{"input_tokens":100,"output_tokens":20}
		}`))
	})

	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}

	reviewer, err := NewAnthropicReviewerWithOptions(model.AIReviewConfig{
		Enabled:        true,
		APIKey:         "test-key",
		BaseURL:        "https://api.example.test",
		Model:          "primary-model",
		FallbackModel:  "fallback-model",
		MaxRetries:     4,
		TimeoutSeconds: 5,
	}, option.WithHTTPClient(httpClient))
	if err != nil {
		t.Fatal(err)
	}

	res, err := reviewer.ReviewVideo(context.Background(), ReviewInput{
		VideoID:     101,
		Title:       "Go 并发编程教程",
		Description: "实战讲解 goroutine",
		Category:    "technology",
		DurationMS:  12000,
		Frames:      [][]byte{[]byte("fake-jpg-1"), []byte("fake-jpg-2")},
	})
	if err != nil {
		t.Fatalf("ReviewVideo error: %v", err)
	}
	if res.Decision != "approved" || res.Confidence < 0.9 || res.Reason == "" {
		t.Fatalf("unexpected review result: %+v", res)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 HTTP calls (2 overloaded retries + 1 success), got %d", calls.Load())
	}
	if len(seenModels) != 3 || seenModels[0] != "primary-model" || seenModels[2] != "fallback-model" {
		t.Fatalf("expected fallback model switch after 2 overloads, got %v", seenModels)
	}
}

func TestAnthropicReviewerPostAndComment(t *testing.T) {
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Type", "application/json")
			_, _ = rec.WriteString(`{
				"id":"msg_2",
				"type":"message",
				"role":"assistant",
				"model":"test-model",
				"content":[{"type":"text","text":"{\"decision\":\"approved\",\"risk_level\":\"low\",\"confidence\":0.97,\"reason\":\"正常内容\"}"}],
				"stop_reason":"end_turn",
				"usage":{"input_tokens":50,"output_tokens":15}
			}`)
			return rec.Result(), nil
		}),
	}
	reviewer, err := NewAnthropicReviewerWithOptions(model.AIReviewConfig{
		Enabled:        true,
		APIKey:         "test-key",
		BaseURL:        "https://api.example.test",
		Model:          "test-model",
		MaxRetries:     2,
		TimeoutSeconds: 5,
	}, option.WithHTTPClient(httpClient))
	if err != nil {
		t.Fatal(err)
	}
	postRes, err := reviewer.ReviewPost(context.Background(), PostReviewInput{
		PostID:  11,
		Content: "今日分享",
		Images:  [][]byte{[]byte("fake-jpg")},
	})
	if err != nil || postRes.Decision != "approved" || postRes.RiskLevel != "low" {
		t.Fatalf("unexpected post review result: %+v err=%v", postRes, err)
	}
	commentRes, err := reviewer.ReviewComment(context.Background(), CommentReviewInput{
		CommentID:  22,
		TargetType: "video",
		TargetID:   9,
		Content:    "讲得很清晰",
	})
	if err != nil || commentRes.Decision != "approved" || commentRes.RiskLevel != "low" {
		t.Fatalf("unexpected comment review result: %+v err=%v", commentRes, err)
	}
}
