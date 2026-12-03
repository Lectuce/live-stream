package aireview

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"live-stream/internal/model"
)

type ReviewInput struct {
	VideoID         uint64
	Title           string
	Description     string
	Category        string
	DurationMS      uint64
	Frames          [][]byte
	TriggerSource   string
	ReportReason    string
	AuthorPublished int64
}

type PostReviewInput struct {
	PostID        uint64
	Content       string
	Images        [][]byte
	TriggerSource string
	ReportReason  string
}

type CommentReviewInput struct {
	CommentID     uint64
	TargetType    string
	TargetID      uint64
	Content       string
	TriggerSource string
	ReportReason  string
}

type ReviewResult struct {
	Decision   string   `json:"decision"`
	RiskLevel  string   `json:"risk_level"`
	Confidence float64  `json:"confidence"`
	RiskTags   []string `json:"risk_tags,omitempty"`
	Reason     string   `json:"reason"`
}

type VideoReviewer interface {
	ReviewVideo(ctx context.Context, input ReviewInput) (ReviewResult, error)
}

type PostReviewer interface {
	ReviewPost(ctx context.Context, input PostReviewInput) (ReviewResult, error)
}

type CommentReviewer interface {
	ReviewComment(ctx context.Context, input CommentReviewInput) (ReviewResult, error)
}

var moderationSystemPrompt = []anthropic.TextBlockParam{
	{
		Text: `你是一个严格且公正的视频社区内容安全审核员。你需要结合视频抽帧画面、标题、分类、简介及触发来源判断稿件风险等级并给出处置建议。
分级审核标准：
1. 明显违规（色情低俗、暴力血腥、赌博诈骗、违法违禁、恶意广告引流等）：decision="rejected"，risk_level="high"。
2. 画面模糊、信息不足、疑似擦边、争议敏感题材或举报复审难以确认：decision="uncertain"，risk_level="medium"（将转交人工专审通道）。
3. 内容正常健康、无安全风险的合规投稿：decision="approved"，risk_level="low"。

你必须只输出一个合法 JSON 对象，不要包含 Markdown 代码块或任何额外说明，格式如下：
{"decision":"approved|rejected|uncertain","risk_level":"low|medium|high","confidence":0.95,"risk_tags":[],"reason":"简明中文审核理由"}`,
	},
}

var postModerationSystemPrompt = []anthropic.TextBlockParam{
	{
		Text: `你是一个严格且公正的社区图文动态审核员。你需要结合动态配图与文字内容判断是否存在安全风险并给出处置建议。
分级审核标准：
1. 明显违规（色情低俗、暴力血腥、赌博诈骗、违法违禁、恶意广告引流等）：decision="rejected"，risk_level="high"。
2. 图片模糊、语境不明、疑似擦边、争议敏感题材或举报复审难以确认：decision="uncertain"，risk_level="medium"（将转交人工核查）。
3. 内容健康正常、无安全风险：decision="approved"，risk_level="low"。

你必须只输出一个合法 JSON 对象，不要包含 Markdown 代码块或任何额外说明，格式如下：
{"decision":"approved|rejected|uncertain","risk_level":"low|medium|high","confidence":0.95,"risk_tags":[],"reason":"简明中文审核理由"}`,
	},
}

var commentModerationSystemPrompt = []anthropic.TextBlockParam{
	{
		Text: `你是一个严格且公正的社区评论内容审核员。你需要判断评论正文是否存在安全与社区秩序风险。
分级审核标准：
1. 明显违规（涉黄低俗、暴力恐吓、赌博诈骗、违法违禁、垃圾引流广告、严重人身攻击辱骂）：decision="rejected"，risk_level="high"。
2. 语境模糊、谐音梗疑似擦边、争议引战难以直接判定：decision="uncertain"，risk_level="medium"（将转交人工审核）。
3. 正常讨论、夸赞、提问、吐槽等合规评论：decision="approved"，risk_level="low"。

你必须只输出一个合法 JSON 对象，不要包含 Markdown 代码块或任何额外说明，格式如下：
{"decision":"approved|rejected|uncertain","risk_level":"low|medium|high","confidence":0.95,"risk_tags":[],"reason":"简明中文审核理由"}`,
	},
}

type AnthropicReviewer struct {
	client        anthropic.Client
	primaryModel  string
	fallbackModel string
	maxRetries    int
	timeout       time.Duration
}

// NewAnthropicReviewer constructs a multimodal reviewer using anthropic-sdk-go
// with optional custom BaseURL and fallback model switching.
func NewAnthropicReviewer(cfg model.AIReviewConfig) (*AnthropicReviewer, error) {
	return NewAnthropicReviewerWithOptions(cfg)
}

// NewAnthropicReviewerWithOptions constructs a multimodal reviewer with extra SDK request options (e.g. custom HTTP client for tests).
func NewAnthropicReviewerWithOptions(cfg model.AIReviewConfig, extraOpts ...option.RequestOption) (*AnthropicReviewer, error) {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil, errors.New("ai review api key is empty")
	}
	opts := []option.RequestOption{
		option.WithAPIKey(cfg.APIKey),
		option.WithMaxRetries(0),
	}
	if strings.TrimSpace(cfg.BaseURL) != "" {
		opts = append(opts, option.WithBaseURL(strings.TrimSpace(cfg.BaseURL)))
	}
	opts = append(opts, extraOpts...)
	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	retries := cfg.MaxRetries
	if retries <= 0 {
		retries = 3
	}
	primary := strings.TrimSpace(cfg.Model)
	if primary == "" {
		primary = "claude-sonnet-4-5"
	}
	return &AnthropicReviewer{
		client:        anthropic.NewClient(opts...),
		primaryModel:  primary,
		fallbackModel: strings.TrimSpace(cfg.FallbackModel),
		maxRetries:    retries,
		timeout:       timeout,
	}, nil
}

func (r *AnthropicReviewer) ReviewVideo(ctx context.Context, input ReviewInput) (ReviewResult, error) {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(input.Frames)+1)
	for _, frame := range input.Frames {
		encoded := base64.StdEncoding.EncodeToString(frame)
		blocks = append(blocks, anthropic.NewImageBlockBase64("image/jpeg", encoded))
	}
	trigger := strings.TrimSpace(input.TriggerSource)
	if trigger == "" {
		trigger = "upload"
	}
	reportLine := ""
	if strings.TrimSpace(input.ReportReason) != "" {
		reportLine = fmt.Sprintf("\n用户举报/巡查摘要: %s", strings.TrimSpace(input.ReportReason))
	}
	promptText := fmt.Sprintf(
		"请审核以下视频投稿：\n视频ID: %d\n触发环节: %s\n分区: %s\n作者已发布稿件数: %d\n时长(秒): %.1f\n标题: %s\n简介: %s%s\n抽帧数: %d\n请给出 JSON 审核结果。",
		input.VideoID,
		trigger,
		input.Category,
		input.AuthorPublished,
		float64(input.DurationMS)/1000.0,
		input.Title,
		input.Description,
		reportLine,
		len(input.Frames),
	)
	blocks = append(blocks, anthropic.NewTextBlock(promptText))
	return r.reviewMultimodal(ctx, moderationSystemPrompt, blocks)
}

func (r *AnthropicReviewer) ReviewPost(ctx context.Context, input PostReviewInput) (ReviewResult, error) {
	blocks := make([]anthropic.ContentBlockParamUnion, 0, len(input.Images)+1)
	for _, img := range input.Images {
		encoded := base64.StdEncoding.EncodeToString(img)
		blocks = append(blocks, anthropic.NewImageBlockBase64("image/jpeg", encoded))
	}
	trigger := strings.TrimSpace(input.TriggerSource)
	if trigger == "" {
		trigger = "publish"
	}
	reportLine := ""
	if strings.TrimSpace(input.ReportReason) != "" {
		reportLine = fmt.Sprintf("\n用户举报/巡查摘要: %s", strings.TrimSpace(input.ReportReason))
	}
	promptText := fmt.Sprintf(
		"请审核以下图文动态：\n动态ID: %d\n触发环节: %s\n配图数: %d\n正文: %s%s\n请给出 JSON 审核结果。",
		input.PostID,
		trigger,
		len(input.Images),
		input.Content,
		reportLine,
	)
	blocks = append(blocks, anthropic.NewTextBlock(promptText))
	return r.reviewMultimodal(ctx, postModerationSystemPrompt, blocks)
}

func (r *AnthropicReviewer) ReviewComment(ctx context.Context, input CommentReviewInput) (ReviewResult, error) {
	trigger := strings.TrimSpace(input.TriggerSource)
	if trigger == "" {
		trigger = "create"
	}
	reportLine := ""
	if strings.TrimSpace(input.ReportReason) != "" {
		reportLine = fmt.Sprintf("\n用户举报/巡查摘要: %s", strings.TrimSpace(input.ReportReason))
	}
	promptText := fmt.Sprintf(
		"请审核以下评论：\n评论ID: %d\n所属内容: %s #%d\n触发环节: %s\n评论正文: %s%s\n请给出 JSON 审核结果。",
		input.CommentID,
		input.TargetType,
		input.TargetID,
		trigger,
		input.Content,
		reportLine,
	)
	blocks := []anthropic.ContentBlockParamUnion{anthropic.NewTextBlock(promptText)}
	return r.reviewMultimodal(ctx, commentModerationSystemPrompt, blocks)
}

func (r *AnthropicReviewer) reviewMultimodal(ctx context.Context, systemPrompt []anthropic.TextBlockParam, blocks []anthropic.ContentBlockParamUnion) (ReviewResult, error) {
	reqMessages := []anthropic.MessageParam{
		anthropic.NewUserMessage(blocks...),
	}
	msg, err := r.callWithRetry(ctx, systemPrompt, reqMessages)
	if err != nil {
		return ReviewResult{}, err
	}
	var textParts []string
	for _, block := range msg.Content {
		if tb, ok := block.AsAny().(anthropic.TextBlock); ok {
			textParts = append(textParts, tb.Text)
		}
	}
	return parseModerationResponse(strings.Join(textParts, "\n"))
}

func (r *AnthropicReviewer) callWithRetry(ctx context.Context, systemPrompt []anthropic.TextBlockParam, messages []anthropic.MessageParam) (*anthropic.Message, error) {
	currentModel := r.primaryModel
	consecutiveOverload := 0
	var lastErr error

	for attempt := 0; attempt < r.maxRetries; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, r.timeout)
		resp, err := r.client.Messages.New(reqCtx, anthropic.MessageNewParams{
			Model:     anthropic.Model(currentModel),
			MaxTokens: 512,
			System:    systemPrompt,
			Messages:  messages,
		})
		cancel()
		if err == nil {
			return resp, nil
		}
		lastErr = err

		var apiErr *anthropic.Error
		if !errors.As(err, &apiErr) {
			return nil, err
		}
		errType := apiErr.Type()
		isRateLimit := errType == anthropic.ErrorTypeRateLimitError
		isOverloaded := errType == anthropic.ErrorTypeOverloadedError
		if !isRateLimit && !isOverloaded {
			return nil, err
		}
		if isOverloaded {
			consecutiveOverload++
			if consecutiveOverload >= 2 && r.fallbackModel != "" {
				currentModel = r.fallbackModel
			}
		}

		if attempt == r.maxRetries-1 {
			break
		}
		delay := retryDelay(attempt)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, fmt.Errorf("anthropic moderation retries exhausted: %w", lastErr)
}

func retryDelay(attempt int) time.Duration {
	baseMs := math.Min(500*math.Pow(2, float64(attempt)), 10000)
	base := time.Duration(baseMs) * time.Millisecond
	jitter := time.Duration(rand.Float64() * float64(base) * 0.25)
	return base + jitter
}

func parseModerationResponse(raw string) (ReviewResult, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ReviewResult{}, errors.New("empty moderation response")
	}
	if start := strings.Index(trimmed, "{"); start >= 0 {
		if end := strings.LastIndex(trimmed, "}"); end > start {
			trimmed = trimmed[start : end+1]
		}
	}
	var res ReviewResult
	if err := json.Unmarshal([]byte(trimmed), &res); err != nil {
		return ReviewResult{}, fmt.Errorf("decode moderation json: %w", err)
	}
	res.Decision = strings.ToLower(strings.TrimSpace(res.Decision))
	res.RiskLevel = strings.ToLower(strings.TrimSpace(res.RiskLevel))
	res.Reason = strings.TrimSpace(res.Reason)
	if res.Decision != "approved" && res.Decision != "rejected" && res.Decision != "uncertain" {
		return ReviewResult{}, fmt.Errorf("invalid moderation decision: %q", res.Decision)
	}
	if res.RiskLevel != "low" && res.RiskLevel != "medium" && res.RiskLevel != "high" {
		switch res.Decision {
		case "rejected":
			res.RiskLevel = "high"
		case "uncertain":
			res.RiskLevel = "medium"
		default:
			res.RiskLevel = "low"
		}
	}
	if math.IsNaN(res.Confidence) || math.IsInf(res.Confidence, 0) || res.Confidence < 0 || res.Confidence > 1 {
		return ReviewResult{}, fmt.Errorf("invalid moderation confidence: %v", res.Confidence)
	}
	runes := []rune(res.Reason)
	if len(runes) > 900 {
		res.Reason = string(runes[:900])
	}
	return res, nil
}
