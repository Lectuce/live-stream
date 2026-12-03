package config

import (
	"fmt"
	"live-stream/internal/model"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/viper"
)

var GlobalConfig *model.Config

// 寻找go mod根目录
func findProjectRoot() string {
	dir, err := os.Getwd()
	if err != nil {
		panic(fmt.Errorf("can not find go.mod: %v", err))
	}
	for {
		modPath := filepath.Join(dir, "go.mod")
		if _, err := os.Stat(modPath); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			panic(fmt.Errorf("can not find go.mod: %v", err))
		}
		dir = parent
	}
}

func LoadConfig() *model.Config {
	if GlobalConfig != nil {
		return GlobalConfig
	}
	root := findProjectRoot()
	configPath := filepath.Join(root, "config", "config.yaml")
	v := viper.New()
	v.SetConfigFile(configPath)
	v.SetDefault("mysql.max_open_connections", 80)
	v.SetDefault("mysql.max_idle_connections", 32)
	v.SetDefault("mysql.connection_max_lifetime_seconds", 600)
	v.SetDefault("mysql.connection_max_idle_seconds", 180)
	v.SetDefault("redis.pool_size", 128)
	v.SetDefault("redis.min_idle_conns", 32)
	v.SetDefault("danmaku.hot_room.enter_windows", 3)
	v.SetDefault("danmaku.hot_room.exit_windows", 5)
	v.SetDefault("danmaku.hot_room.hold_seconds", 10)

	v.SetDefault("danmaku.replay.max_inflight", 8)
	v.SetDefault("danmaku.replay.max_inflight_per_room", 4)
	v.SetDefault("danmaku.replay.requests_per_second", 64)
	v.SetDefault("danmaku.replay.burst", 16)
	v.SetDefault("danmaku.replay.timeout_milliseconds", 1000)
	v.SetDefault("danmaku.replay.max_page_size", 200)
	v.SetDefault("danmaku.replay.max_mysql_inflight", 2)

	v.SetDefault("danmaku.recent_cache.size", 1000)
	v.SetDefault("danmaku.recent_cache.ttl_seconds", 300)
	v.SetDefault("danmaku.history.max_items", 500)
	v.SetDefault("danmaku.hot_room.adaptive_sampling_enabled", true)
	v.SetDefault("danmaku.hot_room.online_threshold", 5000)
	v.SetDefault("danmaku.hot_room.max_fanout_deliveries_per_second", 150000)
	v.SetDefault("danmaku.hot_room.max_sample_stride", 16)
	v.SetDefault("danmaku.hot_room.presence_interval_milliseconds", 1000)
	v.SetDefault("danmaku.hot_ranking.enabled", true)
	v.SetDefault("danmaku.hot_ranking.refresh_interval_milliseconds", 3000)
	v.SetDefault("danmaku.hot_ranking.metric_bucket_ttl_seconds", 180)
	v.SetDefault("danmaku.hot_ranking.presence_ttl_seconds", 10)
	v.SetDefault("danmaku.hot_ranking.max_like_contributions_per_user_minute", 10)
	v.SetDefault("danmaku.hot_ranking.online_weight", 3.0)
	v.SetDefault("danmaku.hot_ranking.like_weight", 2.0)
	v.SetDefault("danmaku.hot_ranking.danma_weight", 1.0)
	v.SetDefault("danmaku.hot_ranking.freshness_weight", 1.0)
	v.SetDefault("danmaku.hot_ranking.freshness_decay_minutes", 30.0)
	v.SetDefault("danmaku.slow_client.queue_high_watermark_percent", 75)
	v.SetDefault("danmaku.slow_client.disconnect_strikes", 100)
	v.SetDefault("danmaku.slow_client.disconnect_grace_milliseconds", 5000)
	v.SetDefault("danmaku.like.max_per_second", 10)
	v.SetDefault("danmaku.like.reconcile_interval_seconds", 30)
	v.SetDefault("danmaku.like.batch_size", 100)
	v.SetDefault("danmaku.like.batch_wait_milliseconds", 200)
	v.SetDefault("danmaku.like.idempotency_ttl_seconds", 86400)
	v.SetDefault("danmaku.like.reservation_ttl_seconds", 60)
	v.SetDefault("danmaku.delivery.subscriber_queue_capacity", 1024)
	v.SetDefault("danmaku.delivery.subscriber_queue_bytes", 16777216)
	v.SetDefault("danmaku.delivery.subscriber_decoupling", false)
	v.SetDefault("danmaku.delivery.shared_writers", false)
	v.SetDefault("danmaku.delivery.room_stream_enabled", true)
	v.SetDefault("danmaku.delivery.room_stream_batches", 1024)
	v.SetDefault("danmaku.delivery.room_stream_bytes", 16777216)
	v.SetDefault("danmaku.delivery.stream_idle_window_ms", 0)
	v.SetDefault("danmaku.delivery.stream_min_window_ms", 20)
	v.SetDefault("danmaku.delivery.stream_max_window_ms", 150)
	v.SetDefault("danmaku.delivery.reactor_enabled", true)
	v.SetDefault("danmaku.delivery.reactor_workers", 0)
	v.SetDefault("diagnostics.danma_trace.enabled", false)
	v.SetDefault("diagnostics.danma_trace.path", "test-results/danma-trace.jsonl")
	v.SetDefault("diagnostics.danma_trace.sample_per_million", 10000)
	v.SetDefault("diagnostics.danma_trace.buffer_size", 4096)
	v.SetDefault("diagnostics.danma_trace.room_id", 0)
	v.SetDefault("server.cookie_secure", false)
	v.SetDefault("server.cookie_same_site", "lax")
	v.SetDefault("ai_review.enabled", false)
	v.SetDefault("ai_review.model", "claude-sonnet-4-5")
	v.SetDefault("ai_review.rule_version", "v1")
	v.SetDefault("ai_review.workers", 2)
	v.SetDefault("ai_review.max_frames", 6)
	v.SetDefault("ai_review.timeout_seconds", 30)
	v.SetDefault("ai_review.poll_milliseconds", 1000)
	v.SetDefault("ai_review.max_retries", 3)
	v.SetDefault("ai_review.pass_confidence", 0.90)
	v.SetDefault("ai_review.reject_confidence", 0.85)
	v.SetDefault("ai_review.sweep_interval_seconds", 30)
	v.SetDefault("ai_review.pending_after_seconds", 30)
	v.SetDefault("ai_review.failed_retry_seconds", 300)
	v.SetDefault("ai_review.rescan_published_enabled", false)
	v.SetDefault("ai_review.new_author_review_count", 0)
	err := v.ReadInConfig()
	if err != nil {
		panic(fmt.Errorf("fatal error config file: %w", err))
	}
	var cfg model.Config
	err = v.Unmarshal(&cfg)
	if err != nil {
		panic(fmt.Errorf("unable to decode into struct, %v", err))
	}
	GlobalConfig = &cfg
	return GlobalConfig
}

func envPositiveInt(key string, fallback int) int {
	if raw := os.Getenv(key); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

// ReplaySettings supplies positive defaults for programmatic configurations too.
func ReplaySettings() model.ReplayConfig {
	var c model.ReplayConfig
	if GlobalConfig != nil {
		c = GlobalConfig.Danmaku.Replay
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 8
	}
	if c.MaxInflightPerRoom <= 0 {
		c.MaxInflightPerRoom = 4
	}
	if c.RequestsPerSecond <= 0 {
		c.RequestsPerSecond = 64
	}
	if c.Burst <= 0 {
		c.Burst = 16
	}
	if c.TimeoutMilliseconds <= 0 {
		c.TimeoutMilliseconds = 1000
	}
	if c.MaxPageSize <= 0 {
		c.MaxPageSize = 200
	}
	if c.MaxMysqlInflight <= 0 {
		c.MaxMysqlInflight = 2
	}
	c.MaxInflight = envPositiveInt("REPLAY_MAX_INFLIGHT", c.MaxInflight)
	c.MaxInflightPerRoom = envPositiveInt("REPLAY_MAX_INFLIGHT_PER_ROOM", c.MaxInflightPerRoom)
	c.RequestsPerSecond = envPositiveInt("REPLAY_RPS", c.RequestsPerSecond)
	c.Burst = envPositiveInt("REPLAY_BURST", c.Burst)
	c.TimeoutMilliseconds = envPositiveInt("REPLAY_TIMEOUT_MS", c.TimeoutMilliseconds)
	c.MaxMysqlInflight = envPositiveInt("REPLAY_MAX_MYSQL_INFLIGHT", c.MaxMysqlInflight)

	return c
}

func firstNonEmptyEnv(keys ...string) string {
	for _, key := range keys {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

// AIReviewSettings merges config.yaml defaults with environment overrides,
// matching agent-claude-code's API_KEY / BASE_URL / MODEL conventions as well as
// AI_REVIEW_* and ANTHROPIC_* environment variables.
func AIReviewSettings() model.AIReviewConfig {
	var c model.AIReviewConfig
	if GlobalConfig != nil {
		c = GlobalConfig.AIReview
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv("AI_REVIEW_ENABLED"))); raw != "" {
		c.Enabled = raw == "1" || raw == "true" || raw == "yes"
	}
	if v := firstNonEmptyEnv("AI_REVIEW_API_KEY", "API_KEY", "ANTHROPIC_API_KEY"); v != "" {
		c.APIKey = v
	}
	if v := firstNonEmptyEnv("AI_REVIEW_BASE_URL", "BASE_URL", "ANTHROPIC_BASE_URL"); v != "" {
		c.BaseURL = v
	}
	if v := firstNonEmptyEnv("AI_REVIEW_MODEL", "MODEL"); v != "" {
		c.Model = v
	}
	if v := firstNonEmptyEnv("AI_REVIEW_FALLBACK_MODEL", "FALLBACK_MODEL"); v != "" {
		c.FallbackModel = v
	}
	if v := strings.TrimSpace(os.Getenv("AI_REVIEW_RULE_VERSION")); v != "" {
		c.RuleVersion = v
	}
	if c.RuleVersion == "" {
		c.RuleVersion = "v1"
	}
	if raw := strings.ToLower(strings.TrimSpace(os.Getenv("AI_REVIEW_RESCAN_PUBLISHED"))); raw != "" {
		c.RescanPublishedEnabled = raw == "1" || raw == "true" || raw == "yes"
	}
	if raw := strings.TrimSpace(os.Getenv("AI_REVIEW_SENSITIVE_CATEGORIES")); raw != "" {
		c.SensitiveCategories = nil
		for _, part := range strings.Split(raw, ",") {
			if s := strings.TrimSpace(part); s != "" {
				c.SensitiveCategories = append(c.SensitiveCategories, s)
			}
		}
	}
	if c.Model == "" {
		c.Model = "claude-sonnet-4-5"
	}
	if c.Workers <= 0 {
		c.Workers = 2
	}
	if c.MaxFrames <= 0 {
		c.MaxFrames = 6
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = 30
	}
	if c.PollMilliseconds <= 0 {
		c.PollMilliseconds = 1000
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 3
	}
	if c.PassConfidence <= 0 || c.PassConfidence > 1 {
		c.PassConfidence = 0.90
	}
	if c.RejectConfidence <= 0 || c.RejectConfidence > 1 {
		c.RejectConfidence = 0.85
	}
	if c.SweepIntervalSeconds <= 0 {
		c.SweepIntervalSeconds = 30
	}
	if c.PendingAfterSeconds < 0 {
		c.PendingAfterSeconds = 0
	}
	if raw := strings.TrimSpace(os.Getenv("AI_REVIEW_PENDING_AFTER_SECONDS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			c.PendingAfterSeconds = n
		}
	}
	if c.FailedRetrySeconds <= 0 {
		c.FailedRetrySeconds = 300
	}
	c.Workers = envPositiveInt("AI_REVIEW_WORKERS", c.Workers)
	c.MaxFrames = envPositiveInt("AI_REVIEW_MAX_FRAMES", c.MaxFrames)
	c.TimeoutSeconds = envPositiveInt("AI_REVIEW_TIMEOUT_SECONDS", c.TimeoutSeconds)
	c.SweepIntervalSeconds = envPositiveInt("AI_REVIEW_SWEEP_INTERVAL_SECONDS", c.SweepIntervalSeconds)
	c.FailedRetrySeconds = envPositiveInt("AI_REVIEW_FAILED_RETRY_SECONDS", c.FailedRetrySeconds)
	if raw := strings.TrimSpace(os.Getenv("AI_REVIEW_NEW_AUTHOR_VIDEOS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			c.NewAuthorReviewCount = n
		}
	}
	return c
}
