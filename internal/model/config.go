package model

type Config struct {
	Mysql       MySQLConfig       `yaml:"mysql" mapstructure:"mysql"`
	Redis       RedisConfig       `yaml:"redis" mapstructure:"redis"`
	Kafka       KafkaConfig       `yaml:"kafka" mapstructure:"kafka"`
	StreamList  StreamListConfig  `yaml:"stream_list" mapstructure:"stream_list"`
	Server      ServerConfig      `yaml:"server" mapstructure:"server"`
	Danmaku     DanmakuConfig     `yaml:"danmaku" mapstructure:"danmaku"`
	AIReview    AIReviewConfig    `yaml:"ai_review" mapstructure:"ai_review"`
	Diagnostics DiagnosticsConfig `yaml:"diagnostics" mapstructure:"diagnostics"`
}

type AIReviewConfig struct {
	Enabled                bool     `yaml:"enabled" mapstructure:"enabled"`
	APIKey                 string   `yaml:"api_key" mapstructure:"api_key"`
	BaseURL                string   `yaml:"base_url" mapstructure:"base_url"`
	Model                  string   `yaml:"model" mapstructure:"model"`
	FallbackModel          string   `yaml:"fallback_model" mapstructure:"fallback_model"`
	RuleVersion            string   `yaml:"rule_version" mapstructure:"rule_version"`
	Workers                int      `yaml:"workers" mapstructure:"workers"`
	MaxFrames              int      `yaml:"max_frames" mapstructure:"max_frames"`
	TimeoutSeconds         int      `yaml:"timeout_seconds" mapstructure:"timeout_seconds"`
	PollMilliseconds       int      `yaml:"poll_milliseconds" mapstructure:"poll_milliseconds"`
	MaxRetries             int      `yaml:"max_retries" mapstructure:"max_retries"`
	PassConfidence         float64  `yaml:"pass_confidence" mapstructure:"pass_confidence"`
	RejectConfidence       float64  `yaml:"reject_confidence" mapstructure:"reject_confidence"`
	SweepIntervalSeconds   int      `yaml:"sweep_interval_seconds" mapstructure:"sweep_interval_seconds"`
	PendingAfterSeconds    int      `yaml:"pending_after_seconds" mapstructure:"pending_after_seconds"`
	FailedRetrySeconds     int      `yaml:"failed_retry_seconds" mapstructure:"failed_retry_seconds"`
	RescanPublishedEnabled bool     `yaml:"rescan_published_enabled" mapstructure:"rescan_published_enabled"`
	SensitiveCategories    []string `yaml:"sensitive_categories" mapstructure:"sensitive_categories"`
	NewAuthorReviewCount   int      `yaml:"new_author_review_count" mapstructure:"new_author_review_count"`
}

type DiagnosticsConfig struct {
	DanmaTrace DanmaTraceConfig `yaml:"danma_trace" mapstructure:"danma_trace"`
}

// DanmaTraceConfig controls an opt-in JSONL trace used to correlate one
// danmaku across the WebSocket, Kafka, Redis and Hub stages. It is disabled in
// normal capacity runs because high-cardinality identifiers do not belong in
// the regular metrics endpoint.
type DanmaTraceConfig struct {
	Enabled          bool   `yaml:"enabled" mapstructure:"enabled"`
	Path             string `yaml:"path" mapstructure:"path"`
	SamplePerMillion int    `yaml:"sample_per_million" mapstructure:"sample_per_million"`
	BufferSize       int    `yaml:"buffer_size" mapstructure:"buffer_size"`
	RoomID           uint64 `yaml:"room_id" mapstructure:"room_id"`
}

type DeliveryConfig struct {
	Batching                bool `mapstructure:"batching"`
	Compression             bool `mapstructure:"compression"`
	FairScheduling          bool `mapstructure:"fair_scheduling"`
	SharedWriters           bool `mapstructure:"shared_writers"`
	WriterWorkers           int  `mapstructure:"writer_workers"`
	WriterQuantum           int  `mapstructure:"writer_quantum"`
	WriteTimeoutMS          int  `mapstructure:"write_timeout_ms"`
	WindowMS                int  `mapstructure:"window_ms"`
	MaxMessages             int  `mapstructure:"max_messages"`
	MaxBytes                int  `mapstructure:"max_bytes"`
	CompressBytes           int  `mapstructure:"compress_bytes"`
	QueueBytes              int  `mapstructure:"queue_bytes"`
	QueueAgeMS              int  `mapstructure:"queue_age_ms"`
	SubscriberDecoupling    bool `mapstructure:"subscriber_decoupling"`
	SubscriberQueueCapacity int  `mapstructure:"subscriber_queue_capacity"`
	SubscriberQueueBytes    int  `mapstructure:"subscriber_queue_bytes"`
	RoomStreamEnabled       bool `mapstructure:"room_stream_enabled"`
	RoomStreamBatches       int  `mapstructure:"room_stream_batches"`
	RoomStreamBytes         int  `mapstructure:"room_stream_bytes"`
	StreamIdleWindowMS      int  `mapstructure:"stream_idle_window_ms"`
	StreamMinWindowMS       int  `mapstructure:"stream_min_window_ms"`
	StreamMaxWindowMS       int  `mapstructure:"stream_max_window_ms"`
	ReactorEnabled          bool `mapstructure:"reactor_enabled"`
	ReactorWorkers          int  `mapstructure:"reactor_workers"`
}

type DanmakuConfig struct {
	Delivery    DeliveryConfig    `mapstructure:"delivery"`
	Replay      ReplayConfig      `yaml:"replay" mapstructure:"replay"`
	RecentCache RecentCacheConfig `yaml:"recent_cache" mapstructure:"recent_cache"`
	History     HistoryConfig     `yaml:"history" mapstructure:"history"`
	HotRoom     HotRoomConfig     `yaml:"hot_room" mapstructure:"hot_room"`
	HotRanking  HotRankingConfig  `yaml:"hot_ranking" mapstructure:"hot_ranking"`
	SlowClient  SlowClientConfig  `yaml:"slow_client" mapstructure:"slow_client"`
	Like        LikeConfig        `yaml:"like" mapstructure:"like"`
}

type HistoryConfig struct {
	MaxItems int `yaml:"max_items" mapstructure:"max_items"`
}

type LikeConfig struct {
	MaxPerSecond             int `yaml:"max_per_second" mapstructure:"max_per_second"`
	ReconcileIntervalSeconds int `yaml:"reconcile_interval_seconds" mapstructure:"reconcile_interval_seconds"`
	BatchSize                int `yaml:"batch_size" mapstructure:"batch_size"`
	BatchWaitMilliseconds    int `yaml:"batch_wait_milliseconds" mapstructure:"batch_wait_milliseconds"`
	IdempotencyTTLSeconds    int `yaml:"idempotency_ttl_seconds" mapstructure:"idempotency_ttl_seconds"`
	ReservationTTLSeconds    int `yaml:"reservation_ttl_seconds" mapstructure:"reservation_ttl_seconds"`
}

type RecentCacheConfig struct {
	Size       int `yaml:"size" mapstructure:"size"`
	TTLSeconds int `yaml:"ttl_seconds" mapstructure:"ttl_seconds"`
}

type HotRoomConfig struct {
	EnterWindows int `yaml:"enter_windows" mapstructure:"enter_windows"`
	ExitWindows  int `yaml:"exit_windows" mapstructure:"exit_windows"`
	HoldSeconds  int `yaml:"hold_seconds" mapstructure:"hold_seconds"`

	AdaptiveSamplingEnabled      bool  `yaml:"adaptive_sampling_enabled" mapstructure:"adaptive_sampling_enabled"`
	OnlineThreshold              int   `yaml:"online_threshold" mapstructure:"online_threshold"`
	MaxFanoutDeliveriesPerSecond int64 `yaml:"max_fanout_deliveries_per_second" mapstructure:"max_fanout_deliveries_per_second"`
	MaxSampleStride              int   `yaml:"max_sample_stride" mapstructure:"max_sample_stride"`
	PresenceIntervalMilliseconds int   `yaml:"presence_interval_milliseconds" mapstructure:"presence_interval_milliseconds"`
}

type HotRankingConfig struct {
	Enabled                           bool    `yaml:"enabled" mapstructure:"enabled"`
	RefreshIntervalMilliseconds       int     `yaml:"refresh_interval_milliseconds" mapstructure:"refresh_interval_milliseconds"`
	MetricBucketTTLSeconds            int     `yaml:"metric_bucket_ttl_seconds" mapstructure:"metric_bucket_ttl_seconds"`
	PresenceTTLSeconds                int     `yaml:"presence_ttl_seconds" mapstructure:"presence_ttl_seconds"`
	MaxLikeContributionsPerUserMinute int     `yaml:"max_like_contributions_per_user_minute" mapstructure:"max_like_contributions_per_user_minute"`
	OnlineWeight                      float64 `yaml:"online_weight" mapstructure:"online_weight"`
	LikeWeight                        float64 `yaml:"like_weight" mapstructure:"like_weight"`
	DanmaWeight                       float64 `yaml:"danma_weight" mapstructure:"danma_weight"`
	FreshnessWeight                   float64 `yaml:"freshness_weight" mapstructure:"freshness_weight"`
	FreshnessDecayMinutes             float64 `yaml:"freshness_decay_minutes" mapstructure:"freshness_decay_minutes"`
}

type SlowClientConfig struct {
	QueueHighWatermarkPercent   int `yaml:"queue_high_watermark_percent" mapstructure:"queue_high_watermark_percent"`
	DisconnectStrikes           int `yaml:"disconnect_strikes" mapstructure:"disconnect_strikes"`
	DisconnectGraceMilliseconds int `yaml:"disconnect_grace_milliseconds" mapstructure:"disconnect_grace_milliseconds"`
}

type ReplayConfig struct {
	MaxInflight         int `yaml:"max_inflight" mapstructure:"max_inflight"`
	MaxInflightPerRoom  int `yaml:"max_inflight_per_room" mapstructure:"max_inflight_per_room"`
	RequestsPerSecond   int `yaml:"requests_per_second" mapstructure:"requests_per_second"`
	Burst               int `yaml:"burst" mapstructure:"burst"`
	TimeoutMilliseconds int `yaml:"timeout_milliseconds" mapstructure:"timeout_milliseconds"`
	MaxPageSize         int `yaml:"max_page_size" mapstructure:"max_page_size"`
	MaxMysqlInflight    int `yaml:"max_mysql_inflight" mapstructure:"max_mysql_inflight"`
}
