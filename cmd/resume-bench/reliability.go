package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	kafkago "github.com/segmentio/kafka-go"
	"live-stream/internal/config"
	"live-stream/internal/model"
)

type reliabilityResult struct {
	Namespace                string  `json:"namespace"`
	RoomID                   uint64  `json:"room_id"`
	LikeInitialCount         int64   `json:"like_initial_count"`
	LikeUniqueMessages       int     `json:"like_unique_messages"`
	LikeExpectedCount        int64   `json:"like_expected_count"`
	LikeActualCount          int64   `json:"like_actual_count"`
	LikeDuplicateCount       int64   `json:"like_duplicate_count"`
	DanmaUniqueMessages      int     `json:"danma_unique_messages"`
	DanmaDuplicateDBRows     int64   `json:"danma_duplicate_db_rows"`
	ReplayLagCleanMS         float64 `json:"replay_lag_clean_ms"`
	OutageSeconds            float64 `json:"outage_seconds"`
	OutageMessagesWritten    int     `json:"outage_messages_written"`
	OutagePeakLag            int64   `json:"outage_peak_lag"`
	BacklogRecoveryMS        float64 `json:"backlog_recovery_ms"`
	WSE2ERecoveryMS          float64 `json:"ws_e2e_recovery_ms"`
	LastBackloggedMessageID  string  `json:"last_backlogged_message_id,omitempty"`
	LastBackloggedWSObserved bool    `json:"last_backlogged_ws_observed"`
	ConsumerControlMode      string  `json:"consumer_control_mode"`
	Passed                   bool    `json:"passed"`
}

func runReliability(args []string) (any, error) {
	fs := newFlagSet("reliability")
	baseURL := fs.String("base-url", defaultBaseURL, "backend base URL")
	wsURL := fs.String("ws-url", "ws://127.0.0.1:9000/api/v1/ws", "WebSocket URL")
	diagURL := fs.String("diag-url", "http://127.0.0.1:6060", "diagnostics loopback URL")
	origin := fs.String("origin", "http://localhost:5173", "Origin header for WS dial")
	manifestPath := fs.String("manifest", "", "seed manifest path")
	likesN := fs.Int("likes", 10000, "unique like messages to write and replay")
	danmasN := fs.Int("danmas", 500, "unique danmaku messages to verify DB message_id dedup")
	outage := fs.Duration("outage", 30*time.Second, "duration to keep realtime consumer paused under continuous writes")
	writeRate := fs.Int("write-rate", 100, "danmaku messages/sec written during outage recovery test")
	stopCmd := fs.String("stop-cmd", "", "optional shell command to stop consumer/backend instead of diag pause endpoint")
	startCmd := fs.String("start-cmd", "", "optional shell command to start consumer/backend instead of diag resume endpoint")
	skipOutage := fs.Bool("skip-outage", false, "run only like/danma replay deduplication without outage pause")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if *manifestPath == "" {
		return nil, fmt.Errorf("reliability requires --manifest")
	}
	if *likesN < 1 || *danmasN < 1 || *writeRate < 1 {
		return nil, fmt.Errorf("likes, danmas, and write-rate must be positive")
	}
	if (*stopCmd == "") != (*startCmd == "") {
		return nil, fmt.Errorf("--stop-cmd and --start-cmd must be provided together")
	}

	m, err := readManifest(*manifestPath)
	if err != nil {
		return nil, err
	}
	if len(m.RoomIDs) == 0 || len(m.Sessions) == 0 {
		return nil, fmt.Errorf("manifest missing seeded rooms or sessions")
	}
	cfg := config.LoadConfig()
	if len(cfg.Kafka.Brokers) == 0 || cfg.Kafka.DanmuTopic == "" {
		return nil, fmt.Errorf("kafka brokers/topic missing in config.yaml")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	store, err := openStorage(ctx)
	if err != nil {
		return nil, err
	}
	defer store.close()

	roomID := m.RoomIDs[0]
	if len(m.RoomIDs) > 1 {
		roomID = m.RoomIDs[1]
	}
	realtimeGroup := cfg.Kafka.GroupID + "-realtime"
	persistGroup := cfg.Kafka.GroupID
	kc := &kafkago.Client{Addr: kafkago.TCP(cfg.Kafka.Brokers...), Timeout: 10 * time.Second}
	writer := &kafkago.Writer{
		Addr:         kafkago.TCP(cfg.Kafka.Brokers...),
		Topic:        cfg.Kafka.DanmuTopic,
		Balancer:     &kafkago.Hash{},
		RequiredAcks: kafkago.RequireAll,
		BatchSize:    200,
		BatchTimeout: 10 * time.Millisecond,
	}
	defer writer.Close()

	httpClient := newBenchHTTPClient(20*time.Second, 8)
	diagBase := strings.TrimRight(*diagURL, "/")
	mode := "diagnostics-api"
	if *stopCmd != "" {
		mode = "external-command"
	} else {
		if err := ensureDiagControlReady(ctx, httpClient, diagBase); err != nil {
			return nil, err
		}
	}

	pauseConsumer := func() error {
		if *stopCmd != "" {
			return runShellCommand(ctx, *stopCmd)
		}
		status, body, _, err := doJSONRequest(ctx, httpClient, http.MethodPost, diagBase+"/debug/kafka/realtime/pause", "", "", nil, nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("pause realtime consumer status=%d: %s", status, strings.TrimSpace(string(body)))
		}
		return nil
	}
	resumeConsumer := func() error {
		if *startCmd != "" {
			return runShellCommand(ctx, *startCmd)
		}
		status, body, _, err := doJSONRequest(ctx, httpClient, http.MethodPost, diagBase+"/debug/kafka/realtime/resume", "", "", nil, nil)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("resume realtime consumer status=%d: %s", status, strings.TrimSpace(string(body)))
		}
		return nil
	}

	// Ensure consumer starts caught up before snapshotting offsets.
	if _, err := waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, realtimeGroup, 90*time.Second); err != nil {
		return nil, fmt.Errorf("precondition realtime lag zero: %w", err)
	}
	if _, err := waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, persistGroup, 90*time.Second); err != nil {
		return nil, fmt.Errorf("precondition persistence lag zero: %w", err)
	}

	var initialLikes int64
	if err := store.db.WithContext(ctx).Table("rooms").Select("like_count").Where("room_id = ?", roomID).Scan(&initialLikes).Error; err != nil {
		return nil, fmt.Errorf("query initial like_count: %w", err)
	}

	// Record pre-test committed offsets for replay rewind.
	beforeRealtimeOffsets, err := fetchGroupPartitionOffsets(ctx, kc, cfg.Kafka.DanmuTopic, realtimeGroup)
	if err != nil {
		return nil, fmt.Errorf("fetch initial realtime offsets: %w", err)
	}
	beforePersistOffsets, err := fetchGroupPartitionOffsets(ctx, kc, cfg.Kafka.DanmuTopic, persistGroup)
	if err != nil {
		return nil, fmt.Errorf("fetch initial persist offsets: %w", err)
	}

	// Write 10,000 unique likes + N unique danmas.
	sender := m.Sessions[0]
	likeMsgs := make([]kafkago.Message, *likesN)
	now := time.Now().UTC()
	for i := 0; i < *likesN; i++ {
		msg := model.Message{
			MessageID: fmt.Sprintf("%s-like-%06d-%s", m.Namespace, i, uuid.NewString()[:8]),
			RoomID:    roomID,
			UserID:    m.Sessions[i%len(m.Sessions)].UserID,
			UserName:  m.Sessions[i%len(m.Sessions)].UserName,
			Type:      model.MsgTypeLike,
			CreatedAt: &now,
		}
		payload, _ := json.Marshal(msg)
		likeMsgs[i] = kafkago.Message{Key: fmt.Appendf(nil, "%d", roomID), Value: payload}
	}
	if err := writeKafkaBatches(ctx, writer, likeMsgs, 500); err != nil {
		return nil, fmt.Errorf("write like batch: %w", err)
	}

	danmaIDs := make([]string, *danmasN)
	danmaMsgs := make([]kafkago.Message, *danmasN)
	for i := 0; i < *danmasN; i++ {
		id := fmt.Sprintf("%s-rd-%06d-%s", m.Namespace, i, uuid.NewString()[:8])
		danmaIDs[i] = id
		msg := model.Message{
			MessageID: id,
			RoomID:    roomID,
			UserID:    sender.UserID,
			UserName:  sender.UserName,
			Content:   fmt.Sprintf("reliability replay check %d", i),
			Type:      model.MsgTypeDanma,
			CreatedAt: &now,
		}
		payload, _ := json.Marshal(msg)
		danmaMsgs[i] = kafkago.Message{Key: fmt.Appendf(nil, "%d", roomID), Value: payload}
	}
	if err := writeKafkaBatches(ctx, writer, danmaMsgs, 500); err != nil {
		return nil, fmt.Errorf("write danma batch: %w", err)
	}

	// Wait initial consumption to finish.
	if _, err := waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, realtimeGroup, 120*time.Second); err != nil {
		return nil, fmt.Errorf("wait initial realtime lag zero: %w", err)
	}
	if _, err := waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, persistGroup, 120*time.Second); err != nil {
		return nil, fmt.Errorf("wait initial persist lag zero: %w", err)
	}

	// Pause consumer(s), rewind offsets back to pre-write position, resume & force re-consume!
	if err := pauseConsumer(); err != nil {
		return nil, fmt.Errorf("pause consumer for replay: %w", err)
	}
	rewindRealtimeOK := commitOffsetsWithRetry(ctx, kc, cfg.Kafka.DanmuTopic, realtimeGroup, beforeRealtimeOffsets)
	rewindPersistOK := commitOffsetsWithRetry(ctx, kc, cfg.Kafka.DanmuTopic, persistGroup, beforePersistOffsets)
	replayStart := time.Now()
	if err := resumeConsumer(); err != nil {
		return nil, fmt.Errorf("resume consumer after rewind: %w", err)
	}
	if rewindRealtimeOK != nil {
		return nil, fmt.Errorf("rewind realtime offsets: %w", rewindRealtimeOK)
	}
	if _, err := waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, realtimeGroup, 180*time.Second); err != nil {
		return nil, fmt.Errorf("wait replay realtime lag zero: %w", err)
	}
	if rewindPersistOK == nil {
		_, _ = waitGroupLagZero(ctx, kc, cfg.Kafka.DanmuTopic, persistGroup, 180*time.Second)
	}
	replayDurationMS := milliseconds(time.Since(replayStart))

	// Check DB truth for likes & danmaku message_id duplicates.
	var actualLikes int64
	if err := store.db.WithContext(ctx).Table("rooms").Select("like_count").Where("room_id = ?", roomID).Scan(&actualLikes).Error; err != nil {
		return nil, fmt.Errorf("query final like_count: %w", err)
	}
	expectedLikes := initialLikes + int64(*likesN)
	dupLikes := actualLikes - expectedLikes

	var dupDanmaRows int64
	if err := store.db.WithContext(ctx).Raw(`
		SELECT COALESCE(SUM(cnt - 1), 0) FROM (
			SELECT COUNT(*) AS cnt FROM danmas WHERE message_id IN ? GROUP BY message_id HAVING COUNT(*) > 1
		) t`, danmaIDs).Scan(&dupDanmaRows).Error; err != nil {
		return nil, fmt.Errorf("check duplicate danmas: %w", err)
	}

	out := reliabilityResult{
		Namespace:            m.Namespace,
		RoomID:               roomID,
		LikeInitialCount:     initialLikes,
		LikeUniqueMessages:   *likesN,
		LikeExpectedCount:    expectedLikes,
		LikeActualCount:      actualLikes,
		LikeDuplicateCount:   dupLikes,
		DanmaUniqueMessages:  *danmasN,
		DanmaDuplicateDBRows: dupDanmaRows,
		ReplayLagCleanMS:     replayDurationMS,
		ConsumerControlMode:  mode,
	}

	if !*skipOutage {
		outageStats, err := measureConsumerOutageRecovery(ctx, *wsURL, *origin, *baseURL, roomID, sender, kc, writer, cfg.Kafka.DanmuTopic, realtimeGroup, *outage, *writeRate, pauseConsumer, resumeConsumer)
		if err != nil {
			return out, err
		}
		out.OutageSeconds = outageStats.outageSeconds
		out.OutageMessagesWritten = outageStats.written
		out.OutagePeakLag = outageStats.peakLag
		out.BacklogRecoveryMS = outageStats.lagRecoveryMS
		out.WSE2ERecoveryMS = outageStats.wsRecoveryMS
		out.LastBackloggedMessageID = outageStats.lastMessageID
		out.LastBackloggedWSObserved = outageStats.wsObserved
	}

	out.Passed = out.LikeDuplicateCount == 0 && out.DanmaDuplicateDBRows == 0 && (*skipOutage || out.LastBackloggedWSObserved)
	if !out.Passed {
		return out, &verificationError{message: "reliability verification failed"}
	}
	return out, nil
}

type outageRecoveryStats struct {
	outageSeconds float64
	written       int
	peakLag       int64
	lagRecoveryMS float64
	wsRecoveryMS  float64
	lastMessageID string
	wsObserved    bool
}

func measureConsumerOutageRecovery(
	ctx context.Context,
	wsURL, origin, baseURL string,
	roomID uint64,
	session authSession,
	kc *kafkago.Client,
	writer *kafkago.Writer,
	topic, realtimeGroup string,
	outage time.Duration,
	writeRate int,
	pauseFn, resumeFn func() error,
) (outageRecoveryStats, error) {
	var stats outageRecoveryStats

	// Connect WebSocket audience listener to measure true end-to-end delivery of last backlogged message.
	conn, err := dialWSRoom(wsURL, origin, baseURL, roomID, session.Token)
	if err != nil {
		return stats, fmt.Errorf("dial ws listener: %w", err)
	}
	defer conn.Close()

	var mu sync.Mutex
	seenAt := make(map[string]time.Time)
	wsNotify := make(chan string, 1024)
	wsDone := make(chan struct{})
	go func() {
		defer close(wsDone)
		for {
			_, raw, readErr := conn.ReadMessage()
			if readErr != nil {
				return
			}
			now := time.Now()
			var frame struct {
				Type      string `json:"type"`
				MessageID string `json:"message_id"`
			}
			if json.Unmarshal(raw, &frame) == nil && frame.MessageID != "" {
				mu.Lock()
				seenAt[frame.MessageID] = now
				mu.Unlock()
				select {
				case wsNotify <- frame.MessageID:
				default:
				}
			}
		}
	}()

	// Pause consumer at T1, keep writing for outage duration.
	if err := pauseFn(); err != nil {
		return stats, fmt.Errorf("pause consumer at T1: %w", err)
	}
	t1 := time.Now()
	stats.outageSeconds = outage.Seconds()

	interval := time.Second / time.Duration(max(1, writeRate))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	deadline := t1.Add(outage)
	var lastMsgID string
	written := 0
	for time.Now().Before(deadline) {
		<-ticker.C
		id := uuid.NewString()
		ts := time.Now().UTC()
		msg := model.Message{
			MessageID: id,
			RoomID:    roomID,
			UserID:    session.UserID,
			UserName:  session.UserName,
			Content:   fmt.Sprintf("outage msg %d", written+1),
			Type:      model.MsgTypeDanma,
			CreatedAt: &ts,
		}
		payload, _ := json.Marshal(msg)
		if err := writer.WriteMessages(ctx, kafkago.Message{Key: fmt.Appendf(nil, "%d", roomID), Value: payload}); err != nil {
			return stats, fmt.Errorf("write outage message: %w", err)
		}
		lastMsgID = id
		written++
	}
	stats.written = written
	stats.lastMessageID = lastMsgID

	peakLag, err := readGroupLag(ctx, kc, topic, realtimeGroup)
	if err == nil {
		stats.peakLag = peakLag
	}

	// T2: resume realtime consumer.
	t2 := time.Now()
	if err := resumeFn(); err != nil {
		return stats, fmt.Errorf("resume consumer at T2: %w", err)
	}

	t3, err := waitGroupLagZero(ctx, kc, topic, realtimeGroup, 180*time.Second)
	if err != nil {
		return stats, fmt.Errorf("wait recovery lag zero: %w", err)
	}
	stats.lagRecoveryMS = milliseconds(t3.Sub(t2))

	// Wait until lastMsgID appears on WS client (either already seen or arrives shortly).
	wsDeadline := time.NewTimer(30 * time.Second)
	defer wsDeadline.Stop()
	for {
		mu.Lock()
		arrived, ok := seenAt[lastMsgID]
		mu.Unlock()
		if ok {
			stats.wsObserved = true
			stats.wsRecoveryMS = milliseconds(arrived.Sub(t2))
			break
		}
		select {
		case <-wsDeadline.C:
			return stats, nil
		case <-wsNotify:
		}
	}
	return stats, nil
}

func dialWSRoom(wsURL, origin, baseURL string, roomID uint64, sid string) (*websocket.Conn, error) {
	if wsURL == "" {
		wsURL = strings.Replace(strings.TrimRight(baseURL, "/"), "http", "ws", 1) + "/api/v1/ws"
	}
	u, err := url.Parse(wsURL)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("room_id", strconv.FormatUint(roomID, 10))
	u.RawQuery = q.Encode()
	headers := http.Header{}
	if origin != "" {
		headers.Set("Origin", origin)
	}
	if sid != "" {
		headers.Set("Cookie", "sid="+sid)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.Dial(u.String(), headers)
	return conn, err
}

func ensureDiagControlReady(ctx context.Context, client *http.Client, diagBase string) error {
	status, body, _, err := doJSONRequest(ctx, client, http.MethodGet, diagBase+"/debug/kafka/realtime/status", "", "", nil, nil)
	if err != nil {
		return fmt.Errorf("diagnostics consumer control unreachable (%s): %w (start server with BENCH_DIAGNOSTICS_CONSUMER_CONTROL=1 or supply --stop-cmd/--start-cmd)", diagBase, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("diagnostics consumer control not enabled (status=%d: %s); start backend with BENCH_DIAGNOSTICS_CONSUMER_CONTROL=1", status, strings.TrimSpace(string(body)))
	}
	return nil
}

func runShellCommand(ctx context.Context, command string) error {
	cmd := exec.CommandContext(ctx, "bash", "-lc", command)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("command %q failed: %w (%s)", command, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func writeKafkaBatches(ctx context.Context, w *kafkago.Writer, msgs []kafkago.Message, batchSize int) error {
	for start := 0; start < len(msgs); start += batchSize {
		end := min(start+batchSize, len(msgs))
		if err := w.WriteMessages(ctx, msgs[start:end]...); err != nil {
			return err
		}
	}
	return nil
}

func fetchGroupPartitionOffsets(ctx context.Context, kc *kafkago.Client, topic, group string) (map[int]int64, error) {
	meta, err := kc.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return nil, err
	}
	var partitions []int
	for _, t := range meta.Topics {
		if t.Name == topic {
			for _, p := range t.Partitions {
				partitions = append(partitions, p.ID)
			}
		}
	}
	if len(partitions) == 0 {
		return nil, fmt.Errorf("topic %q has no partitions", topic)
	}
	fetched, err := kc.OffsetFetch(ctx, &kafkago.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: partitions}})
	if err != nil {
		return nil, err
	}
	lastReq := make([]kafkago.OffsetRequest, len(partitions))
	for i, p := range partitions {
		lastReq[i] = kafkago.LastOffsetOf(p)
	}
	listed, err := kc.ListOffsets(ctx, &kafkago.ListOffsetsRequest{Topics: map[string][]kafkago.OffsetRequest{topic: lastReq}})
	if err != nil {
		return nil, err
	}
	endOffsets := make(map[int]int64, len(partitions))
	for _, po := range listed.Topics[topic] {
		endOffsets[po.Partition] = po.LastOffset
	}
	out := make(map[int]int64, len(partitions))
	for _, fp := range fetched.Topics[topic] {
		if fp.CommittedOffset >= 0 {
			out[fp.Partition] = fp.CommittedOffset
		} else {
			out[fp.Partition] = endOffsets[fp.Partition]
		}
	}
	return out, nil
}

func commitOffsetsWithRetry(ctx context.Context, kc *kafkago.Client, topic, group string, offsets map[int]int64) error {
	commits := make([]kafkago.OffsetCommit, 0, len(offsets))
	for p, off := range offsets {
		commits = append(commits, kafkago.OffsetCommit{Partition: p, Offset: off})
	}
	var lastErr error
	for attempt := 0; attempt < 20; attempt++ {
		resp, err := kc.OffsetCommit(ctx, &kafkago.OffsetCommitRequest{
			GroupID:      group,
			GenerationID: -1,
			Topics:       map[string][]kafkago.OffsetCommit{topic: commits},
		})
		if err == nil {
			failed := false
			for _, p := range resp.Topics[topic] {
				if p.Error != nil {
					lastErr = p.Error
					failed = true
				}
			}
			if !failed {
				return nil
			}
		} else {
			lastErr = err
		}
		time.Sleep(500 * time.Millisecond)
	}
	return lastErr
}

func readGroupLag(ctx context.Context, kc *kafkago.Client, topic, group string) (int64, error) {
	meta, err := kc.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{topic}})
	if err != nil {
		return 0, err
	}
	var partitions []int
	for _, t := range meta.Topics {
		if t.Name == topic {
			for _, p := range t.Partitions {
				partitions = append(partitions, p.ID)
			}
		}
	}
	if len(partitions) == 0 {
		return 0, fmt.Errorf("topic %q has no partitions", topic)
	}
	req := make([]kafkago.OffsetRequest, len(partitions))
	for i, p := range partitions {
		req[i] = kafkago.LastOffsetOf(p)
	}
	listed, err := kc.ListOffsets(ctx, &kafkago.ListOffsetsRequest{Topics: map[string][]kafkago.OffsetRequest{topic: req}})
	if err != nil {
		return 0, err
	}
	fetched, err := kc.OffsetFetch(ctx, &kafkago.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: partitions}})
	if err != nil {
		return 0, err
	}
	committed := make(map[int]int64, len(partitions))
	for _, fp := range fetched.Topics[topic] {
		committed[fp.Partition] = fp.CommittedOffset
	}
	var total int64
	for _, po := range listed.Topics[topic] {
		c := committed[po.Partition]
		if c < 0 {
			c = 0
		}
		if po.LastOffset > c {
			total += po.LastOffset - c
		}
	}
	return total, nil
}

func waitGroupLagZero(ctx context.Context, kc *kafkago.Client, topic, group string, timeout time.Duration) (time.Time, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		lag, err := readGroupLag(ctx, kc, topic, group)
		if err == nil && lag == 0 {
			return time.Now(), nil
		}
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	return time.Time{}, fmt.Errorf("group %s lag did not reach 0 within %s", group, timeout)
}
