package dao

import (
	"fmt"
	"live-stream/internal/model"

	"gorm.io/gorm"
)

// migrateDanmaSequences 特意设计为感知现有数据。AutoMigrate 可以添加列，
// 但无法在创建唯一索引前为已有记录生成稳定的房间内顺序。
func migrateDanmaSequences(db *gorm.DB) error {
	var missingSequences int64
	if err := db.Raw(
		"SELECT COUNT(*) FROM danmas WHERE room_seq IS NULL OR room_seq = 0",
	).Scan(&missingSequences).Error; err != nil {
		return fmt.Errorf("count danmas without room sequence: %w", err)
	}

	const backfill = `
UPDATE danmas AS d
JOIN (
    SELECT id, ROW_NUMBER() OVER (PARTITION BY room_id ORDER BY id) AS room_seq
    FROM danmas
) AS ranked ON ranked.id = d.id
SET d.room_seq = ranked.room_seq
WHERE d.room_seq IS NULL OR d.room_seq = 0`
	if missingSequences > 0 {
		if err := db.Exec(backfill).Error; err != nil {
			return fmt.Errorf("backfill danmas.room_seq: %w", err)
		}
	}

	if !db.Migrator().HasIndex(&model.Danma{}, "idx_danmas_room_seq") {
		if err := db.Exec(
			"CREATE UNIQUE INDEX idx_danmas_room_seq ON danmas (room_id, room_seq)",
		).Error; err != nil {
			return fmt.Errorf("create room sequence index: %w", err)
		}
	}
	return nil
}

// migrateVideoReviewIndex upgrades legacy video_reviews unique indexes to
// (video_id, content_version, reviewer_type, trigger_source) so initial
// AI/rule review, human review, report re-review, and rescans can coexist cleanly.
func migrateVideoReviewIndex(db *gorm.DB) error {
	var hasTriggerSource int64
	if err := db.Raw(`SELECT COUNT(*) FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'video_reviews'
		AND INDEX_NAME = 'idx_video_review_version' AND COLUMN_NAME = 'trigger_source'`).Scan(&hasTriggerSource).Error; err != nil {
		return fmt.Errorf("inspect video_reviews index: %w", err)
	}
	if hasTriggerSource == 0 {
		if db.Migrator().HasIndex(&model.VideoReview{}, "idx_video_review_version") {
			if err := db.Exec("DROP INDEX idx_video_review_version ON video_reviews").Error; err != nil {
				return fmt.Errorf("drop legacy video_reviews index: %w", err)
			}
		}
		if err := db.Exec("CREATE UNIQUE INDEX idx_video_review_version ON video_reviews (video_id, content_version, reviewer_type, trigger_source)").Error; err != nil {
			return fmt.Errorf("create upgraded video_reviews index: %w", err)
		}
	}
	return nil
}

// migrateAIReviewJobIndex upgrades ai_review_jobs unique index to include trigger_source and rule_version.
func migrateAIReviewJobIndex(db *gorm.DB) error {
	var hasRuleVersion int64
	if err := db.Raw(`SELECT COUNT(*) FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ai_review_jobs'
		AND INDEX_NAME = 'idx_ai_review_target_ver' AND COLUMN_NAME = 'rule_version'`).Scan(&hasRuleVersion).Error; err != nil {
		return fmt.Errorf("inspect ai_review_jobs index: %w", err)
	}
	if hasRuleVersion > 0 {
		return nil
	}
	if db.Migrator().HasIndex(&model.AIReviewJob{}, "idx_ai_review_target_ver") {
		if err := db.Exec("DROP INDEX idx_ai_review_target_ver ON ai_review_jobs").Error; err != nil {
			return fmt.Errorf("drop legacy ai_review_jobs index: %w", err)
		}
	}
	if err := db.Exec("CREATE UNIQUE INDEX idx_ai_review_target_ver ON ai_review_jobs (target_type, target_id, content_version, trigger_source, rule_version)").Error; err != nil {
		return fmt.Errorf("create upgraded ai_review_jobs index: %w", err)
	}
	return nil
}

// migrateVideoCoverURLs populates default cover URLs for existing ready videos
// uploaded before automatic cover extraction was added.
func migrateVideoCoverURLs(db *gorm.DB) error {
	if err := db.Exec(`UPDATE videos
		SET cover_url = CONCAT('/api/v1/videos/', video_id, '/cover')
		WHERE deleted_at IS NULL AND process_status = 'ready' AND media_file <> ''
		AND (cover_url = '' OR cover_url IS NULL)`).Error; err != nil {
		return fmt.Errorf("backfill video cover urls: %w", err)
	}
	return nil
}
