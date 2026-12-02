package dao

import "gorm.io/gorm"

// Run after AutoMigrate and before HTTP starts. Retries never overwrite migrated targets.
// Stop old backend instances during this upgrade: old writers do not fill target_id.
func migrateCommentTargets(db *gorm.DB) error {
	return db.Exec("UPDATE comments SET target_id = video_id WHERE target_type = 'video' AND target_id = 0 AND video_id > 0").Error
}

func migrateCommentReplyCounts(db *gorm.DB) error {
	return db.Exec(`UPDATE comments c
LEFT JOIN (
	SELECT root_id, COUNT(*) AS cnt
	FROM comments
	WHERE root_id > 0 AND audit_status = 'approved'
	GROUP BY root_id
) s ON s.root_id = c.id
SET c.reply_count = COALESCE(s.cnt, 0)
WHERE c.root_id = 0 AND c.reply_count <> COALESCE(s.cnt, 0)`).Error
}
