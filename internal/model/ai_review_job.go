package model

import "time"

// AIReviewJob persists asynchronous content moderation tasks inside the same
// database transaction as content uploads or metadata edits.
type AIReviewJob struct {
	ID             uint64     `gorm:"primaryKey;autoIncrement"`
	TargetType     string     `gorm:"size:20;not null;uniqueIndex:idx_ai_review_target_ver,priority:1"`
	TargetID       uint64     `gorm:"not null;uniqueIndex:idx_ai_review_target_ver,priority:2"`
	ContentVersion uint64     `gorm:"not null;uniqueIndex:idx_ai_review_target_ver,priority:3"`
	Status         string     `gorm:"size:20;not null;default:pending;index:idx_ai_review_poll,priority:1"`
	Attempts       int        `gorm:"not null;default:0"`
	NextRunAt      time.Time  `gorm:"not null;index:idx_ai_review_poll,priority:2"`
	LockedUntil    *time.Time `gorm:"index:idx_ai_review_poll,priority:3"`
	LockToken      string     `gorm:"size:36;not null;default:''"`
	LastError      string     `gorm:"size:500;not null;default:''"`
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
