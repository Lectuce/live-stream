package model

import "time"

// AIReviewJob persists asynchronous content moderation tasks across initial
// upload, metadata edit, delayed/backlog sweep, user report re-review, and
// post-publish historical rescans.
type AIReviewJob struct {
	ID             uint64     `gorm:"primaryKey;autoIncrement"`
	TargetType     string     `gorm:"size:20;not null;uniqueIndex:idx_ai_review_target_ver,priority:1"`
	TargetID       uint64     `gorm:"not null;uniqueIndex:idx_ai_review_target_ver,priority:2"`
	ContentVersion uint64     `gorm:"not null;uniqueIndex:idx_ai_review_target_ver,priority:3"`
	TriggerSource  string     `gorm:"size:20;not null;default:upload;uniqueIndex:idx_ai_review_target_ver,priority:4"`
	RuleVersion    string     `gorm:"size:32;not null;default:'';uniqueIndex:idx_ai_review_target_ver,priority:5"`
	ReportID       uint64     `gorm:"not null;default:0"`
	Status         string     `gorm:"size:20;not null;default:pending;index:idx_ai_review_poll,priority:1"`
	Attempts       int        `gorm:"not null;default:0"`
	NextRunAt      time.Time  `gorm:"not null;index:idx_ai_review_poll,priority:2"`
	LockedUntil    *time.Time `gorm:"index:idx_ai_review_poll,priority:3"`
	LockToken      string     `gorm:"size:36;not null;default:''"`
	LastError      string     `gorm:"size:500;not null;default:''"`
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
