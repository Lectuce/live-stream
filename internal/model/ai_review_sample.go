package model

import "time"

// AIReviewFeedbackSample stores AI risk detections and human review overrides
// so flagged or corrected cases can feed future rule and model iterations.
type AIReviewFeedbackSample struct {
	ID             uint64    `json:"sample_id,string" gorm:"primaryKey;autoIncrement"`
	VideoID        uint64    `json:"video_id,string" gorm:"not null;uniqueIndex:idx_ai_sample_ver,priority:1"`
	ContentVersion uint64    `json:"content_version,string" gorm:"not null;uniqueIndex:idx_ai_sample_ver,priority:2"`
	TriggerSource  string    `json:"trigger_source" gorm:"size:20;not null;default:upload;uniqueIndex:idx_ai_sample_ver,priority:3"`
	AIDecision     string    `json:"ai_decision" gorm:"size:20;not null;default:''"`
	AIRiskLevel    string    `json:"ai_risk_level" gorm:"size:20;not null;default:low"`
	AIConfidence   float64   `json:"ai_confidence" gorm:"not null;default:0"`
	AIReason       string    `json:"ai_reason" gorm:"size:1000;not null;default:''"`
	HumanDecision  string    `json:"human_decision" gorm:"size:20;not null;default:''"`
	HumanReason    string    `json:"human_reason" gorm:"size:1000;not null;default:''"`
	IsOverride     bool      `json:"is_override" gorm:"not null;default:false;index"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}
