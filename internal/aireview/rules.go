package aireview

import (
	"os"
	"strings"
)

var defaultBlockedTerms = []string{
	"赌博网站",
	"博彩代理",
	"私服外挂",
	"代考作弊",
	"办假证",
}

// CheckTextRules performs fast local keyword filtering on video title and
// description before invoking the external multimodal API.
func CheckTextRules(title, description string) (blocked bool, reason string) {
	combined := strings.ToLower(strings.TrimSpace(title + "\n" + description))
	if combined == "" {
		return false, ""
	}
	for _, term := range defaultBlockedTerms {
		if strings.Contains(combined, strings.ToLower(term)) {
			return true, "标题或简介包含违规关键词：" + term
		}
	}
	if extra := strings.TrimSpace(os.Getenv("AI_REVIEW_BLOCK_KEYWORDS")); extra != "" {
		for _, part := range strings.Split(extra, ",") {
			kw := strings.TrimSpace(part)
			if kw != "" && strings.Contains(combined, strings.ToLower(kw)) {
				return true, "标题或简介触发审核规则关键词"
			}
		}
	}
	return false, ""
}
