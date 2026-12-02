# Resume Metrics Suite Report

- **Passed**: false
- **Warmup Ran**: true
- **Independent Rounds**: 3

## Test Conditions (Four Mandatory Elements)

- **Server**: `linux/amd64`, `2` CPU cores (Intel(R) Xeon(R) Gold 6148 CPU @ 2.40GHz), `3723 MB` RAM, bandwidth=`loopback`
- **Data Scale**: users=1001, rooms=500, videos=500, follows=1000, root_comments=8000, replies=2000, comment_likes=20000, danmas=2000
- **Concurrency**: community=100, feed=100, review=20
- **Runtime**: recorded_at=`2026-12-02T20:57:56+08:00`, total_duration=`431.15s`

Full JSON saved at `test-results/suite-v7/suite-report.json`. Clean up fixture with:

```bash
go run ./cmd/resume-bench cleanup --manifest test-results/sweep-v7-manifest.json --namespace rb20261202T204828bda977 --confirm-cleanup
```
