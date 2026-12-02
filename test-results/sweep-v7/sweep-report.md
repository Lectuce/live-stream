# Concurrency Sweep Report (P99 <= 1s Ceiling)

- **Target SLA**: `P99 <= 1000 ms`, `error_rate <= 1.00%`
- **Mode**: `http_only=false`
- **Server**: `linux/amd64`, `2` CPU cores (Intel(R) Xeon(R) Gold 6148 CPU @ 2.40GHz), `3723 MB` RAM, bandwidth=`loopback`
- **Duration**: `124.88s`

| Endpoint | Cold Warmup P99 | Max Conc (P99<=SLA) | RPS @ Max Conc | P99 @ Max Conc | Peak Passing RPS | Conc @ Peak RPS | Stopping Reason |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| root_comment_list | 27.6 ms (4598 RPS) | 1200 | 2656.3 | 656.0 ms | 4658.4 | 50 | p99 1203.1ms > 1000.0ms |
| reply_list | 33.5 ms (3383 RPS) | 4000 | 6391.1 | 884.7 ms | 7873.6 | 1200 | passed all steps |
| create_comment | - | 700 | 857.9 | 989.5 ms | 972.6 | 50 | p99 1415.4ms > 1000.0ms |
| comment_like_unlike | 257.3 ms (444 RPS) | 1200 | 2580.8 | 504.2 ms | 3596.9 | 200 | p99 1088.9ms > 1000.0ms |
| favorite_unfavorite | - | 700 | 2940.0 | 350.5 ms | 2940.0 | 700 | p99 1084.4ms > 1000.0ms |
| video_latest | 19.9 ms (5788 RPS) | 1000 | 2898.2 | 577.0 ms | 7392.7 | 50 | p99 1127.5ms > 1000.0ms |
| video_hot | 237.9 ms (1971 RPS) | 3500 | 4738.3 | 932.0 ms | 5940.6 | 1000 | p99 1834.7ms > 1000.0ms |
| video_recommended | 171.2 ms (1791 RPS) | 3000 | 4959.9 | 973.6 ms | 5450.3 | 1000 | p99 1098.6ms > 1000.0ms |
| following | 340.3 ms (544 RPS) | 700 | 3606.3 | 299.6 ms | 3762.5 | 500 | p99 1030.4ms > 1000.0ms |
| live_hot_first | 69.9 ms (1878 RPS) | 1500 | 3086.2 | 823.4 ms | 3086.2 | 1500 | p99 1423.6ms > 1000.0ms |
| live_hot_next | 37.0 ms (3195 RPS) | 3500 | 4651.3 | 787.6 ms | 5434.1 | 3000 | p99 1969.6ms > 1000.0ms |
| replay_redis | - | 2000 | 3820.4 | 931.5 ms | 4503.7 | 1500 | p99 1059.7ms > 1000.0ms |
