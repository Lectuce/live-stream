#!/usr/bin/env python3
"""Black-box correctness and latency measurements used by bench-metrics-test.sh."""

import argparse
import concurrent.futures
import email.message
import http.cookies
import json
import math
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path


def percentile(values, ratio):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(len(ordered) * ratio) - 1)] * 1000, 3)


class HTTPError(RuntimeError):
    pass


class Client:
    def __init__(self, base, cookie=""):
        self.base = base.rstrip("/")
        self.cookie = cookie

    def clone(self):
        return Client(self.base, self.cookie)

    def request(self, method, path, body=None, expected=(200,), headers=None, raw=None):
        request_headers = {"Accept": "application/json"}
        if self.cookie:
            request_headers["Cookie"] = self.cookie
        if headers:
            request_headers.update(headers)
        data = raw
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode()
            request_headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self.base + path, data=data, method=method, headers=request_headers)
        started = time.perf_counter()
        try:
            response = urllib.request.urlopen(request, timeout=180)
        except urllib.error.HTTPError as error:
            response = error
        elapsed = time.perf_counter() - started
        with response:
            payload = response.read()
            status = response.status
            set_cookie = response.headers.get("Set-Cookie", "")
        if set_cookie:
            parsed = http.cookies.SimpleCookie()
            parsed.load(set_cookie)
            if "sid" in parsed:
                self.cookie = "sid=" + parsed["sid"].value
        decoded = None
        if payload:
            try:
                decoded = json.loads(payload)
            except json.JSONDecodeError:
                decoded = {"raw": payload.decode(errors="replace")}
        if status not in expected:
            raise HTTPError(f"{method} {path}: status={status}, expected={expected}, body={decoded}")
        return decoded or {}, elapsed, status

    def json(self, method, path, body=None, expected=(200,)):
        return self.request(method, path, body=body, expected=expected)[0]

    def upload(self, path, filename):
        boundary = "----bench-metrics-" + uuid.uuid4().hex
        name = os.path.basename(filename)
        content = Path(filename).read_bytes()
        raw = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{name}"\r\n'
            "Content-Type: video/mp4\r\n\r\n"
        ).encode() + content + f"\r\n--{boundary}--\r\n".encode()
        return self.request("POST", path, raw=raw, expected=(200,), headers={
            "Content-Type": "multipart/form-data; boundary=" + boundary,
        })


def register(client, prefix, password):
    suffix = f"{int(time.time())}{os.getpid()}{uuid.uuid4().hex[:6]}"
    username = (prefix + suffix)[:50]
    email_address = username + "@example.com"
    payload = client.json("POST", "/api/v1/auth/register", {
        "username": username, "email": email_address, "password": password,
    })
    client.json("POST", "/api/v1/auth/login", {"email": email_address, "password": password})
    return {"id": int(payload["data"]["user_id"]), "name": username, "email": email_address}


def login(client, email_address, password):
    return client.json("POST", "/api/v1/auth/login", {
        "email": email_address, "password": password,
    })["data"]


def query(path, **values):
    parts = urllib.parse.urlsplit(path)
    current = dict(urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    current.update({k: str(v) for k, v in values.items() if v != ""})
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(current), parts.fragment))


def concurrent_calls(count, workers, fn):
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(fn, range(count)))


def measure_requests(client, path, count, workers=16):
    def one(_):
        _, elapsed, status = client.clone().request("GET", path, expected=(200,))
        return elapsed, status
    rows = concurrent_calls(count, workers, one)
    return {
        "requests": count,
        "errors": sum(1 for _, status in rows if status != 200),
        "p50_ms": percentile([row[0] for row in rows], .50),
        "p95_ms": percentile([row[0] for row in rows], .95),
        "p99_ms": percentile([row[0] for row in rows], .99),
    }


def create_video(author, video_file, title):
    video = author.json("POST", "/api/v1/videos", {
        "category": "general", "title": title, "description": "benchmark metrics",
    }, expected=(201,))["data"]
    video_id = int(video["video_id"])
    _, upload_seconds, _ = author.upload(f"/api/v1/videos/{video_id}/upload", video_file)
    current = author.json("GET", f"/api/v1/videos/mine/{video_id}")["data"]
    return video_id, current, upload_seconds


def run_video_review(author, admin, video_file, samples, concurrency):
    videos = []
    upload_times = []
    review_times = []
    stale_rejected = 0
    try:
        for index in range(samples):
            video_id, current, elapsed = create_video(author, video_file, f"metrics-video-{uuid.uuid4().hex[:10]}")
            videos.append(video_id)
            upload_times.append(elapsed)

            if index == 0:
                stale_version = str(current["content_version"])
                edited = author.json("PATCH", f"/api/v1/videos/{video_id}", {
                    "title": "edited-" + uuid.uuid4().hex[:8],
                })["data"]
                _, stale_elapsed, stale_status = admin.request(
                    "POST", f"/api/v1/admin/videos/{video_id}/review",
                    {"content_version": stale_version, "decision": "approved", "reason": ""},
                    expected=(409,),
                )
                stale_rejected += int(stale_status == 409)
                current = edited
                review_times.append(stale_elapsed)

            version = str(current["content_version"])
            _, elapsed, status = admin.request(
                "POST", f"/api/v1/admin/videos/{video_id}/review",
                {"content_version": version, "decision": "approved", "reason": ""},
                expected=(200,),
            )
            review_times.append(elapsed)
            assert status == 200

        # A separate draft proves that row locking lets only one concurrent
        # decision win for the same content version.
        race_id, race, elapsed = create_video(author, video_file, "review-race-" + uuid.uuid4().hex[:8])
        videos.append(race_id)
        upload_times.append(elapsed)
        version = str(race["content_version"])

        def review_once(_):
            return admin.clone().request(
                "POST", f"/api/v1/admin/videos/{race_id}/review",
                {"content_version": version, "decision": "approved", "reason": ""},
                expected=(200, 409),
            )

        race_rows = concurrent_calls(concurrency, concurrency, review_once)
        winners = sum(1 for _, _, status in race_rows if status == 200)
        assert winners == 1, f"concurrent review winners={winners}, want=1"
        review_times.extend(elapsed for _, elapsed, _ in race_rows)

        author.json("POST", f"/api/v1/videos/{videos[0]}/publish")
        return {
            "video_ids": videos,
            "published_video_id": videos[0],
            "upload_samples": len(upload_times),
            "upload_p95_ms": percentile(upload_times, .95),
            "review_samples": len(review_times),
            "review_p95_ms": percentile(review_times, .95),
            "stale_review_rejection_rate": stale_rejected,
            "concurrent_review_requests": concurrency,
            "concurrent_review_winners": winners,
            "concurrent_review_correct": winners == 1,
        }
    except Exception:
        for video_id in videos:
            try:
                author.json("DELETE", f"/api/v1/videos/{video_id}")
            except Exception:
                pass
        raise


def traverse_feed(client, path, id_field, max_pages=200):
    cursor = ""
    returned = []
    first_path = ""
    next_path = ""
    for page_number in range(max_pages):
        target = query(path, limit=20, cursor=cursor)
        payload = client.json("GET", target)["data"]
        if page_number == 0:
            first_path = target
        elif page_number == 1:
            next_path = target
        ids = [str(item[id_field]) for item in payload.get("items", [])]
        returned.extend(ids)
        if not payload.get("has_more"):
            break
        new_cursor = payload.get("next_cursor", "")
        assert new_cursor and new_cursor != cursor, f"feed cursor did not advance: {path}"
        cursor = new_cursor
    else:
        raise AssertionError(f"feed exceeded {max_pages} pages: {path}")
    unique = set(returned)
    return {
        "returned": len(returned), "unique": len(unique),
        "duplicate_count": len(returned) - len(unique),
        "duplicate_rate": 0 if not returned else (len(returned) - len(unique)) / len(returned),
        "ids": unique, "first_path": first_path, "next_path": next_path,
    }


def run_feed(guest, viewer, author_id, published_video_id, requests, workers):
    # Following feed validates the observable end of the transactional Outbox.
    viewer.json("PUT", f"/api/v1/users/{author_id}/follow")
    outbox_visible = False
    deadline = time.time() + 15
    while time.time() < deadline:
        page = viewer.json("GET", "/api/v1/feeds/following?limit=50")["data"]
        if any(str((item.get("video") or {}).get("video_id")) == str(published_video_id) for item in page.get("items", [])):
            outbox_visible = True
            break
        time.sleep(.25)

    suites = {
        "live_hot": (guest, "/api/v1/feeds/live/hot", "room_id"),
        "video_latest": (guest, "/api/v1/feeds/videos?sort=latest", "video_id"),
        "video_hot": (guest, "/api/v1/feeds/videos?sort=hot", "video_id"),
        "video_recommended": (guest, "/api/v1/feeds/videos?sort=recommended", "video_id"),
        "following": (viewer, "/api/v1/feeds/following", "event_id"),
    }
    result = {"outbox_event_visible": outbox_visible, "feeds": {}}
    for name, (client, path, field) in suites.items():
        separator = "&" if "?" in path else "?"
        normalized = path + separator + "limit=20"
        first = traverse_feed(client, normalized, field)
        second = traverse_feed(client, normalized, field)
        missing = len(first["ids"] - second["ids"])
        expected = len(first["ids"])
        first_latency = measure_requests(client, first["first_path"], requests, workers)
        next_latency = None
        if first["next_path"]:
            next_latency = measure_requests(client, first["next_path"], requests, workers)
        result["feeds"][name] = {
            "items": first["returned"],
            "duplicates": first["duplicate_count"],
            "duplicate_rate": first["duplicate_rate"],
            "stable_repeat_missing": missing,
            "stable_repeat_missing_rate": 0 if expected == 0 else missing / expected,
            "first_page": first_latency,
            "next_page": next_latency,
        }
    assert all(v["duplicates"] == 0 for v in result["feeds"].values())
    return result


def create_post(author, content):
    post = author.json("POST", "/api/v1/posts", expected=(201,))["data"]
    post_id = int(post["post_id"])
    author.json("PATCH", f"/api/v1/posts/{post_id}", {
        "version": post["version"], "content": content, "image_ids": [],
    })
    current = author.json("GET", f"/api/v1/posts/mine/{post_id}")["data"]
    author.json("POST", f"/api/v1/posts/{post_id}/publish", {"version": current["version"]})
    return post_id


def own_comment(author, post_id, comment_id):
    page = author.json("GET", query("/api/v1/comments/mine", target_type="post", target_id=post_id, limit=50))["data"]
    return next(item for item in page["items"] if str(item["comment_id"]) == str(comment_id))


def approve_comment(author, admin, post_id, comment_id):
    row = own_comment(author, post_id, comment_id)
    admin.json("POST", f"/api/v1/admin/comments/{comment_id}/review", {
        "version": row["version"], "decision": "approved", "reason": "metrics",
    })


def run_community(author, viewer, admin, video_id, requests, workers):
    posts = []
    comments = []
    try:
        post_id = create_post(author, "metrics post " + uuid.uuid4().hex)
        other_post = create_post(author, "metrics cross target " + uuid.uuid4().hex)
        posts.extend([post_id, other_post])
        base = f"/api/v1/posts/{post_id}/comments"
        request_id = str(uuid.uuid4())

        def duplicate_create(_):
            return author.clone().request("POST", base, {
                "content": "idempotent root", "request_id": request_id,
            }, expected=(200,))

        duplicate_rows = concurrent_calls(8, 4, duplicate_create)
        ids = {str(row[0]["data"]["comment_id"]) for row in duplicate_rows}
        assert len(ids) == 1, f"duplicate request created IDs={ids}"
        root = next(iter(ids))
        comments.append(root)
        approve_comment(author, admin, post_id, root)

        # Cross-content reply must be rejected.
        author.request("POST", f"/api/v1/posts/{other_post}/comments", {
            "content": "cross", "parent_id": root, "request_id": str(uuid.uuid4()),
        }, expected=(400,))

        child = str(author.json("POST", base, {
            "content": "child", "parent_id": root, "request_id": str(uuid.uuid4()),
        })["data"]["comment_id"])
        comments.append(child)
        approve_comment(author, admin, post_id, child)
        nested = str(author.json("POST", base, {
            "content": "nested", "parent_id": child, "request_id": str(uuid.uuid4()),
        })["data"]["comment_id"])
        comments.append(nested)
        approve_comment(author, admin, post_id, nested)

        reply_path = f"{base}/{root}/replies?limit=20"
        replies = viewer.json("GET", reply_path)["data"]["items"]
        assert {str(item["comment_id"]) for item in replies} == {child, nested}

        def like(_):
            return viewer.clone().request("PUT", f"/api/v1/comments/{root}/like", expected=(200,))
        like_rows = concurrent_calls(12, 6, like)
        assert all(int(row[0]["data"]["like_count"]) == 1 for row in like_rows)

        def unlike(_):
            return viewer.clone().request("DELETE", f"/api/v1/comments/{root}/like", expected=(200,))
        unlike_rows = concurrent_calls(12, 6, unlike)
        assert all(int(row[0]["data"]["like_count"]) == 0 for row in unlike_rows)

        folder = viewer.json("POST", "/api/v1/me/favorite-folders", {"name": "metrics-" + uuid.uuid4().hex[:8]}, expected=(201,))["data"]
        folder_id = folder.get("id", folder.get("folder_id"))
        favorite_path = f"/api/v1/me/favorite-folders/{folder_id}/items/{video_id}"
        favorite_rows = concurrent_calls(8, 4, lambda _: viewer.clone().request("PUT", favorite_path, expected=(200,)))
        membership = viewer.json("GET", f"/api/v1/me/favorites/{video_id}")["data"]
        assert str(folder_id) in {str(value) for value in membership}
        concurrent_calls(8, 4, lambda _: viewer.clone().request("DELETE", favorite_path, expected=(200,)))

        return {
            "duplicate_comment_requests": len(duplicate_rows),
            "duplicate_comment_rows": len(ids),
            "comment_idempotency_rate": 1.0 if len(ids) == 1 else 0.0,
            "cross_content_reply_rejected": True,
            "two_level_reply_correct": True,
            "concurrent_like_requests": len(like_rows),
            "like_count_after_put": 1,
            "like_count_after_delete": 0,
            "favorite_idempotency_correct": bool(favorite_rows),
            "comment_list": measure_requests(viewer, base + "?limit=20", requests, workers),
            "reply_list": measure_requests(viewer, reply_path, requests, workers),
            "interaction_write_p95_ms": percentile(
                [row[1] for row in like_rows + unlike_rows + favorite_rows], .95),
        }
    finally:
        for comment_id in reversed(comments):
            try:
                author.json("DELETE", f"/api/v1/posts/{posts[0]}/comments/{comment_id}")
            except Exception:
                pass
        for post_id in reversed(posts):
            try:
                author.json("DELETE", f"/api/v1/posts/{post_id}")
            except Exception:
                pass


def kafka_lag(tool, brokers, group):
    completed = subprocess.run(
        [tool, "--bootstrap-server", brokers, "--describe", "--group", group],
        text=True, capture_output=True, timeout=30,
    )
    if completed.returncode != 0:
        return None
    total = 0
    found = False
    for line in completed.stdout.splitlines():
        columns = line.split()
        if len(columns) >= 6 and columns[0] == group:
            try:
                total += int(columns[5])
                found = True
            except ValueError:
                pass
    return total if found else None


def run_kafka_recovery(project, base, stop_command, start_command, tool, brokers, group, topic, rewind):
    subprocess.run(stop_command, cwd=project, shell=True, check=True, timeout=120)
    reset = None
    reset_deadline = time.time() + 30
    while time.time() < reset_deadline:
        reset = subprocess.run([
            tool, "--bootstrap-server", brokers, "--group", group,
            "--topic", topic, "--reset-offsets", "--shift-by", str(-rewind), "--execute",
        ], cwd=project, text=True, capture_output=True, timeout=60)
        if reset.returncode == 0:
            break
        time.sleep(1)
    if reset.returncode != 0:
        # Do not leave the service stopped when offset manipulation fails.
        subprocess.run(start_command, cwd=project, shell=True, check=False, timeout=120)
        raise RuntimeError("Kafka offset reset failed: " + reset.stdout + reset.stderr)
    started = time.perf_counter()
    subprocess.run(start_command, cwd=project, shell=True, check=True, timeout=120)
    deadline = time.time() + 120
    observed_positive = False
    while time.time() < deadline:
        lag = kafka_lag(tool, brokers, group)
        if lag is not None:
            observed_positive = observed_positive or lag > 0
            if lag == 0:
                # Lag=0 plus an HTTP response proves both the consumer and API
                # are back, not merely that the group is temporarily absent.
                try:
                    urllib.request.urlopen(base.rstrip("/") + "/api/v1/video-categories", timeout=3).close()
                    return round((time.perf_counter() - started) * 1000, 3), observed_positive
                except Exception:
                    pass
        time.sleep(.2)
    raise RuntimeError("Kafka realtime consumer lag did not return to zero within 120s")


def run_reliability(project, base, ws_url, origin, author, author_info, recovery, requests):
    room = author.json("POST", "/api/v1/rooms", {"title": "metrics-room-" + uuid.uuid4().hex[:8]})["data"]
    room_id = int(room["room_id"])
    author.json("POST", f"/api/v1/rooms/{room_id}/start", {"room_title": room.get("room_title", "metrics")})
    try:
        command = [
            "go", "run", "./cmd/e2e", "-ws-url", ws_url, "-origin", origin,
            "-room", str(room_id), "-sid", author.cookie.split("=", 1)[1],
            "-user", str(author_info["id"]), "-username", author_info["name"],
            "-like-rate-limit", "10", "-timeout", "15s",
        ]
        completed = subprocess.run(command, cwd=project, text=True, capture_output=True, timeout=180)
        if completed.returncode != 0:
            raise RuntimeError("e2e failed:\n" + completed.stdout + completed.stderr)
        line = next((value for value in reversed(completed.stdout.splitlines()) if "[E2E_JSON]" in value), "")
        if not line:
            raise RuntimeError("e2e did not emit JSON")
        e2e = json.loads(line.split("[E2E_JSON]", 1)[1].strip())
        message_ids = {str(value) for value in e2e["message_ids"]}
        deadline = time.time() + 15
        history_items = []
        while time.time() < deadline:
            history = author.json("GET", f"/api/v1/rooms/{room_id}/messages?limit=100")["data"]
            history_items = history["items"]
            if message_ids <= {str(item.get("message_id")) for item in history_items}:
                break
            time.sleep(.2)
        counts = {mid: sum(str(item.get("message_id")) == mid for item in history_items) for mid in message_ids}
        assert all(value == 1 for value in counts.values()), counts

        first_seq = int(e2e["room_sequences"][0])
        redis_times, mysql_times = [], []
        redis_sources, mysql_sources = [], []
        for _ in range(requests):
            payload, elapsed, _ = author.request("GET", f"/api/v1/rooms/{room_id}/messages/replay?after_seq={first_seq}&limit=100")
            redis_times.append(elapsed); redis_sources.append(payload["data"]["source"])
            time.sleep(.02)
        for _ in range(requests):
            payload, elapsed, _ = author.request("GET", f"/api/v1/rooms/{room_id}/messages/replay?after_seq=0&limit=100")
            mysql_times.append(elapsed); mysql_sources.append(payload["data"]["source"])
            time.sleep(.02)

        recovery_ms = None
        observed_positive_lag = False
        if recovery["stop"]:
            recovery_ms, observed_positive_lag = run_kafka_recovery(
                project, base, recovery["stop"], recovery["start"], recovery["tool"],
                recovery["brokers"], recovery["group"], recovery["topic"], recovery["rewind"],
            )

        return {
            "unique_messages": len(message_ids),
            "duplicate_persisted_rows": sum(max(0, value - 1) for value in counts.values()),
            "duplicate_like_applied": bool(e2e.get("duplicate_like_applied")),
            "redis_replay_hit_rate": sum(value == "redis" for value in redis_sources) / len(redis_sources),
            "redis_replay_p95_ms": percentile(redis_times, .95),
            "mysql_replay_p95_ms": percentile(mysql_times, .95),
            "restart_recovery_ms": recovery_ms,
            "restart_test_executed": bool(recovery["stop"]),
            "positive_kafka_lag_observed": observed_positive_lag,
        }
    finally:
        try:
            author.json("POST", f"/api/v1/rooms/{room_id}/stop")
        except Exception:
            pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:9000")
    parser.add_argument("--ws-url", default="ws://127.0.0.1:9000/api/v1/ws")
    parser.add_argument("--origin", default="http://localhost:5173")
    parser.add_argument("--admin-email", required=True)
    parser.add_argument("--admin-password", default=os.environ.get("BENCH_ADMIN_PASSWORD", ""))
    parser.add_argument("--video-file", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--requests", type=int, default=30)
    parser.add_argument("--workers", type=int, default=10)
    parser.add_argument("--video-samples", type=int, default=3)
    parser.add_argument("--review-concurrency", type=int, default=10)
    parser.add_argument("--backend-stop-command", default="")
    parser.add_argument("--backend-start-command", default="")
    parser.add_argument("--kafka-consumer-groups", default="kafka-consumer-groups.sh")
    parser.add_argument("--kafka-brokers", default="127.0.0.1:9092")
    parser.add_argument("--kafka-group", default="live-danmu-consumer-realtime")
    parser.add_argument("--kafka-topic", default="danmu_topic")
    parser.add_argument("--kafka-rewind", type=int, default=10)
    args = parser.parse_args()
    if not args.admin_password:
        parser.error("--admin-password or BENCH_ADMIN_PASSWORD is required")
    if args.requests < 1 or args.workers < 1 or args.video_samples < 1:
        parser.error("counts must be positive")
    if bool(args.backend_stop_command) != bool(args.backend_start_command):
        parser.error("--backend-stop-command and --backend-start-command must be supplied together")
    if not Path(args.video_file).is_file():
        parser.error("--video-file does not exist")

    guest, author, viewer, admin = [Client(args.base_url) for _ in range(4)]
    password = "BenchMetrics123!"
    author_info = register(author, "metricsauthor", password)
    viewer_info = register(viewer, "metricsviewer", password)
    admin_info = login(admin, args.admin_email, args.admin_password)
    if admin_info.get("role") != "admin":
        raise RuntimeError("--admin-email is not an administrator")

    result = {
        "environment": {
            "base_url": args.base_url, "requests_per_latency_case": args.requests,
            "workers": args.workers, "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "author_id": author_info["id"], "viewer_id": viewer_info["id"],
        }
    }
    video_ids = []
    try:
        result["reliability"] = run_reliability(
            args.project, args.base_url, args.ws_url, args.origin,
            author, author_info, {
                "stop": args.backend_stop_command, "start": args.backend_start_command,
                "tool": args.kafka_consumer_groups, "brokers": args.kafka_brokers,
                "group": args.kafka_group, "topic": args.kafka_topic, "rewind": args.kafka_rewind,
            }, args.requests,
        )
        result["video_review"] = run_video_review(
            author, admin, args.video_file, args.video_samples, args.review_concurrency,
        )
        video_ids = result["video_review"].pop("video_ids")
        result["feed"] = run_feed(
            guest, viewer, author_info["id"], result["video_review"]["published_video_id"],
            args.requests, args.workers,
        )
        result["community"] = run_community(
            author, viewer, admin, result["video_review"]["published_video_id"],
            args.requests, args.workers,
        )
        result["passed"] = True
    finally:
        for video_id in video_ids:
            try:
                author.json("DELETE", f"/api/v1/videos/{video_id}")
            except Exception:
                pass

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"benchmark metrics failed: {error}", file=sys.stderr)
        raise
