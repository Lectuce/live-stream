package handler

import (
	"bytes"
	"encoding/json"
	"image"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/gin-gonic/gin"
	"live-stream/internal/model"
	"live-stream/internal/service"
)

func avatarTestRouter(actor uint64) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/v1/users/avatars/:avatar_id", ServeAvatar)
	r.HEAD("/api/v1/users/avatars/:avatar_id", ServeAvatar)
	if actor != 0 {
		r.Use(func(c *gin.Context) { c.Set("user_id", actor); c.Next() })
	}
	r.POST("/api/v1/auth/me/avatar", UploadAvatar)
	r.PATCH("/api/v1/auth/me", UpdateMe)
	return r
}

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 4, 4))); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func multipartImageRequest(t *testing.T, url, fieldName, fileName string, payload []byte) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile(fieldName, fileName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, url, &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	return req
}

func expectUserProfileUpdate(mock sqlmock.Sqlmock, userID uint64, prevVersion uint64, prevAvatar, newAvatar, newBio string) {
	now := time.Now()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\? LIMIT \\? FOR UPDATE").
		WithArgs(userID, 1).
		WillReturnRows(sqlmock.NewRows([]string{"user_id", "avatar_url", "profile_version"}).AddRow(userID, prevAvatar, prevVersion))
	mock.ExpectExec("UPDATE `users` SET .* WHERE user_id = \\?").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\?").
		WithArgs(userID, 1).
		WillReturnRows(sqlmock.NewRows([]string{
			"role", "user_id", "user_name", "user_email", "password_hash", "avatar_url", "bio", "profile_version", "created_at", "updated_at",
		}).AddRow("user", userID, "alice", "alice@example.com", "hashed", newAvatar, newBio, prevVersion+1, now, now))
	mock.ExpectCommit()
}

func TestUploadAvatarAndServeAndDelayedCleanup(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AVATAR_STORAGE_DIR", dir)
	prevDelay := avatarCleanupDelay
	avatarCleanupDelay = 40 * time.Millisecond
	t.Cleanup(func() { avatarCleanupDelay = prevDelay })

	mock := followTestDB(t)
	r := avatarTestRouter(7)
	pngBytes := testPNGBytes(t)

	// First upload: saves new avatar and serves it cleanly.
	expectUserProfileUpdate(mock, 7, 1, "", "", "hello")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, multipartImageRequest(t, "/api/v1/auth/me/avatar?expected_version=1", "file", "avatar.png", pngBytes))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	var env struct {
		AvatarURL string     `json:"avatar_url"`
		Data      model.User `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Data.ProfileVersion != 2 {
		t.Fatalf("expected profile_version=2, got %d", env.Data.ProfileVersion)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 stored avatar file, got len=%d err=%v", len(entries), err)
	}
	firstFile := entries[0].Name()
	firstID := strings.TrimSuffix(firstFile, ".jpg")
	if _, ok := service.LocalAvatarID(service.LocalAvatarURLPrefix + firstID); !ok {
		t.Fatalf("unexpected stored avatar id: %s", firstID)
	}

	// ServeAvatar serves JPEG with nosniff and immutable cache control.
	serveRec := httptest.NewRecorder()
	r.ServeHTTP(serveRec, httptest.NewRequest(http.MethodGet, service.LocalAvatarURLPrefix+firstID, nil))
	if serveRec.Code != http.StatusOK {
		t.Fatalf("expected 200 from ServeAvatar, got %d", serveRec.Code)
	}
	if ct := serveRec.Header().Get("Content-Type"); ct != "image/jpeg" {
		t.Fatalf("unexpected content-type: %s", ct)
	}
	if nosniff := serveRec.Header().Get("X-Content-Type-Options"); nosniff != "nosniff" {
		t.Fatalf("unexpected X-Content-Type-Options: %s", nosniff)
	}

	// Second upload referencing previous avatar preserves old file during grace period, then removes it.
	firstURL := service.LocalAvatarURLPrefix + firstID
	expectUserProfileUpdate(mock, 7, 2, firstURL, "", "hello")
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, multipartImageRequest(t, "/api/v1/auth/me/avatar?expected_version=2", "file", "avatar2.png", pngBytes))
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 on second upload, got %d body=%s", rec2.Code, rec2.Body.String())
	}
	// Immediately after commit, old file is still available for eventual-consistency readers.
	if _, err := os.Stat(filepath.Join(dir, firstFile)); err != nil {
		t.Fatalf("expected old avatar %s to remain during grace window, stat err=%v", firstFile, err)
	}
	// After grace period, old file is removed asynchronously.
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		_, statErr := os.Stat(filepath.Join(dir, firstFile))
		if os.IsNotExist(statErr) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected old avatar %s to be deleted after grace window, stat err=%v", firstFile, statErr)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Invalid UUID / path traversal is rejected.
	badServe := httptest.NewRecorder()
	r.ServeHTTP(badServe, httptest.NewRequest(http.MethodGet, "/api/v1/users/avatars/not-a-uuid", nil))
	if badServe.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for invalid avatar id, got %d", badServe.Code)
	}
}

func TestAvatarAndProfileVersionConflict(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AVATAR_STORAGE_DIR", dir)
	mock := followTestDB(t)
	r := avatarTestRouter(7)

	// Stale expected_version on UploadAvatar returns 409 and removes newly written file.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\? LIMIT \\? FOR UPDATE").
		WithArgs(uint64(7), 1).
		WillReturnRows(sqlmock.NewRows([]string{"user_id", "avatar_url", "profile_version"}).AddRow(uint64(7), "", uint64(3)))
	mock.ExpectRollback()

	conflictUpload := httptest.NewRecorder()
	r.ServeHTTP(conflictUpload, multipartImageRequest(t, "/api/v1/auth/me/avatar?expected_version=2", "file", "stale.png", testPNGBytes(t)))
	if conflictUpload.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale upload, got %d body=%s", conflictUpload.Code, conflictUpload.Body.String())
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected stale upload temp file cleanup (0 files), got len=%d err=%v", len(entries), err)
	}

	// Stale profile_version on UpdateMe returns 409.
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT .* FROM `users` WHERE user_id = \\? LIMIT \\? FOR UPDATE").
		WithArgs(uint64(7), 1).
		WillReturnRows(sqlmock.NewRows([]string{"user_id", "avatar_url", "profile_version"}).AddRow(uint64(7), "", uint64(3)))
	mock.ExpectRollback()

	conflictPatch := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPatch, "/api/v1/auth/me", strings.NewReader(`{"bio":"stale","profile_version":2}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(conflictPatch, req)
	if conflictPatch.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale patch, got %d body=%s", conflictPatch.Code, conflictPatch.Body.String())
	}
}

func TestUploadAvatarValidation(t *testing.T) {
	t.Setenv("AVATAR_STORAGE_DIR", t.TempDir())

	// Unauthenticated user gets 401.
	unauthRouter := avatarTestRouter(0)
	unauthRec := httptest.NewRecorder()
	unauthRouter.ServeHTTP(unauthRec, multipartImageRequest(t, "/api/v1/auth/me/avatar", "file", "a.png", testPNGBytes(t)))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", unauthRec.Code)
	}

	r := avatarTestRouter(7)

	// Invalid expected_version rejected.
	badVerRec := httptest.NewRecorder()
	r.ServeHTTP(badVerRec, multipartImageRequest(t, "/api/v1/auth/me/avatar?expected_version=abc", "file", "a.png", testPNGBytes(t)))
	if badVerRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid version, got %d", badVerRec.Code)
	}

	// SVG payload is rejected.
	svgRec := httptest.NewRecorder()
	r.ServeHTTP(svgRec, multipartImageRequest(t, "/api/v1/auth/me/avatar", "file", "a.svg", []byte("<svg></svg>")))
	if svgRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for svg, got %d", svgRec.Code)
	}

	// Wrong multipart field name is rejected.
	fieldRec := httptest.NewRecorder()
	r.ServeHTTP(fieldRec, multipartImageRequest(t, "/api/v1/auth/me/avatar", "avatar", "a.png", testPNGBytes(t)))
	if fieldRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for wrong form field, got %d", fieldRec.Code)
	}
}

func TestUpdateMeProfileAndValidation(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AVATAR_STORAGE_DIR", dir)
	prevDelay := avatarCleanupDelay
	avatarCleanupDelay = 0
	t.Cleanup(func() { avatarCleanupDelay = prevDelay })

	mock := followTestDB(t)
	r := avatarTestRouter(7)

	// Invalid external avatar_url rejected before touching DB.
	badURLRec := httptest.NewRecorder()
	badURLReq := httptest.NewRequest(http.MethodPatch, "/api/v1/auth/me", strings.NewReader(`{"avatar_url":"https://evil.example/a.jpg"}`))
	badURLReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(badURLRec, badURLReq)
	if badURLRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for external avatar_url, got %d", badURLRec.Code)
	}

	// Too long bio (> 500 runes) rejected before touching DB.
	longBio := strings.Repeat("字", 501)
	badBioRec := httptest.NewRecorder()
	badBioReq := httptest.NewRequest(http.MethodPatch, "/api/v1/auth/me", strings.NewReader(`{"bio":"`+longBio+`"}`))
	badBioReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(badBioRec, badBioReq)
	if badBioRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for >500 rune bio, got %d", badBioRec.Code)
	}

	// Empty update payload rejected.
	emptyRec := httptest.NewRecorder()
	emptyReq := httptest.NewRequest(http.MethodPatch, "/api/v1/auth/me", strings.NewReader(`{}`))
	emptyReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(emptyRec, emptyReq)
	if emptyRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty payload, got %d", emptyRec.Code)
	}

	// Clearing avatar removes old local file (immediate when avatarCleanupDelay=0) and updates bio.
	oldID := "11111111-1111-4111-8111-111111111111"
	oldPath := filepath.Join(dir, oldID+".jpg")
	if err := os.WriteFile(oldPath, []byte("jpg"), 0600); err != nil {
		t.Fatal(err)
	}
	expectUserProfileUpdate(mock, 7, 1, service.LocalAvatarURLPrefix+oldID, "", "新的个人简介")
	okRec := httptest.NewRecorder()
	okReq := httptest.NewRequest(http.MethodPatch, "/api/v1/auth/me", strings.NewReader(`{"bio":"  新的个人简介  ","avatar_url":"","profile_version":1}`))
	okReq.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(okRec, okReq)
	if okRec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", okRec.Code, okRec.Body.String())
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("expected cleared avatar file %s to be deleted", oldPath)
	}
}
