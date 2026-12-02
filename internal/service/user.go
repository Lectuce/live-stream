package service

import (
	"context"
	"errors"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"log"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const LocalAvatarURLPrefix = "/api/v1/users/avatars/"

var (
	ErrInvalidProfileInput = errors.New("invalid profile input")
	ErrProfileConflict     = repo.ErrProfileConflict
)

var userProfileEpochs [256]atomic.Uint64

func userProfileEpoch(userID uint64) uint64 {
	return userProfileEpochs[userID&255].Load()
}

func bumpUserProfileEpoch(userID uint64) {
	if userID != 0 {
		userProfileEpochs[userID&255].Add(1)
	}
}

var userProfileCache = newTTLPageCache(15*time.Second, 4096, func(u *model.User) *model.User {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
})

// LocalAvatarID extracts the UUID if url points to a locally hosted avatar.
func LocalAvatarID(url string) (string, bool) {
	if !strings.HasPrefix(url, LocalAvatarURLPrefix) {
		return "", false
	}
	rawID := strings.TrimPrefix(url, LocalAvatarURLPrefix)
	if strings.ContainsAny(rawID, "/\\?#") {
		return "", false
	}
	parsed, err := uuid.Parse(rawID)
	if err != nil || parsed.String() != rawID {
		return "", false
	}
	return rawID, true
}

func validateProfileInputs(bio, avatarURL *string) (map[string]any, error) {
	updates := make(map[string]any, 2)
	if bio != nil {
		trimmed := strings.TrimSpace(*bio)
		if !utf8.ValidString(trimmed) || utf8.RuneCountInString(trimmed) > 500 {
			return nil, ErrInvalidProfileInput
		}
		updates["bio"] = trimmed
	}
	if avatarURL != nil {
		trimmed := strings.TrimSpace(*avatarURL)
		if trimmed != "" {
			if _, ok := LocalAvatarID(trimmed); !ok {
				return nil, ErrInvalidProfileInput
			}
		}
		updates["avatar_url"] = trimmed
	}
	if len(updates) == 0 {
		return nil, ErrInvalidProfileInput
	}
	return updates, nil
}

// UpdateUserProfile validates and updates bio/avatar_url with FOR UPDATE row
// locking and optional expectedVersion CAS, advances the per-user cache epoch
// for read-your-writes consistency, and returns the previous avatar_url.
func UpdateUserProfile(ctx context.Context, userID, expectedVersion uint64, bio, avatarURL *string) (string, *model.User, error) {
	updates, err := validateProfileInputs(bio, avatarURL)
	if err != nil {
		return "", nil, err
	}
	prevAvatar, updated, err := repo.UpdateUserProfile(ctx, userID, expectedVersion, updates)
	if err != nil {
		return "", nil, err
	}
	bumpUserProfileEpoch(userID)
	return prevAvatar, updated, nil
}

// UpdateUserAvatar updates only the user's avatar URL and returns the previous URL.
func UpdateUserAvatar(ctx context.Context, userID, expectedVersion uint64, avatarURL string) (string, *model.User, error) {
	return UpdateUserProfile(ctx, userID, expectedVersion, nil, &avatarURL)
}

func GetUserByID(c context.Context, userID uint64) (*model.User, error) {
	load := func() (*model.User, error) {
		var user model.User
		user = model.User{
			UserID: userID,
		}
		reuser, err := repo.SelectUser(c, &user)
		if err != nil {
			log.Printf("get user by id failed: %v", err)
			return nil, err
		}
		if reuser == nil {
			return nil, errors.New("user is not exist")
		}
		return reuser, nil
	}
	if dao.SC != nil && (dao.SC.Db != nil || dao.SC.Redis != nil) {
		key := fmt.Sprintf("%d:%d", userID, userProfileEpoch(userID))
		return userProfileCache.getOrLoad(c, dao.SC.Db, dao.SC.Redis, key, load)
	}
	return load()
}
