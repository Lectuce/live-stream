package repo

import (
	"context"
	"errors"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrProfileConflict = errors.New("profile version conflict")

func CreateUser(ctx context.Context, user *model.User) (*model.User, error) {
	// err := gorm.G[model.User](dao.SC.Db).Create(ctx, user)
	// if err != nil {
	// 	panic(fmt.Errorf("创建用户失败: %w", err))
	// }
	results := gorm.WithResult()
	err := gorm.G[model.User](dao.SC.Db, results).Create(ctx, user)
	if err != nil {
		return nil, fmt.Errorf("fatal error create user: %w", err)
	}
	if results.RowsAffected == 0 {
		return nil, fmt.Errorf("no rows inserted")
	}
	return user, nil
}

func DeleteUser(ctx context.Context, user *model.User) error {
	rowsaffected, err := gorm.G[model.User](dao.SC.Db).Where("user_id = ? AND user_name = ?", user.UserID, user.UserName).Delete(ctx)
	if err != nil {
		return fmt.Errorf("fatal error delete user: %w", err)
	}
	if rowsaffected != 0 {
		return nil
	} else {
		return fmt.Errorf("no record found, id: %v, name: %v", user.UserID, user.UserName)
	}

}

func UpdateUser(ctx context.Context, user *model.User) error {
	rowsaffected, err := gorm.G[model.User](dao.SC.Db).Where("user_id = ?", user.UserID).Update(ctx, "user_name", user.UserName)
	if err != nil {
		return fmt.Errorf("fatal error update user: %w", err)
	}
	if rowsaffected != 0 {
		return nil
	} else {
		return fmt.Errorf("no record found, id: %v, name: %v", user.UserID, user.UserName)
	}
}

func SelectUsers(ctx context.Context, user *model.User) ([]model.User, error) {

	users, err := gorm.G[model.User](dao.SC.Db).Where("user_name LIKE ?", "%"+user.UserName+"%").Find(ctx)

	if err != nil {
		return nil, fmt.Errorf("fatal error select user: %w", err)
	}

	return users, nil
}

func SelectUser(ctx context.Context, user *model.User) (*model.User, error) {

	resuser, err := gorm.G[model.User](dao.SC.Db).Where("user_id = ?", user.UserID).First(ctx)

	if err != nil {
		return nil, fmt.Errorf("fatal error select user: %w", err)
	}

	return &resuser, nil
}

func SelectUserByEmail(ctx context.Context, user *model.User) (*model.User, error) {

	resuser, err := gorm.G[model.User](dao.SC.Db).Where("user_email = ?", user.UserEmail).First(ctx)

	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fatal error select user: %w", err)
	}

	return &resuser, nil
}

func SelectUserByUserID(ctx context.Context, userID uint64) (*model.User, error) {

	resuser, err := gorm.G[model.User](dao.SC.Db).Where("user_id = ?", userID).First(ctx)

	if err != nil {
		return nil, fmt.Errorf("fatal error select user: %w", err)
	}

	return &resuser, nil
}

// UpdateUserProfile locks the user row with FOR UPDATE, optionally verifies
// expectedVersion for optimistic CAS, atomically updates fields and increments
// profile_version, and returns the previous avatar_url alongside the refreshed user.
func UpdateUserProfile(ctx context.Context, userID, expectedVersion uint64, updates map[string]any) (string, *model.User, error) {
	if len(updates) == 0 {
		user, err := SelectUserByUserID(ctx, userID)
		if err != nil {
			return "", nil, err
		}
		return user.AvatarURL, user, nil
	}

	var prevAvatar string
	var updated model.User
	err := dao.SC.Db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current model.User
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Select("user_id", "avatar_url", "profile_version").
			Where("user_id = ?", userID).
			Take(&current).Error; err != nil {
			return err
		}
		if expectedVersion != 0 && current.ProfileVersion != expectedVersion {
			return ErrProfileConflict
		}
		prevAvatar = current.AvatarURL
		nextUpdates := make(map[string]any, len(updates)+1)
		for k, v := range updates {
			nextUpdates[k] = v
		}
		nextUpdates["profile_version"] = current.ProfileVersion + 1
		if err := tx.Model(&model.User{}).Where("user_id = ?", userID).Updates(nextUpdates).Error; err != nil {
			return err
		}
		return tx.Where("user_id = ?", userID).Take(&updated).Error
	})
	if err != nil {
		return "", nil, err
	}
	return prevAvatar, &updated, nil
}
