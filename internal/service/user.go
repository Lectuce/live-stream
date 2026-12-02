package service

import (
	"context"
	"errors"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"log"
	"time"
)

var userProfileCache = newTTLPageCache(15*time.Second, 4096, func(u *model.User) *model.User {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
})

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
		return userProfileCache.getOrLoad(c, dao.SC.Db, dao.SC.Redis, fmt.Sprint(userID), load)
	}
	return load()
}
