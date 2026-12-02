package service

import (
	"context"
	"fmt"
	"time"

	"live-stream/internal/dao"
	"live-stream/internal/kafka"
	"live-stream/internal/repo"
)

var (
	favoriteFolderOwnerCache = newTTLPageCache(5*time.Second, 8192, func(ok bool) bool { return ok })
	publicVideoMetaCache     = newTTLPageCache(5*time.Second, 8192, func(ok bool) bool { return ok })
)

func InvalidateFavoriteFolderOwner(folderID, owner uint64) {
	if dao.SC == nil {
		return
	}
	favoriteFolderOwnerCache.invalidateKey(dao.SC.Db, dao.SC.Redis, fmt.Sprintf("%d:%d", folderID, owner))
}

func InvalidatePublicVideoCache(videoID uint64) {
	if dao.SC == nil {
		return
	}
	publicVideoMetaCache.invalidateKey(dao.SC.Db, dao.SC.Redis, fmt.Sprint(videoID))
}

func ChangeFavoriteFolder(ctx context.Context, id, owner uint64, name string, remove bool) error {
	if err := repo.ChangeFavoriteFolder(ctx, id, owner, name, remove); err != nil {
		return err
	}
	if remove {
		InvalidateFavoriteFolderOwner(id, owner)
		dao.DeleteFavoriteFolderCache(ctx, id)
	}
	return nil
}

func ensureFavoriteFolderOwner(ctx context.Context, folderID, owner uint64) error {
	if dao.SC != nil && dao.SC.Db != nil {
		_, err := favoriteFolderOwnerCache.getOrLoad(ctx, dao.SC.Db, dao.SC.Redis, fmt.Sprintf("%d:%d", folderID, owner), func() (bool, error) {
			if err := repo.CheckFavoriteFolderOwner(ctx, folderID, owner); err != nil {
				return false, err
			}
			return true, nil
		})
		return err
	}
	return repo.CheckFavoriteFolderOwner(ctx, folderID, owner)
}

func ensurePublicVideoTarget(ctx context.Context, videoID uint64) error {
	if dao.SC != nil && dao.SC.Db != nil {
		_, err := publicVideoMetaCache.getOrLoad(ctx, dao.SC.Db, dao.SC.Redis, fmt.Sprint(videoID), func() (bool, error) {
			if err := repo.CheckPublicVideo(ctx, videoID); err != nil {
				return false, err
			}
			return true, nil
		})
		return err
	}
	return repo.CheckPublicVideo(ctx, videoID)
}

func SetFavorite(ctx context.Context, folderID, videoID, owner uint64, save bool) error {
	if dao.SC != nil && dao.SC.Redis != nil && kafka.FavoriteProducerReady() {
		if err := ensureFavoriteFolderOwner(ctx, folderID, owner); err != nil {
			return err
		}
		if save {
			if err := ensurePublicVideoTarget(ctx, videoID); err != nil {
				return err
			}
		}
		changed, cacheErr := dao.ApplyFavoriteCache(ctx, folderID, videoID, save, func(c context.Context) ([]uint64, error) {
			return repo.FolderVideoIDs(c, folderID)
		})
		if cacheErr == nil {
			if !changed {
				return nil
			}
			if sendErr := kafka.SendFavoriteEvent(ctx, repo.FavoriteBatchItem{
				FolderID: folderID,
				VideoID:  videoID,
				Saved:    save,
			}); sendErr == nil {
				return nil
			}
		}
	}
	return repo.SetFavorite(ctx, folderID, videoID, owner, save)
}
