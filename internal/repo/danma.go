package repo

import (
	"context"
	"fmt"
	"live-stream/internal/dao"
	"live-stream/internal/model"

	"gorm.io/gorm"
)

func CreateDanma(ctx context.Context, danma *model.Danma) (*model.Danma, error) {
	// err := gorm.G[model.User](model.DB.DB).Create(ctx, user)
	// if err != nil {
	// 	panic(fmt.Errorf("创建用户失败: %w", err))
	// }
	results := gorm.WithResult()
	err := gorm.G[model.Danma](dao.SC.Db, results).Create(ctx, danma)
	if err != nil {
		return nil, fmt.Errorf("fatal error create user: %w", err)
	}
	if results.RowsAffected == 0 {
		return nil, fmt.Errorf("no rows inserted")
	}

	return danma, nil
}

func SelectUserDanmas(ctx context.Context, danma *model.Danma) ([]model.Danma, error) {

	danmas, err := gorm.G[model.Danma](dao.SC.Db).Where("user_id = ?", danma.UserID).Find(ctx)

	if err != nil {
		return nil, fmt.Errorf("fatal error select user damas: %w", err)
	}

	return danmas, nil
}

func SelectRoomDanmas(ctx context.Context, danma *model.Danma) ([]model.Danma, error) {

	danmas, err := gorm.G[model.Danma](dao.SC.Db).Where("room_id = ?", danma.RoomID).Find(ctx)

	if err != nil {
		return nil, fmt.Errorf("fatal error select room danmas: %w", err)
	}

	return danmas, nil
}

func DeleteUserDanmasFromRoom(ctx context.Context, danma *model.Danma) error {
	rowsaffected, err := gorm.G[model.Danma](dao.SC.Db).Where("user_id = ? AND room_id = ?", danma.UserID, danma.RoomID).Delete(ctx)
	if err != nil {
		return fmt.Errorf("fatal error delete user danmas from room: %w", err)
	}
	if rowsaffected != 0 {
		return nil
	} else {
		return fmt.Errorf("no danma record found, user_id: %v, room_id: %v", danma.UserID, danma.RoomID)
	}

}

func DeleteUserDanma(ctx context.Context, danma *model.Danma) error {
	rowsaffected, err := gorm.G[model.Danma](dao.SC.Db).Where("user_id = ? ", danma.UserID).Delete(ctx)
	if err != nil {
		return fmt.Errorf("fatal error delete user danmas: %w", err)
	}
	if rowsaffected != 0 {
		return nil
	} else {
		return fmt.Errorf("no danma record found, user_id: %v", danma.UserID)
	}
}

func DeleteRoomDanma(ctx context.Context, danma *model.Danma) error {
	rowsaffected, err := gorm.G[model.Danma](dao.SC.Db).Where("room_id = ? ", danma.RoomID).Delete(ctx)
	if err != nil {
		return fmt.Errorf("fatal error delete user danmas: %w", err)
	}
	if rowsaffected != 0 {
		return nil
	} else {
		return fmt.Errorf("no danma record found in room_id: %v", danma.RoomID)
	}
}

// SelectRoomHistoryFloorID returns the oldest retained message ID within a
// room's latest maxItems capacity window, or 0 when the room has <= maxItems.
func SelectRoomHistoryFloorID(ctx context.Context, roomID uint64, maxItems int) (uint64, error) {
	if maxItems <= 0 {
		return 0, nil
	}
	var floorID uint64
	err := dao.SC.Db.WithContext(ctx).
		Model(&model.Danma{}).
		Select("id").
		Where("room_id = ?", roomID).
		Order("id DESC").
		Offset(maxItems - 1).
		Limit(1).
		Scan(&floorID).Error
	if err != nil {
		return 0, fmt.Errorf("select room history floor id failed: %w", err)
	}
	return floorID, nil
}

func SelectMessageByCursor(ctx context.Context, roomID uint64, beforeID uint64, limit int, minID uint64) ([]model.Danma, error) {
	query := dao.SC.Db.WithContext(ctx).
		Where("room_id = ?", roomID)
	if minID > 0 {
		query = query.Where("id >= ?", minID)
	}
	if beforeID > 0 {
		query = query.Where("id < ?", beforeID)
	}
	var danmas []model.Danma
	err := query.Order("id DESC").Limit(limit).Find(&danmas).Error
	if err != nil {
		return nil, fmt.Errorf("select messages by cursor failed: %w", err)
	}
	return danmas, nil
}

