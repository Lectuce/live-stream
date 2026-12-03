package service

import (
	"context"
	"errors"
	"live-stream/internal/config"
	"live-stream/internal/model"
	"live-stream/internal/repo"
	"log"
)

var ErrInvalidOwnerID = errors.New("user already has a room")
var ErrInvalidRoomID = errors.New("room is not exist")
var ErrNotRoomOwner = errors.New("only room owner can operate")

func CreateRoom(c context.Context, ownerID uint64, req *model.CreateRoomRequest) (*model.Room, error) {
	if req == nil {
		return nil, errors.New("create room request is nil")
	}
	var room model.Room
	room = model.Room{
		OwnerID:   ownerID,
		RoomTitle: req.Title,
		Status:    0,
	}
	// 查询用户ID是否拥有房间
	resroom, err := repo.SelectRoomByOwnerID(c, ownerID)
	if err != nil {
		log.Printf("create room failed: %v", err)
		return nil, err
	}
	// 如果该用户ID已经创建过房间
	if resroom != nil {
		return nil, ErrInvalidOwnerID
	}
	newRoom, err := repo.CreateRoom(c, &room)
	if err != nil {
		log.Printf("create room failed: %v", err)
		return nil, err
	}
	return newRoom, nil
}

func ListRooms(c context.Context) ([]model.HotRoomDTO, error) {
	var rooms []model.HotRoomDTO
	limit := config.GlobalConfig.StreamList.Count
	if limit <= 0 {
		limit = 20
	}
	rooms, err := repo.SelectRankedRooms(c, limit)
	if err != nil {
		log.Printf("list rooms failed: %v", err)
		return nil, err
	}
	for i := range rooms {
		rooms[i].CoverURL = DefaultRoomCoverURL(rooms[i].RoomID, rooms[i].CoverURL, rooms[i].PlayURL, 1)
	}
	return rooms, nil
}

func GetRoomByOwnerID(ctx context.Context, ownerID uint64) (*model.Room, error) {
	room, err := repo.SelectRoomByOwnerID(ctx, ownerID)
	if err != nil || room == nil {
		return room, err
	}
	room.CoverURL = DefaultRoomCoverURL(room.RoomID, room.CoverURL, room.PlayURL, room.Status)
	return room, nil
}

func RoomDetail(c context.Context, roomID uint64) (*model.RoomDetail, error) {
	detail, err := repo.SelectRoomDetail(c, roomID)
	if err != nil {
		log.Printf("room detail failed: %v", err)
		return nil, err
	}
	detail.CoverURL = DefaultRoomCoverURL(detail.RoomID, detail.CoverURL, detail.PlayURL, detail.Status)
	return &detail, nil
}

func UpdateRoom(c context.Context, updateReq *model.UpdateRoomRequest, loginID uint64, roomID uint64) (*model.Room, error) {
	if updateReq == nil {
		return nil, errors.New("update room request is nil")
	}
	room, err := repo.SelectRoomByRoomID(c, roomID)
	if err != nil {
		log.Printf("room update failed: %v", err)
		return nil, err
	}
	if room == nil {
		return nil, ErrInvalidRoomID
	}
	// 房主权限校验
	if room.OwnerID != loginID {
		return nil, ErrNotRoomOwner
	}
	roomTitle := updateReq.RoomTitle
	err = repo.UpdateRoom(c, roomID, roomTitle)
	if err != nil {
		log.Printf("room update failed: %v", err)
		return nil, err
	}
	room, err = repo.SelectRoomByRoomID(c, roomID)
	if err != nil {
		log.Printf("room update failed: %v", err)
		return nil, err
	}

	return room, nil

}
