package handler

import (
	"errors"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"live-stream/internal/config"
	"live-stream/internal/dao"
	"live-stream/internal/model"
	"live-stream/internal/service"
	"strconv"
)

func PrepareLive(c *gin.Context) {
	owner, ok := commentActor(c)
	if !ok {
		return
	}
	room, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil || room == 0 {
		c.JSON(400, gin.H{"message": "房间ID无效"})
		return
	}
	if _, err := config.LiveMediaConfig(); err != nil {
		c.JSON(503, gin.H{"message": "直播媒体尚未配置，请配置 LIVE_MEDIA_SECRET、LIVE_PUSH_BASE 和 LIVE_PLAY_BASE"})
		return
	}
	var req model.StartRoomRequest
	if !commentBody(c, &req) {
		return
	}
	if len([]rune(req.RoomTitle)) < 1 || len([]rune(req.RoomTitle)) > 100 {
		c.JSON(400, gin.H{"message": "标题需要1–100字"})
		return
	}
	result, err := service.PrepareLive(c.Request.Context(), room, owner, req.RoomTitle)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(404, gin.H{"message": "房间不存在或无权开播"})
		return
	}
	if err != nil {
		c.JSON(500, gin.H{"message": "申请推流失败"})
		return
	}
	c.JSON(200, gin.H{"data": result, "message": "请使用本场推流凭证连接 OBS"})
}

func StopMediaLive(c *gin.Context) {
	owner, ok := commentActor(c)
	if !ok {
		return
	}
	room, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil || room == 0 {
		c.JSON(400, gin.H{"message": "房间ID无效"})
		return
	}
	if err := service.StopMediaLive(c.Request.Context(), room, owner); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(404, gin.H{"message": "房间不存在或无权关播"})
		} else {
			c.JSON(500, gin.H{"message": "关播失败"})
		}
		return
	}
	c.JSON(200, gin.H{"message": "关播成功"})
}

func FollowingLive(c *gin.Context) {
	viewer, ok := commentActor(c)
	if !ok {
		return
	}
	before := uint64(0)
	if value := c.Query("cursor"); value != "" {
		var err error
		before, err = strconv.ParseUint(value, 10, 64)
		if err != nil || before == 0 {
			c.JSON(400, gin.H{"message": "游标无效"})
			return
		}
	}
	items := make([]model.HotRoomDTO, 0)
	q := dao.SC.Db.WithContext(c.Request.Context()).Table("rooms AS r").Select("r.room_id,r.room_title,r.owner_id,r.like_count,r.play_url,r.cover_url,u.user_name AS owner_username").Joins("JOIN user_follows AS f ON f.followee_id = r.owner_id AND f.follower_id = ?", viewer).Joins("JOIN users AS u ON u.user_id = r.owner_id").Where("r.status = 1")
	if before > 0 {
		q = q.Where("r.room_id < ?", before)
	}
	if err := q.Order("r.room_id DESC").Limit(21).Scan(&items).Error; err != nil {
		c.JSON(500, gin.H{"message": "读取关注直播失败"})
		return
	}
	more := len(items) > 20
	cursor := ""
	if more {
		items = items[:20]
		cursor = strconv.FormatUint(items[19].RoomID, 10)
	}
	for i := range items {
		items[i].CoverURL = service.DefaultRoomCoverURL(items[i].RoomID, items[i].CoverURL, items[i].PlayURL, 1)
	}
	c.JSON(200, gin.H{"data": model.LiveFeedPage{Items: items, HasMore: more, NextCursor: cursor}})
}

func UploadRoomCover(c *gin.Context) {
	if !trustedUploadOrigin(c) {
		c.JSON(403, gin.H{"message": "上传来源不允许"})
		return
	}
	owner, ok := commentActor(c)
	if !ok {
		return
	}
	roomID, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil || roomID == 0 {
		c.JSON(400, gin.H{"message": "房间ID无效"})
		return
	}
	encoded, ok := readAndNormalizeUploadedImage(c, coverImageSlot)
	if !ok {
		return
	}
	room, err := service.SaveRoomCustomCover(c.Request.Context(), roomID, owner, encoded)
	if errors.Is(err, service.ErrInvalidRoomID) || errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(404, gin.H{"message": "房间不存在"})
		return
	}
	if errors.Is(err, service.ErrNotRoomOwner) {
		c.JSON(403, gin.H{"message": "无权修改该直播间封面"})
		return
	}
	if err != nil {
		c.JSON(500, gin.H{"message": "保存直播间封面失败"})
		return
	}
	c.JSON(200, gin.H{"data": room, "message": "直播封面已更新"})
}

func DeleteRoomCover(c *gin.Context) {
	if !trustedUploadOrigin(c) {
		c.JSON(403, gin.H{"message": "操作来源不允许"})
		return
	}
	owner, ok := commentActor(c)
	if !ok {
		return
	}
	roomID, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil || roomID == 0 {
		c.JSON(400, gin.H{"message": "房间ID无效"})
		return
	}
	room, err := service.ResetRoomCoverToFrame(c.Request.Context(), roomID, owner)
	if errors.Is(err, service.ErrInvalidRoomID) || errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(404, gin.H{"message": "房间不存在"})
		return
	}
	if errors.Is(err, service.ErrNotRoomOwner) {
		c.JSON(403, gin.H{"message": "无权修改该直播间封面"})
		return
	}
	if err != nil {
		c.JSON(500, gin.H{"message": "重置直播间封面失败"})
		return
	}
	c.JSON(200, gin.H{"data": room, "message": "已切换为直播流自动抽帧封面"})
}

func ServeRoomCover(c *gin.Context) {
	roomID, err := strconv.ParseUint(c.Param("room_id"), 10, 64)
	if err != nil || roomID == 0 {
		c.Status(404)
		return
	}
	detail, err := service.RoomDetail(c.Request.Context(), roomID)
	if err != nil {
		c.Status(404)
		return
	}
	coverPath, err := service.ResolveRoomCoverPath(c.Request.Context(), detail)
	if err != nil {
		c.Status(404)
		return
	}
	serveJPEGFile(c, coverPath, "public, max-age=60")
}
