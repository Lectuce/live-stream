package dao

import (
	"fmt"
	"live-stream/internal/config"
	"live-stream/internal/model"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

var SC *model.StorageContainer

func Initdb() {
	cfg := config.GlobalConfig
	dsn := cfg.Mysql.DSN()
	// fmt.Println("===调试 DSN:", dsn)
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	SC = &model.StorageContainer{
		Db: db,
	}
	if err != nil {
		panic(fmt.Errorf("unable to connect to mysql server, %v", err))
	}
	sqlDB, err := db.DB()
	if err != nil {
		panic(fmt.Errorf("get mysql connection pool: %w", err))
	}
	configureMySQLPool(sqlDB, cfg.Mysql)

	// if db.Migrator().HasTable(&model.Room{}) {
	// 	if err := db.Migrator().DropTable(&model.Room{}); err != nil {
	// 		panic(fmt.Errorf("数据库表 Room 迁移失败: %v", err))
	// 	}
	// }

	// if db.Migrator().HasTable(&model.User{}) {
	// 	if err := db.Migrator().DropTable(&model.User{}); err != nil {
	// 		panic(fmt.Errorf("数据库表 User 迁移失败: %v", err))
	// 	}
	// }

	// if db.Migrator().HasTable(&model.Danma{}) {
	// 	if err := db.Migrator().DropTable(&model.Danma{}); err != nil {
	// 		panic(fmt.Errorf("数据库表 Danma 迁移失败: %v", err))
	// 	}
	// }

	if err := db.AutoMigrate(&model.Room{}, &model.LiveSession{}); err != nil {
		panic(fmt.Errorf("Database table Room migration failed: %v", err))
	}
	if err := db.AutoMigrate(&model.User{}); err != nil {
		panic(fmt.Errorf("Database table User migration failed: %v", err))
	}
	if err := db.AutoMigrate(&model.UserFollow{}); err != nil {
		panic(fmt.Errorf("Database table UserFollow migration failed: %w", err))
	}
	if err := db.AutoMigrate(&model.Danma{}); err != nil {
		panic(fmt.Errorf("Database table Danma migration failed: %v", err))
	}
	if err := db.AutoMigrate(&model.LikeBatch{}); err != nil {
		panic(fmt.Errorf("Database table LikeBatch migration failed: %v", err))
	}
	if err := db.AutoMigrate(&model.LikeAggregationCheckpoint{}); err != nil {
		panic(fmt.Errorf("Database table LikeAggregationCheckpoint migration failed: %v", err))
	}

	if err := db.AutoMigrate(&model.Video{}, &model.VideoDanmaku{}); err != nil {
		panic(fmt.Errorf("Database table video migration failed: %v", err))
	}
	if err := db.AutoMigrate(&model.VideoBehavior{}, &model.VideoMetric{}, &model.VideoPlaySession{}); err != nil {
		panic(fmt.Errorf("Database video discovery migration failed: %w", err))
	}
	if err := db.AutoMigrate(&model.WatchHistory{}, &model.WatchHistoryState{}); err != nil {
		panic(fmt.Errorf("Database watch history migration failed: %w", err))
	}
	if err := db.AutoMigrate(&model.VideoReview{}, &model.AIReviewJob{}, &model.AIReviewFeedbackSample{}); err != nil {
		panic(fmt.Errorf("Database video review migration failed: %w", err))
	}
	if err := migrateVideoReviewIndex(db); err != nil {
		panic(fmt.Errorf("Database video review index migration failed: %w", err))
	}
	if err := migrateAIReviewJobIndex(db); err != nil {
		panic(fmt.Errorf("Database ai review job index migration failed: %w", err))
	}
	if err := migrateVideoCoverURLs(db); err != nil {
		panic(fmt.Errorf("Database video cover backfill failed: %w", err))
	}
	if err := db.AutoMigrate(&model.Post{}, &model.PostImage{}, &model.FeedEvent{}, &model.OutboxEvent{}, &model.FeedDeadLetter{}); err != nil {
		panic(fmt.Errorf("Database community migration failed: %w", err))
	}
	if err := db.AutoMigrate(&model.Comment{}, &model.CommentLike{}, &model.CommentReview{}, &model.CommentReport{}); err != nil {
		panic(fmt.Errorf("Database comment migration failed: %w", err))
	}

	if err := db.AutoMigrate(&model.ContentLike{}, &model.ContentStat{}, &model.FavoriteFolder{}, &model.FavoriteItem{}, &model.NotificationOutbox{}, &model.Notification{}, &model.Report{}, &model.ReportAction{}); err != nil {
		panic(fmt.Errorf("Database interaction migration failed: %w", err))
	}
	if err := migrateReports(db); err != nil {
		panic(fmt.Errorf("Database report migration failed: %w", err))
	}
	if err := migrateCommentTargets(db); err != nil {
		panic(fmt.Errorf("Database comment target migration failed: %w", err))
	}
	if err := migrateCommentReplyCounts(db); err != nil {
		panic(fmt.Errorf("Database comment reply_count migration failed: %w", err))
	}

	if err := migrateDanmaSequences(db); err != nil {
		panic(fmt.Errorf("Database danma sequence migration failed: %v", err))
	}

	fmt.Println("Connect success!")

}
