package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"

	"github.com/Akegarasu/blivedm-go/client"
	"github.com/Akegarasu/blivedm-go/message"
)

// 简单封装：把弹幕写入 Redis Stream
type StreamWriter struct {
	rdb       *redis.Client
	streamKey string
}

func NewStreamWriter(rdb *redis.Client, streamKey string) *StreamWriter {
	return &StreamWriter{rdb: rdb, streamKey: streamKey}
}

func (w *StreamWriter) AddDanmu(ctx context.Context, roomID int64, uname, uid, text string, ts time.Time, raw string) error {
	fields := map[string]interface{}{
		"room_id": roomID,
		"uid":     uid,
		"uname":   uname,
		"text":    text,
		"ts":      ts.UnixMilli(),
		"raw":     raw, // 保留原文，后续可做二次解析
	}
	_, err := w.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: w.streamKey,
		Values: fields,
	}).Result()
	return err
}

func mustEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	_ = godotenv.Load() // 允许从 .env 读取（本地开发友好）

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	roomIDStr := mustEnv("ROOM_ID", "")
	if roomIDStr == "" {
		log.Fatal("missing ROOM_ID (房间号)")
	}
	roomID, err := strconv.ParseInt(roomIDStr, 10, 64)
	if err != nil {
		log.Fatalf("invalid ROOM_ID: %v", err)
	}

	redisAddr := mustEnv("REDIS_ADDR", "127.0.0.1:6379")
	redisPwd := mustEnv("REDIS_PASSWORD", "")
	redisDBStr := mustEnv("REDIS_DB", "0")
	redisDB, _ := strconv.Atoi(redisDBStr)
	streamKey := mustEnv("STREAM_KEY", fmt.Sprintf("dm:room:%d", roomID))

	// Redis 客户端
	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: redisPwd,
		DB:       redisDB,
	})
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}
	writer := NewStreamWriter(rdb, streamKey)
	log.Printf("[init] redis ok, stream=%s", streamKey)

	// blivedm-go 客户端
	c := client.NewClient(int(roomID))
	// 监听基本弹幕事件
	c.OnDanmaku(func(d *message.Danmaku) {
		// d.Sender.Uname: 昵称
		// d.Sender.Uid  : UID（注意是 Uid 而不是 UID）
		uid := strconv.FormatInt(int64(d.Sender.Uid), 10)

		if err := writer.AddDanmu(ctx, roomID, d.Sender.Uname, uid, d.Content, time.Now(), d.Raw); err != nil {
			log.Printf("[xadd] failed: %v", err)
		} else {
			log.Printf("[dm] %s(%s): %s", d.Sender.Uname, uid, d.Content)
		}
	})
	// 其它事件（礼物/上舰/SC/开播）也可以按需监听：
	// c.OnGift(func(g *message.Gift) { ... })
	// c.OnSuperChat(func(sc *message.SuperChat) { ... })
	// c.OnGuardBuy(func(g *message.GuardBuy) { ... })

	// 启动（Start 非阻塞，成功时很快返回 nil）
	if err := c.Start(); err != nil {
		log.Fatalf("[blivedm] start failed: %v", err)
	}
	log.Println("[blivedm] started")

	// 优雅退出：等待 Ctrl+C
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("[quit] signal received, stopping...")
	c.Stop()

}
