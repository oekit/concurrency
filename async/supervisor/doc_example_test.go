package supervisor

// 本文件是 Group godoc「典型用法」（group.go）的可编译钉子（#558）：
// 示例曾引用不存在的 WithGroupValid ⇒ 用户照抄编译失败。Example 不带 Output
// 注释 ⇒ go test 只编译不执行：示例里的每个符号（NewGroup / WithGroupTask /
// Reconcile 等）与签名必须真实存在，再漂移即编译红。

import (
	"context"
	"fmt"
	"time"

	"github.com/oekit/concurrency/loop"
)

type exampleGroupBot struct {
	ID    int
	Token string
}

func (b exampleGroupBot) Run(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func loadExampleGroupBots(ctx context.Context) ([]exampleGroupBot, error) {
	return nil, ctx.Err()
}

func Example_groupDoc() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	g := NewGroup(ctx, func(b exampleGroupBot) string { return fmt.Sprintf("%d:%s", b.ID, b.Token) },
		func(ctx context.Context, b exampleGroupBot) error { return b.Run(ctx) }, // 常驻，ctx 取消后返回
		WithGroupTask("bot"),
	)
	defer g.Wait() // 配合 Stop 做排水
	loop.Run(ctx, loop.Config{Interval: 30 * time.Second}, func(ctx context.Context) {
		bots, err := loadExampleGroupBots(ctx)
		if err != nil {
			return // 拉不到目标集就保持现状，别把全部循环停掉
		}
		// 规格不完整的目标由调用方在传给 Reconcile 前过滤掉（库不提供 Valid 开关：
		// 目标从集合里消失就是「停掉」的唯一语义，过滤掉 = 让对齐全停它）
		live := make([]exampleGroupBot, 0, len(bots))
		for _, b := range bots {
			if b.Token != "" {
				live = append(live, b)
			}
		}
		g.Reconcile(live)
	})
}
