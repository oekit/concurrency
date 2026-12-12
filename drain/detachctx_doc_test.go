package drain

// DetachCtx 的 Deadline 契约事实断言（issue #494）。
//
// 实现走 stdlib context.WithoutCancel，其契约即「returns no Deadline」——
// 入参带 deadline 的 ctx 脱钩后 Deadline() 返回 ok=false。文档曾把「超时」
// 列为原样保留的一侧，与实现相反（P2-7）。
//
// 这条用例把契约钉死：防未来有人「顺手修成保留 deadline」（看起来像补文档
// 承诺的 bug，实际是破坏 WithoutCancel 语义——取消面会随入参 deadline 到点
// 而非只走脱钩后重建的通路）且无测试拦截。

import (
	"context"
	"testing"
	"time"
)

// TestDetachCtxDropsInputDeadline 带 WithTimeout 的 ctx 调 DetachCtx 后：
// Deadline() ok==false（WithoutCancel 返回 no Deadline）、Err()==nil
// （取消传播切断）、值保留；超时须在脱钩后 WithTimeout 重建。
func TestDetachCtxDropsInputDeadline(t *testing.T) {
	type k struct{}
	base, cancel := context.WithTimeout(
		context.WithValue(context.Background(), k{}, "v"), time.Hour)
	defer cancel()

	// 前置条件：入参确实带 deadline，否则本用例测的是空集。
	if _, ok := base.Deadline(); !ok {
		t.Fatal("前置条件失败：入参 ctx 应带 Deadline")
	}

	detached := DetachCtx(base, Budget(time.Minute))

	if _, ok := detached.Deadline(); ok {
		t.Fatal("DetachCtx 脱钩后不应保留入参 Deadline（WithoutCancel 契约 returns no Deadline，#494）" +
			"——此处变绿说明有人改成了「保留 deadline」，破坏 WithoutCancel 语义")
	}
	if err := detached.Err(); err != nil {
		t.Fatalf("脱钩后不应带取消错误（取消传播切断）, got: %v", err)
	}
	if got := detached.Value(k{}); got != "v" {
		t.Fatalf("脱钩应保留 ctx 值, got: %v", got)
	}

	// 文档承诺的正确姿势：超时在脱钩后重建（重建出的 deadline 正常）。
	rebuilt, rebuildCancel := context.WithTimeout(detached, time.Minute)
	defer rebuildCancel()
	if _, ok := rebuilt.Deadline(); !ok {
		t.Fatal("脱钩后 WithTimeout 应能重建 Deadline（文档指路的用法）")
	}
}
