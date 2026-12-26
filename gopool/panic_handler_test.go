package gopool

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
)

// TestAsyncGlobalHandlerReachesNewPool #542 回归：NewPool 不预存缺省处理器，
// recoverRun 的 async 全局回退分支真实可达——async.SetPanicHandler 的注入对
// 未显式设置池级处理器的池（含包级默认池同路径）生效；显式设置优先；
// SetPanicHandler(nil) 清除显式设置、回到跟随全局。
func TestAsyncGlobalHandlerReachesNewPool(t *testing.T) {
	prev := async.GlobalPanicHandler()
	t.Cleanup(func() { async.SetPanicHandler(prev) })

	globalCh := make(chan any, 4)
	async.SetPanicHandler(func(_ context.Context, r any, _ []byte) {
		globalCh <- r
	})

	p := NewPool("follow-global", PoolOption{TaskChanBuffer: 4})
	waitGlobal := func(step string) {
		t.Helper()
		select {
		case r := <-globalCh:
			if r != step {
				t.Fatalf("async 全局 handler 收到 %v，期望 %q", r, step)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s：async 全局 handler 未被 NewPool 池的 panic 触发", step)
		}
	}

	p.Go(func() { panic("first") })
	waitGlobal("first")

	// 显式池级处理器优先于 async 全局。
	poolCh := make(chan any, 1)
	p.SetPanicHandler(func(_ context.Context, r any, _ []byte) { poolCh <- r })
	p.Go(func() { panic("explicit") })
	select {
	case r := <-poolCh:
		if r != "explicit" {
			t.Fatalf("池级 handler 收到 %v", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("显式 SetPanicHandler 未被调用")
	}
	select {
	case r := <-globalCh:
		t.Fatalf("显式设置后 panic 不应再进 async 全局：%v", r)
	default:
	}

	// nil 清除显式设置 ⇒ 回到跟随 async 全局。
	p.SetPanicHandler(nil)
	p.Go(func() { panic("after-clear") })
	waitGlobal("after-clear")
}
