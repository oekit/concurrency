package batch

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestPeriodicalExecutor_IntervalZeroIdleExitFlushesPending interval<=0 的
// 后台循环空闲摘牌前必须排空容器积压：旧实现只置 background=false 就返回，
// 未满批任务留在容器里，下次 Add 前无人消费、Wait 也因 !background 直接
// 返回 ⇒ 尾部批次永久丢失（core#deep-1223）。
func TestPeriodicalExecutor_IntervalZeroIdleExitFlushesPending(t *testing.T) {
	tk := newManualTicker()
	col := newCollector(8)
	base := time.Unix(100, 0)
	var clockNanos atomic.Int64
	clockNanos.Store(base.UnixNano())
	e := NewPeriodicalExecutor(0, &bulkContainer{max: 100, do: col.execute},
		WithBatchTicker(func(time.Duration) Ticker { return tk }),
		WithBatchClock(func() time.Time { return time.Unix(0, clockNanos.Load()) }),
	)

	e.Add("a") // 启动后台；不足批且无 needsFlush 唤醒，任务留在容器
	clockNanos.Store(base.Add(time.Duration(idleExitRounds) * idleProbeInterval).UnixNano())
	tk.fire() // 触发空闲探活 → 排空并摘牌退出

	deadline := time.Now().Add(2 * time.Second)
	for {
		e.mu.Lock()
		running := e.background
		e.mu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("interval<=0 空闲探活未摘牌退出")
		}
		time.Sleep(time.Millisecond)
	}

	got := collectExec(t, col, 1)
	if len(got) != 1 || got[0] != "a" {
		t.Fatalf("空闲退出前未排空积压: got %v, want [a]", got)
	}
	e.Wait()
}

// TestPeriodicalExecutor_WaitFlushesWhenNoBackground 后台不在跑时 Wait 仍须
// Flush 当前积压：background=false 不代表容器为空，旧实现直接 return 会让
// 尾部批次丢失（core#deep-1223）。
func TestPeriodicalExecutor_WaitFlushesWhenNoBackground(t *testing.T) {
	tk := newManualTicker()
	col := newCollector(8)
	e := NewPeriodicalExecutor(0, &bulkContainer{max: 100, do: col.execute},
		WithBatchTicker(func(time.Duration) Ticker { return tk }))

	// 模拟「无后台循环但有容器积压」（空闲摘牌遗留/直写容器形态）。
	e.mu.Lock()
	e.container.AddTask("orphan")
	e.mu.Unlock()

	e.Wait()

	select {
	case tasks := <-col.ch:
		if len(tasks) != 1 || tasks[0] != "orphan" {
			t.Fatalf("Wait 排空结果 = %v, want [orphan]", tasks)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("后台未运行时 Wait 未 Flush 容器积压（尾部批次丢失）")
	}
}
