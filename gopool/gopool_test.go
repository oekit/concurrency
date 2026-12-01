package gopool

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolOption_Defaults(t *testing.T) {
	def := DefaultPoolOption()
	if def.MaxIdleWorkers != 1000 || def.WorkerMaxAge != time.Minute || def.TaskChanBuffer != 1000 {
		t.Fatalf("默认值异常: %+v", def)
	}
	// 零值字段回填默认
	p := NewPool("t", PoolOption{})
	if p.opt.MaxIdleWorkers != 1000 || p.opt.WorkerMaxAge != time.Minute || p.opt.TaskChanBuffer != 1000 {
		t.Fatalf("零值回填异常: %+v", p.opt)
	}
	// 定制字段生效
	p2 := NewPool("t2", PoolOption{MaxIdleWorkers: 8, WorkerMaxAge: time.Second, TaskChanBuffer: 16})
	if p2.opt.MaxIdleWorkers != 8 || p2.opt.WorkerMaxAge != time.Second || p2.opt.TaskChanBuffer != 16 {
		t.Fatalf("定制异常: %+v", p2.opt)
	}
	// 部分定制 + 部分零值
	p3 := NewPool("t3", PoolOption{MaxIdleWorkers: 4})
	if p3.opt.MaxIdleWorkers != 4 || p3.opt.WorkerMaxAge != time.Minute || p3.opt.TaskChanBuffer != 1000 {
		t.Fatalf("混合定制异常: %+v", p3.opt)
	}
}

func TestPool_GoCtxGo(t *testing.T) {
	p := NewPool("basic", PoolOption{TaskChanBuffer: 64})
	var n atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		p.Go(func() {
			defer wg.Done()
			n.Add(1)
		})
	}
	wg.Wait()
	if n.Load() != 100 {
		t.Fatalf("执行数 = %d, want 100", n.Load())
	}
	// ctx 透传：CtxGo 的 ctx 到达 panic 处理器（见 Panic 测试）
	if p.CurrentWorkers() < 1 {
		t.Fatalf("worker 未拉起: %d", p.CurrentWorkers())
	}
}

func TestPool_PanicRecovered(t *testing.T) {
	p := NewPool("panic", PoolOption{TaskChanBuffer: 8})
	type captured struct {
		ctx context.Context
		r   any
	}
	ch := make(chan captured, 1)
	p.SetPanicHandler(func(ctx context.Context, r any, _ []byte) {
		ch <- captured{ctx: ctx, r: r}
	})
	defer p.SetPanicHandler(nil)

	done := make(chan struct{})
	type ctxKeyT struct{}
	ctxKey := context.WithValue(context.Background(), ctxKeyT{}, "v")
	p.CtxGo(ctxKey, func() {
		defer close(done)
		panic("boom")
	})

	<-done
	select {
	case got := <-ch:
		if got.r != "boom" {
			t.Fatalf("recover 值 = %v", got.r)
		}
		if got.ctx != ctxKey {
			t.Fatal("ctx 未透传到 panic 处理器")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("panic 处理器未被调用")
	}
}

// TestPool_PanicHandlerPanics 处理器自身 panic 被收编，进程不死。
func TestPool_PanicHandlerPanics(t *testing.T) {
	p := NewPool("handler-panic", PoolOption{TaskChanBuffer: 4})
	p.SetPanicHandler(func(context.Context, any, []byte) {
		panic("handler boom")
	})
	defer p.SetPanicHandler(nil)

	done := make(chan struct{})
	p.Go(func() {
		defer close(done)
		panic("orig")
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("任务未完成（处理器 panic 未被收编会打死进程）")
	}
}

// TestPool_QueueFullFallback 队列满回退：任务不丢、全部执行完。
func TestPool_QueueFullFallback(t *testing.T) {
	p := NewPool("fallback", PoolOption{TaskChanBuffer: 1})
	var n atomic.Int32
	var wg sync.WaitGroup
	release := make(chan struct{})
	for range 200 {
		wg.Add(1)
		p.Go(func() {
			defer wg.Done()
			<-release // 阻塞 worker 与队列，逼出回退路径
			n.Add(1)
		})
	}
	close(release)
	wg.Wait()
	if n.Load() != 200 {
		t.Fatalf("执行数 = %d, want 200", n.Load())
	}
}

// TestPool_TempWorkerBypass 超出 MaxIdleWorkers 的临时 worker 取完存量即退。
func TestPool_TempWorkerBypass(t *testing.T) {
	p := NewPool("temp", PoolOption{MaxIdleWorkers: 1, TaskChanBuffer: 256})
	var n atomic.Int32
	var wg sync.WaitGroup
	release := make(chan struct{})
	for range 100 {
		wg.Add(1)
		p.Go(func() {
			defer wg.Done()
			<-release
			n.Add(1)
		})
	}
	close(release)
	wg.Wait()
	if n.Load() != 100 {
		t.Fatalf("执行数 = %d, want 100", n.Load())
	}
}

// TestPool_WorkerMaxAge 老化退出：短龄 worker 处理完任务后应自行退出。
func TestPool_WorkerMaxAge(t *testing.T) {
	p := NewPool("age", PoolOption{WorkerMaxAge: 40 * time.Millisecond, TaskChanBuffer: 32})
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		p.Go(func() { defer wg.Done() })
	}
	wg.Wait()
	// 逐个送「查龄探针」收掉残留 worker：探针在被测 worker 的线程上、紧邻
	// 本轮查龄前一刻前推共享时钟（同 TestPool_AgedWorkerExitDrainsBacklog 的
	// 时钟注入手法）⇒ 该 worker 本轮查龄必判超龄退出——老化判定确定性成立，
	// 不依赖真实 maxage 等待（旧实现轮询 + 10ms sleep 赌真实时间流逝）。
	// 每轮恰好收掉一个 worker，循环至归零；探针直塞队列（绕开 CtxGo 的
	// 扩容 spawn），wg 配对 Add 防 bookkeeping 悬空。
	for i := 0; p.CurrentWorkers() > 0; i++ {
		probed := make(chan struct{})
		p.wg.Add(1)
		p.tasks <- task{ctx: context.Background(), f: func() {
			p.clock.Store(time.Now().Add(2 * time.Minute).UnixMilli())
			close(probed)
		}}
		select {
		case <-probed:
		case <-time.After(2 * time.Second):
			t.Fatalf("探针 %d 未被消费（worker=%d）", i+1, p.CurrentWorkers())
		}
	}
}

func TestPool_CloseDrains(t *testing.T) {
	p := NewPool("close", PoolOption{TaskChanBuffer: 64})
	var n atomic.Int32
	// 任务改信号占位：等首个任务被 worker 领走在途再 Close，其余仍在队列——
	// 「Close 必须既等在途又排空队列」由时序保证，不再靠 sleep 赌调度
	started := make(chan struct{}, 50)
	release := make(chan struct{})
	for range 50 {
		p.Go(func() {
			started <- struct{}{}
			<-release
			n.Add(1)
		})
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("首个任务未被 worker 领取")
	}
	close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n.Load() != 50 {
		t.Fatalf("Close 未排空: %d/50", n.Load())
	}
	if !p.Closed() {
		t.Fatal("Closed() = false")
	}
	// Close 幂等
	if err := p.Close(ctx); err != nil {
		t.Fatalf("二次 Close: %v", err)
	}
	// Close 后提交走旁路，仍然执行
	done := make(chan struct{})
	p.Go(func() { close(done) })
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close 后旁路任务未执行")
	}
}

func TestPool_CloseTimeout(t *testing.T) {
	p := NewPool("close-timeout", PoolOption{TaskChanBuffer: 8})
	release := make(chan struct{})
	p.Go(func() { <-release })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := p.Close(ctx); err != context.DeadlineExceeded {
		t.Fatalf("Close 超时 err = %v, want DeadlineExceeded", err)
	}
	close(release)
}

// TestDefaultPool 包级默认池基本功能与 panic 处理器注入。
func TestDefaultPool(t *testing.T) {
	called := make(chan struct{}, 1) // buffered：handler 发送不阻塞、不泄漏
	old := *defaultPool.panicHandler.Load()
	t.Cleanup(func() { defaultPool.SetPanicHandler(old) })
	SetPanicHandler(func(context.Context, any, []byte) { called <- struct{}{} })

	done := make(chan struct{})
	Go(func() { close(done) })
	<-done

	CtxGo(context.Background(), func() { panic("default-pool") })
	// handler 触发转 channel 信号（事件驱动），超时只在失败路径
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("默认池 panic 处理器未被调用")
	}
	if CurrentWorkers() < 0 {
		t.Fatal("CurrentWorkers 异常")
	}
}

// TestPool_ConcurrentSubmitAndClose 并发提交下不 panic（提交与 Close 的
// 竞态窗口以 closed 标记兜底：旁路执行，不丢不炸）。
func TestPool_ConcurrentSubmitAndClose(t *testing.T) {
	p := NewPool("concurrent", PoolOption{TaskChanBuffer: 16})
	// 提交方就位转信号（buffered 8：发送方不阻塞），8 个都就位后再 Close——
	// 竞态窗口保留（提交方仍在灌任务），不再靠 sleep 赌 goroutine 已调度
	entered := make(chan struct{}, 8)
	for range 8 {
		go func() {
			entered <- struct{}{}
			for range 50 {
				p.Go(func() { runtime.Gosched() })
			}
		}()
	}
	for range 8 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("提交方未就位")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p.Close(ctx) // 允许超时（并发提交方可能仍在灌任务），只验证不 panic
}

func BenchmarkGopool_Go(b *testing.B) {
	p := NewPool("bench", PoolOption{TaskChanBuffer: 1024})
	var n atomic.Int64
	b.ResetTimer()
	for range b.N {
		p.Go(func() { n.Add(1) })
	}
}

// TestPool_AgedWorkerExitDrainsBacklog 老化退出路径的 drain 对称性（#163）：
// 常驻 worker 查龄退出时必须先清空队列存量再退——与 close/临时 worker 两条退出
// 路径同等保证。直塞任务队列模拟「积压已存在、无新提交捞起」的形态（绕过
// CtxGo 的 len!=0 → spawn 检查）；时钟前推让老化判定确定性成立，不依赖真实等待。
// 旧实现直接 return：两个积压任务此后无人消费，测试超时失败。
func TestPool_AgedWorkerExitDrainsBacklog(t *testing.T) {
	p := NewPool("aged-drain", PoolOption{
		MaxIdleWorkers: 1,
		WorkerMaxAge:   time.Minute,
		TaskChanBuffer: 8,
	})
	// cleanup 用有界 Close：若 drain 对称性回归（积压无人消费、wg 计数悬空），
	// Close 返回超时错误而不是把测试进程挂死
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(closeCancel)
	t.Cleanup(func() { _ = p.Close(closeCtx) })

	started := make(chan struct{})
	release := make(chan struct{})
	p.Go(func() { close(started); <-release }) // W1：唯一常驻 worker 执行长任务
	<-started

	// 时钟直接前推超龄：now-createdAt > maxage 确定性成立（真实时钟下需等 maxage）
	p.clock.Store(time.Now().Add(2 * time.Minute).UnixMilli())

	// 直塞两个积压任务（drainTasks 经 runTask 归减 wg，需配套 Add）
	p.wg.Add(2)
	done := make(chan struct{}, 2)
	for range 2 {
		p.tasks <- task{ctx: context.Background(), f: func() { done <- struct{}{} }}
	}

	// W1 跑完长任务 → 查龄退出：退出前必须 drain 两个积压任务
	close(release)
	for i := range 2 {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("积压任务 %d 未被老化退出的 worker 消费（drain 对称性被破坏）", i+1)
		}
	}
}

// TestNewPool_MultipleOpts 叠加（#399）：此前只读 opts[0]，opts[1:] 静默
// 丢弃——多 opt 调用方的配置不生效且无告警。按序叠加、后者非零字段覆盖前者。
func TestNewPool_MultipleOpts(t *testing.T) {
	p := NewPool("multi-opt",
		PoolOption{MaxIdleWorkers: 8, TaskChanBuffer: 32},
		PoolOption{WorkerMaxAge: time.Second},
		PoolOption{TaskChanBuffer: 64},
	)
	if p.opt.MaxIdleWorkers != 8 {
		t.Errorf("MaxIdleWorkers = %d, want 8（opts[0] 生效）", p.opt.MaxIdleWorkers)
	}
	if p.opt.WorkerMaxAge != time.Second {
		t.Errorf("WorkerMaxAge = %v, want %v（opts[1] 生效——修复前被丢弃）",
			p.opt.WorkerMaxAge, time.Second)
	}
	if p.opt.TaskChanBuffer != 64 {
		t.Errorf("TaskChanBuffer = %d, want 64（opts[2] 覆盖 opts[0]）", p.opt.TaskChanBuffer)
	}
	p.Close(context.Background())
}
