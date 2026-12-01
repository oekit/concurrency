package async_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
)

func TestSpawnBasicResult(t *testing.T) {
	h := async.Spawn(context.Background(), "bypass-stats", func(ctx context.Context) (int, error) {
		return 42, nil
	})
	v, err := h.Wait(context.Background())
	if err != nil {
		t.Fatalf("Wait err = %v, want nil", err)
	}
	if v != 42 {
		t.Fatalf("Wait val = %d, want 42", v)
	}
	// 重复 Wait 拿同一份结果（句柄可多次读）；nil ctx 按 Background 处理
	// （经变量传参，SA1012 不让直接写 nil 字面量）
	var nilCtx context.Context = nil
	if v, _ = h.Wait(nilCtx); v != 42 {
		t.Fatalf("second Wait val = %d, want 42", v)
	}
	// Done 已关闭
	select {
	case <-h.Done():
	default:
		t.Fatal("Done must be closed after completion")
	}
}

func TestSpawnPropagatesError(t *testing.T) {
	want := errors.New("stats failed")
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (string, error) {
		return "", want
	})
	v, err := h.Wait(context.Background())
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if v != "" {
		t.Fatalf("val = %q, want zero", v)
	}
}

func TestSpawnPanicCollectedAsPanicError(t *testing.T) {
	var (
		mu       sync.Mutex
		reported any
	)
	async.SetPanicHandler(func(ctx context.Context, r any, stack []byte) {
		mu.Lock()
		reported = r
		mu.Unlock()
	})
	t.Cleanup(func() { async.SetPanicHandler(nil) })

	h := async.Spawn(context.Background(), "panicky-task", func(ctx context.Context) (int, error) {
		panic("bypass exploded")
	})
	v, err := h.Wait(context.Background())
	if v != 0 {
		t.Fatalf("val = %d, want zero on panic", v)
	}
	var pe *async.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want *PanicError", err)
	}
	if pe.Task != "panicky-task" {
		t.Fatalf("PanicError.Task = %q, want panicky-task", pe.Task)
	}
	// 汇报 ctx 携带 task 标签（#184 口径）：handler 侧经 TaskFromContext 可取
	// （TaskFromContext 对 nil ctx 容错返回空串，经变量传参避 SA1012）
	var nilCtx context.Context = nil
	if got := async.TaskFromContext(nilCtx); got != "" {
		t.Fatalf("TaskFromContext(nil) = %q, want empty", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if reported != "bypass exploded" {
		t.Fatalf("PanicHandler reported %v, want the panic value", reported)
	}
}

func TestSpawnDetachedFromParentCancel(t *testing.T) {
	// WithoutCancel 语义内置：parent 取消不波及旁路任务——fn 收到的 ctx
	// 与 parent 解耦（parent 取消后 fn 的 ctx 仍未 Done）
	ctx, cancel := context.WithCancel(context.Background())
	// fn 挂起到 parent cancel 落地后再检查（信号替代 sleep 赌窗口）；
	// cancel 幂等，失败路径 defer 也能放行任务不泄漏
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	inFn := make(chan struct{})
	h := async.Spawn(ctx, "detached", func(ctx context.Context) (string, error) {
		close(inFn) // fn 已就位
		<-releaseCtx.Done()
		select {
		case <-ctx.Done():
			return "", ctx.Err() // 不应发生：ctx 已脱离 parent
		default:
		}
		return "finished", nil
	})
	<-inFn
	cancel() // parent 取消（必然先于 fn 检查 ctx——由 release 挂起保证）
	release()
	v, err := h.Wait(context.Background())
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if v != "finished" {
		t.Fatalf("val = %q, want finished", v)
	}
}

func TestSpawnKeepsParentValues(t *testing.T) {
	// #211：values 经 Value 链保留（与 context.WithoutCancel 标准语义一致）
	// ——fn 内照常读到 parent 的请求作用域，主路径取消不波及旁路任务
	ctx, cancel := context.WithCancel(context.Background())
	ctx = context.WithValue(ctx, detachedKey{}, "spawn-scope")
	// fn 读完值后挂起，等 parent cancel 落地再返回：任务横跨取消窗口
	// （信号替代 sleep 赌窗口；cancel 幂等，失败路径 defer 也能放行）
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(ctx, "scoped", func(ctx context.Context) (string, error) {
		v, _ := ctx.Value(detachedKey{}).(string)
		<-releaseCtx.Done()
		return v, nil
	})
	cancel()
	release()
	v, err := h.Wait(context.Background())
	if err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
	if v != "spawn-scope" {
		t.Fatalf("val = %q, want spawn-scope（VALUES-LOST 回归）", v)
	}
}

func TestSpawnWaitTimesOutTaskKeepsRunning(t *testing.T) {
	started := make(chan struct{})
	finished := make(chan struct{})
	// 任务挂起在测试自有信号上：WaitUpTo 期间确定性未完成（不再靠 50ms sleep
	// 抢跑）；cancel 幂等，失败路径 defer 也能放行任务不泄漏
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(context.Background(), "slow", func(ctx context.Context) (int, error) {
		close(started)
		<-releaseCtx.Done()
		close(finished)
		return 7, nil
	})
	<-started

	v, err, timedOut := h.WaitUpTo(context.Background(), time.Millisecond)
	if !timedOut {
		t.Fatalf("timedOut = false, want true")
	}
	if err != nil {
		t.Fatalf("timed-out err = %v, want nil", err)
	}
	if v != 0 {
		t.Fatalf("timed-out val = %d, want zero", v)
	}

	// 放行后任务继续跑完（不受放弃影响）；后续 Wait 拿到真实结果
	release()
	<-finished
	v, err = h.Wait(context.Background())
	if err != nil || v != 7 {
		t.Fatalf("late Wait = (%d, %v), want (7, nil)", v, err)
	}
}

func TestSpawnWaitUpToZeroIsProbe(t *testing.T) {
	// 任务挂起在测试自有信号上：探活时确定性未完成（不再靠 20ms sleep 抢跑）；
	// cancel 幂等，失败路径 defer 也能放行任务不泄漏
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (int, error) {
		<-releaseCtx.Done()
		return 1, nil
	})
	// d<=0：非阻塞探活——未完成立即 true
	if _, _, timedOut := h.WaitUpTo(context.Background(), 0); !timedOut {
		t.Fatal("probe before completion must report timedOut")
	}
	if _, _, timedOut := h.WaitUpTo(context.Background(), -time.Second); !timedOut {
		t.Fatal("negative d must behave as probe")
	}
	// 放行任务跑完后探活拿到结果
	release()
	<-h.Done()
	v, err, timedOut := h.WaitUpTo(context.Background(), 0)
	if timedOut || err != nil || v != 1 {
		t.Fatalf("probe after completion = (%d, %v, %v), want (1, nil, false)", v, err, timedOut)
	}
}

func TestSpawnWaitUpToPrefersResultOnTie(t *testing.T) {
	// 结果与超时同刻就绪时偏向结果：任务已完成 ⇒ 任意 d 的 WaitUpTo 都返回结果
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (int, error) {
		return 3, nil
	})
	<-h.Done()
	for range 100 {
		v, err, timedOut := h.WaitUpTo(context.Background(), 0)
		if timedOut || err != nil || v != 3 {
			t.Fatalf("completed handle probe = (%d, %v, %v), want (3, nil, false)", v, err, timedOut)
		}
	}
}

func TestSpawnWaitRespectsCtxCancel(t *testing.T) {
	// 任务挂起在测试自有信号上：等待预算（5ms）内确定性不会完成，
	// 取消语义不再与 sleep 时长耦合；cancel 幂等，失败路径 defer 也能放行
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (int, error) {
		<-releaseCtx.Done()
		return 1, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	v, err := h.Wait(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if v != 0 {
		t.Fatalf("val = %d, want zero", v)
	}
	// 取消的只是等待：放行后任务照常完成
	release()
	v, err = h.Wait(context.Background())
	if err != nil || v != 1 {
		t.Fatalf("task must finish despite abandoned wait, got (%d, %v)", v, err)
	}
}

func TestSpawnWaitUpToContextCancelVsTimeout(t *testing.T) {
	// 任务挂起在测试自有信号上：1s 预算内确定性不会自己完成，
	// 「取消 vs 超时」的分支判定不再与 sleep 时长耦合
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (int, error) {
		<-releaseCtx.Done()
		return 1, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 与取消方同步（无 sleep 赌时序）：cancel 必然在等待期内落地
	trigger := make(chan struct{})
	go func() {
		<-trigger
		cancel()
	}()
	trigger <- struct{}{}
	// ctx 先取消 ⇒ (零值, ctx.Err(), false)——取消不是超时
	v, err, timedOut := h.WaitUpTo(ctx, time.Second)
	if timedOut {
		t.Fatal("context cancel must not be reported as timedOut")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want Canceled", err)
	}
	if v != 0 {
		t.Fatalf("val = %d, want zero", v)
	}
}

func TestSpawnConcurrentWaiters(t *testing.T) {
	// 多调用方同时等待同一份结果（fan-in join）：
	// 任务挂起等 8 个等待方全部就位再交付（信号替代 sleep 赌堆叠）；
	// cancel 幂等，失败路径 defer 也能放行任务不泄漏
	releaseCtx, release := context.WithCancel(context.Background())
	defer release()
	h := async.Spawn(context.Background(), "t", func(ctx context.Context) (int, error) {
		<-releaseCtx.Done()
		return 9, nil
	})
	entered := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			entered <- struct{}{} // 等待方已就位
			v, err := h.Wait(context.Background())
			if err != nil || v != 9 {
				t.Errorf("Wait = (%d, %v), want (9, nil)", v, err)
			}
			if _, _, timedOut := h.WaitUpTo(context.Background(), time.Second); timedOut {
				t.Errorf("WaitUpTo after completion must not report timedOut")
			}
		})
	}
	for range 8 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("等待方未就位")
		}
	}
	release() // 交付结果
	wg.Wait()
}

func TestSpawnNilFnCollectedAsPanicError(t *testing.T) {
	h := async.Spawn[struct{}](context.Background(), "nil-fn", nil)
	_, err := h.Wait(context.Background())
	var pe *async.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("nil fn must surface as *PanicError, got %v", err)
	}
	select {
	case <-h.Done():
	default:
		t.Fatal("Done must be closed even on nil fn")
	}
}

func TestSpawnMainPathJoinPattern(t *testing.T) {
	// godoc 的 git-ferry operation_log 同款：主路径 + 旁路限时 join
	// （旁路统计不再 sleep 模拟：限时 join 的被测语义与旁路快慢无关，
	// WaitUpTo 等待 Done 关闭即覆盖）
	h := async.Spawn(context.Background(), "operation-stats", func(ctx context.Context) (int, error) {
		return 128, nil
	})
	mainTotal := 64 // 模拟主路径列表查询（先于旁路完成）

	v, err, timedOut := h.WaitUpTo(context.Background(), time.Second)
	if timedOut || err != nil {
		t.Fatalf("join failed (timedOut=%v err=%v)", timedOut, err)
	}
	if v+mainTotal != 192 {
		t.Fatalf("joined total = %d, want 192", v+mainTotal)
	}
}
