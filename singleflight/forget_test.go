package singleflight

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// waitForWaiter 轮询等待指定 key 的在飞 call 折叠到 ≥n 个 waiter（直读
// call.waiters，与 TestFlight_NilCtxTreatedAsBackground 同款手法）：fn 挂在
// release 信号上时 call 条目不会被清理，waiter 注册后计数必达——不 sleep 猜时序。
// callsWanted 兜底负断言：一旦观测到第 wanted 次以上的 fn 调用，说明新 call
// 被另起（回归场景的缺陷复现），立即判红而非干等到超时。
func waitForWaiter[T any](t *testing.T, f *Flight[T], key string, wantWaiters int32, calls *atomic.Int32, callsWanted int32) {
	t.Helper()
	for {
		if got := calls.Load(); got > callsWanted {
			t.Fatalf("fn 已被第 %d 次调用：新 call 未加入在飞条目（收尾误删）", got)
		}
		if v, ok := f.calls.Load(key); ok && v.(*call[T]).waiters.Load() >= wantWaiters {
			return
		}
		runtime.Gosched()
	}
}

// TestFlight_Forget_DoesNotDeleteNewerCall 回归测试：Forget 之后，本次调用
// 结束时的清理**不得**把同 key 的**新** call 一起删掉。
//
// 缺陷成因：清理是无条件 `f.calls.Delete(key)`。序列：
//
//	G1 注册 c1（慢 fn）→ Forget("k") 删掉 c1 → G2 注册 c2 → G1 结束 →
//
// Delete("k") 把 **c2** 一起删掉 → G3 于是又起了第三次 fn
//
// ⇒「同 key 只执行一次 fn」的承诺被打破。x/sync/singleflight 用
// `if g.m[key] == c` 判同一。
//
// 时序全走测试自有 hook 通道：G1 的收尾（清理）以 `<-firstDone`（Do 返回后
// defer close）为确定性证据；G3 的加入以直读 c2.waiters 为确定性证据——
// 无 sleep 猜「清理是否已跑完」。
func TestFlight_Forget_DoesNotDeleteNewerCall(t *testing.T) {
	f := New[int]()

	var calls atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseSecond := make(chan struct{})

	// G1：慢 fn，注册 c1。
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone) // Do 返回 ⇒ 其收尾（清理）必然已完成
		_, _ = f.Do(context.Background(), "k", func(ctx context.Context) (int, error) {
			calls.Add(1)
			close(firstStarted)
			<-releaseFirst
			return 1, nil
		})
	}()
	<-firstStarted

	// Forget：c1 从 map 里摘掉。
	f.Forget("k")

	// G2：注册 c2（同 key，**仍在飞行中**的慢 fn）。
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		_, _ = f.Do(context.Background(), "k", func(ctx context.Context) (int, error) {
			calls.Add(1)
			close(secondStarted)
			<-releaseSecond
			return 2, nil
		})
	}()
	<-secondStarted

	// G1 结束：它的清理**不得**删掉还在飞行中的 c2。
	close(releaseFirst)
	<-firstDone // G1 的 Do 已返回 ⇒ 清理（CompareAndDelete）已完成

	// G3 到达：c2 仍在飞行中 ⇒ 应**加入**它，而不是另起一次 fn。
	// （若 G1 的清理误删了 c2，G3 会另起一次 fn 并**立即**返回。）
	thirdDone := make(chan struct{})
	go func() {
		defer close(thirdDone)
		_, _ = f.Do(context.Background(), "k", func(ctx context.Context) (int, error) {
			calls.Add(1)
			return 3, nil
		})
	}()
	// G3 已确定性注册为 c2 的 waiter（直读 waiters）；若 fn 被第三次调用，
	// waitForWaiter 内的负断言立即判红——无时间窗猜运气。
	waitForWaiter(t, f, "k", 1, &calls, 2)

	if got := calls.Load(); got != 2 {
		t.Fatalf("fn 执行次数 = %d，期望 2（G1 的清理误删了仍在飞行中的 G2 ⇒ G3 又起了一次）", got)
	}
	close(releaseSecond)
	<-secondDone
	<-thirdDone
}

// TestFlight_Forget_AllowsRerun 回归护栏：Forget 后同 key 可重新执行 fn
// （既有口径）。
func TestFlight_Forget_AllowsRerun(t *testing.T) {
	f := New[int]()
	var calls atomic.Int32
	fn := func(ctx context.Context) (int, error) {
		calls.Add(1)
		return 1, nil
	}
	_, _ = f.Do(context.Background(), "k", fn)
	f.Forget("k")
	_, _ = f.Do(context.Background(), "k", fn)
	if got := calls.Load(); got != 2 {
		t.Fatalf("fn 执行次数 = %d，期望 2（Forget 后应可重入）", got)
	}
}

// TestFlight_ConcurrentDedup 回归护栏：同 key 并发只执行一次 fn（既有口径）。
// leader 的 fn 挂在 release 信号上，15 个 waiter 全部确定性注册（直读
// waiters）后才放行——折叠窗口不靠 sleep 堆时序。
func TestFlight_ConcurrentDedup(t *testing.T) {
	f := New[int]()
	var calls atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, _ = f.Do(context.Background(), "k", func(ctx context.Context) (int, error) {
				calls.Add(1)
				<-release
				return 1, nil
			})
		})
	}
	waitForWaiter(t, f, "k", 15, &calls, 1)
	close(release)
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("fn 执行次数 = %d，期望 1", got)
	}
}
