package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/timex/clocktest"
)

func newTestThrottle[K comparable](window time.Duration, clock *clocktest.FakeClock) *Throttle[K] {
	return NewThrottle[K](window, WithThrottleClock(clock.Now))
}

// TestThrottle_FirstThenSuppress 钉住核心契约：窗口内首个放行、后续静默抑制，
// 且被抑制的调用**不执行 fn**、**不报错**。
func TestThrottle_FirstThenSuppress(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	var runs atomic.Int32
	fn := func(context.Context) error { runs.Add(1); return nil }

	for i := range 4 {
		ran, err := th.Do(context.Background(), "k1", fn)
		if err != nil {
			t.Fatalf("第 %d 次调用返回错误: %v", i, err)
		}
		want := i == 0 // 只有第一次放行
		if ran != want {
			t.Fatalf("第 %d 次 ran=%v，want %v", i, ran, want)
		}
	}

	if got := runs.Load(); got != 1 {
		t.Fatalf("fn 只该执行 1 次，got %d", got)
	}
	if got := th.Suppressed(); got != 3 {
		t.Fatalf("抑制计数应为 3，got %d", got)
	}
}

// TestThrottle_WindowElapsesReleasesAgain 钉住窗口以「上次放行时刻」为锚点：
// 满窗口后再次放行一次。
func TestThrottle_WindowElapsesReleasesAgain(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	var runs atomic.Int32
	fn := func(context.Context) error { runs.Add(1); return nil }

	if ran, _ := th.Do(context.Background(), "k", fn); !ran {
		t.Fatal("首次应放行")
	}
	clock.Advance(59 * time.Second)
	if ran, _ := th.Do(context.Background(), "k", fn); ran {
		t.Fatal("窗口未满应抑制")
	}
	clock.Advance(time.Second) // 恰好满 60s
	if ran, _ := th.Do(context.Background(), "k", fn); !ran {
		t.Fatal("窗口期满应重新放行")
	}
	if got := runs.Load(); got != 2 {
		t.Fatalf("fn 应执行 2 次，got %d", got)
	}
}

// TestThrottle_KeyIsolation 钉住按 key 独立记账：不同 key 互不抑制。
func TestThrottle_KeyIsolation(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[uint](time.Minute, clock)

	var runs atomic.Int32
	fn := func(context.Context) error { runs.Add(1); return nil }

	if ran, _ := th.Do(context.Background(), uint(1), fn); !ran {
		t.Fatal("key=1 首次应放行")
	}
	if ran, _ := th.Do(context.Background(), uint(2), fn); !ran {
		t.Fatal("key=2 是另一个 key，应放行")
	}
	if ran, _ := th.Do(context.Background(), uint(1), fn); ran {
		t.Fatal("key=1 窗口内应抑制")
	}
	if got := runs.Load(); got != 2 {
		t.Fatalf("fn 应执行 2 次，got %d", got)
	}
}

// TestThrottle_ErrorRollsBackStamp 钉住：写失败 ⇒ 撤销戳 ⇒ 下一个调用立刻可重试。
//
// 这是本包最容易写错的一条：写失败等于「没写」，若仍记成已消费，时间戳会整整
// 一个窗口得不到更新。
func TestThrottle_ErrorRollsBackStamp(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	boom := errors.New("落库失败")
	ran, err := th.Do(context.Background(), "k", func(context.Context) error { return boom })
	if !ran || !errors.Is(err, boom) {
		t.Fatalf("首次应放行并透传原始错误，got ran=%v err=%v", ran, err)
	}

	// 窗口内（时钟未推进）也必须能重试
	ran, err = th.Do(context.Background(), "k", func(context.Context) error { return nil })
	if !ran || err != nil {
		t.Fatalf("失败后应撤销戳，窗口内即可重试，got ran=%v err=%v", ran, err)
	}
	if got := th.Suppressed(); got != 0 {
		t.Fatalf("两次都应放行，抑制数应为 0，got %d", got)
	}
}

// TestThrottle_PanicRecoveredAndRolledBack 钉住：fn panic 收编为 *PanicError 返回
// （不打死调用方），且与普通错误同等撤销戳。
func TestThrottle_PanicRecoveredAndRolledBack(t *testing.T) {
	async.SetPanicHandler(nil)
	defer async.SetPanicHandler(nil)

	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	ran, err := th.Do(context.Background(), "k", func(context.Context) error { panic("touch 崩了") })
	if !ran {
		t.Fatal("panic 也算本次放行")
	}
	var pe *async.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("panic 应收编为 *PanicError，got %T: %v", err, err)
	}

	ran, err = th.Do(context.Background(), "k", func(context.Context) error { return nil })
	if !ran || err != nil {
		t.Fatalf("panic 后应撤销戳，got ran=%v err=%v", ran, err)
	}
}

// TestThrottle_NonPositiveWindowDisables 钉住：window <= 0 ⇒ 不抑制（配置关掉节流）。
func TestThrottle_NonPositiveWindowDisables(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](0, clock)

	var runs atomic.Int32
	fn := func(context.Context) error { runs.Add(1); return nil }
	for i := range 3 {
		if ran, _ := th.Do(context.Background(), "k", fn); !ran {
			t.Fatalf("window<=0 时第 %d 次也应放行", i)
		}
	}
	if got := runs.Load(); got != 3 {
		t.Fatalf("应执行 3 次，got %d", got)
	}
	if got := th.Suppressed(); got != 0 {
		t.Fatalf("不抑制档不该计抑制数，got %d", got)
	}
	if got := th.Len(); got != 0 {
		t.Fatalf("不抑制档不该记账，got %d", got)
	}
}

// TestThrottle_MaxEntriesEvicts 钉住容量护栏：条目数不越界，且被淘汰的 key
// fail-open（下一次调用重新放行，最坏只是多写一次）。
func TestThrottle_MaxEntriesEvicts(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := NewThrottle[int](time.Hour, WithThrottleClock(clock.Now), WithThrottleMaxEntries(2))

	for _, k := range []int{1, 2, 3, 4} {
		if ran, _ := th.Do(context.Background(), k, func(context.Context) error { return nil }); !ran {
			t.Fatalf("key=%d 首次应放行", k)
		}
		if got := th.Len(); got > 2 {
			t.Fatalf("条目数应受上限约束，got %d", got)
		}
	}
}

// TestThrottle_SweepAndForget 钉住两个显式出口：Sweep 回收过期条目并返回条数；
// Forget 让指定 key 立刻可再用。
func TestThrottle_SweepAndForget(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	fn := func(context.Context) error { return nil }
	for _, k := range []string{"a", "b", "c"} {
		th.Do(context.Background(), k, fn)
	}
	if got := th.Len(); got != 3 {
		t.Fatalf("应有 3 条记账，got %d", got)
	}

	if got := th.Sweep(); got != 0 {
		t.Fatalf("窗口未满不该回收，got %d", got)
	}
	clock.Advance(time.Minute)
	if got := th.Sweep(); got != 3 {
		t.Fatalf("窗口期满应回收 3 条，got %d", got)
	}
	if got := th.Len(); got != 0 {
		t.Fatalf("回收后应为空，got %d", got)
	}

	th.Do(context.Background(), "d", fn)
	th.Forget("d")
	if got := th.Len(); got != 0 {
		t.Fatalf("Forget 后应为空，got %d", got)
	}
	if ran, _ := th.Do(context.Background(), "d", fn); !ran {
		t.Fatal("Forget 后应立刻放行")
	}
}

// TestThrottle_ConcurrentSingleRun 钉住并发下「同 key 只执行一次」：
// 100 个 goroutine 抢同一 key，fn 必须恰好执行 1 次（-race 下同时验数据竞争）。
func TestThrottle_ConcurrentSingleRun(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Hour, clock)

	var runs atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 100 {
		wg.Go(func() {
			<-start
			th.Do(context.Background(), "hot", func(context.Context) error {
				runs.Add(1)
				return nil
			})
		})
	}
	close(start)
	wg.Wait()

	if got := runs.Load(); got != 1 {
		t.Fatalf("同 key 并发只该执行 1 次，got %d", got)
	}
	if got := th.Suppressed(); got != 99 {
		t.Fatalf("应抑制 99 次，got %d", got)
	}
}

// TestThrottle_SlowFnDoesNotBlockOtherKeys 钉住：fn 不持锁执行——慢 fn 不能把
// 其它 key（以及被抑制的调用）堵在锁上。
func TestThrottle_SlowFnDoesNotBlockOtherKeys(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Hour, clock)

	release := make(chan struct{})
	entered := make(chan struct{})
	slowDone := make(chan struct{})

	go func() {
		defer close(slowDone)
		th.Do(context.Background(), "slow", func(context.Context) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered // slow 的 fn 已在执行（且此处若持锁，就再也走不到下一步）

	otherDone := make(chan struct{})
	go func() {
		defer close(otherDone)
		th.Do(context.Background(), "other", func(context.Context) error { return nil })
	}()

	select {
	case <-otherDone:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("慢 fn 不应阻塞其它 key（fn 必须不持锁执行）")
	}

	// 同 key 的抑制路径也不该被慢 fn 堵住
	suppressed := make(chan struct{})
	go func() {
		defer close(suppressed)
		th.Do(context.Background(), "slow", func(context.Context) error { return nil })
	}()
	select {
	case <-suppressed:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("窗口内抑制判定不应等 fn 结束")
	}

	close(release)
	<-slowDone
}

// TestThrottle_ZombieEntriesReapedOnWrite #271 回归：历史 key（实体删除/换名
// 后不再回来）的最后一枚戳不再永久滞留——写路径每窗口至多一次的顺手清扫把
// 已过期条目回收，缺省 max=0 档的记账面收敛到「一个窗口内的活跃 key 量级」。
func TestThrottle_ZombieEntriesReapedOnWrite(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	nop := func(context.Context) error { return nil }
	// 一批只来一次的 key（churn 形态：实体删除/换名后不再回来）
	for i := range 50 {
		if _, err := th.Do(context.Background(), fmt.Sprintf("gone-%d", i), nop); err != nil {
			t.Fatalf("Do 返回错误: %v", err)
		}
	}
	if got := th.Len(); got != 50 {
		t.Fatalf("窗口内条目应为 50，got %d", got)
	}

	// 跨过一个窗口后任一 key 再来：顺手清扫应回收全部僵尸戳
	clock.Advance(2 * time.Minute)
	if _, err := th.Do(context.Background(), "alive", nop); err != nil {
		t.Fatalf("Do 返回错误: %v", err)
	}
	if got := th.Len(); got != 1 {
		t.Fatalf("顺手清扫后应只剩活跃 key（got %d，want 1）", got)
	}

	// 同窗口内继续写入不再触发清扫（摊还预算）：新 key 正常记账
	for i := range 10 {
		if _, err := th.Do(context.Background(), fmt.Sprintf("fresh-%d", i), nop); err != nil {
			t.Fatalf("Do 返回错误: %v", err)
		}
	}
	if got := th.Len(); got != 11 {
		t.Fatalf("同窗口写入应全部记账（got %d，want 11）", got)
	}
}

// TestThrottle_ZombieSweepNotAffectSuppression 顺手清扫只删已过期条目——
// 窗口内仍有效的戳不得被误删（抑制判定与 Suppressed 计数不受影响）。
func TestThrottle_ZombieSweepNotAffectSuppression(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	th := newTestThrottle[string](time.Minute, clock)

	nop := func(context.Context) error { return nil }
	if _, err := th.Do(context.Background(), "old", nop); err != nil {
		t.Fatalf("Do 返回错误: %v", err)
	}
	clock.Advance(30 * time.Second)
	if _, err := th.Do(context.Background(), "live", nop); err != nil {
		t.Fatalf("Do 返回错误: %v", err)
	}

	// old 已过期（30s 前的戳，窗口 1m——恰好未过期？不：old 在 0s，live 在 30s，
	// old 的戳距现在 30s < 1m，仍有效）；推进到 old 过期、live 仍有效的时点
	clock.Advance(40 * time.Second) // now=70s：old(0s) 已过期，live(30s) 距今 40s 仍有效
	if _, err := th.Do(context.Background(), "trigger", nop); err != nil {
		t.Fatalf("Do 返回错误: %v", err)
	}
	if got := th.Len(); got != 2 {
		t.Fatalf("live 的有效戳不得被清扫（got %d，want 2=live+trigger）", got)
	}
	// live 仍在窗口内：抑制
	ran, err := th.Do(context.Background(), "live", nop)
	if err != nil || ran {
		t.Fatalf("live 应被抑制（ran=%v err=%v）", ran, err)
	}
}
