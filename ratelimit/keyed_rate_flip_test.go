package ratelimit

// #449 的钉子：两个窄窗口契约闭合。
//
// 窗口 1（换速在飞）：慢路径建桶在锁外 ⇒ 这段时间里别的请求可能按**新速率**
// 装好了库内桶；本请求若拿旧配额的桶覆盖回去，被降档惩治的 key 就能借在飞
// 窗口反复拿到满桶（限流**放松**方向）。
//
// 窗口 2（回 0）：probeAllow 的探测分支可能返回「拒绝了但建议等待 0」——
// 违反本函数「绝不静默回 0」的承诺（429 + Retry-After: 0 ⇒ 重试风暴）。

import (
	"context"
	"testing"
	"time"
)

// TestKeyedLimiter_RateFlipRace_KeepsLibraryRate 钉 #449 窗口 1：
// 换速瞬间的在飞请求（A，携带旧速率 6000）不得用旧配额的满桶覆盖掉 B 刚按
// 新速率 60 装好的桶——库内生效速率必须仍是 60，且 A 必须**按新速率**被判定
// （B 的桶只有一个令牌且已被 B 自己的探测用掉 ⇒ A 让位后应被拒；若 A 用旧
// 速率的满桶覆盖，A 就会被放行 = 限流放松）。
//
// 交错编排**不靠 sleep 赌调度**：A 的桶工厂回调里同步调用 B 的换速调用
// （工厂在库锁之外调用 ⇒ 重入安全），B 必然在 A 落锁前完成安装。
func TestKeyedLimiter_RateFlipRace_KeepsLibraryRate(t *testing.T) {
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(6000, 6000) })
	defer kl.Close(context.Background())

	// 库内尚无 "k" ⇒ A 走慢路径（建桶在锁外）
	wait, ok, overCap := kl.AllowWithRateWithRetryAfter("k", 6000, func() Limiter {
		// B：热更降档 6000→60，在 A 建桶期间抢先装库（burst=1 ⇒ B 自己的
		// 探测就把唯一令牌用掉）
		if _, bok, _ := kl.AllowWithRateWithRetryAfter("k", 60, func() Limiter {
			return NewTokenBucket(60, 1)
		}); !bok {
			t.Error("B 的降档（6000→60）应放行")
		}
		return NewTokenBucket(6000, 6000) // A 的旧速率满桶
	})
	if overCap {
		t.Fatal("不是容量护栏拒绝")
	}
	if ok {
		t.Fatalf("A 必须按新速率（60）被判定：库内桶已被 B 用尽 ⇒ 应拒绝，却放行了（wait=%v）", wait)
	}
	rate, rok := kl.CurrentRate("k")
	if !rok || rate != 60 {
		t.Fatalf("库内生效速率 = %d(ok=%v), want 60（旧速率的在飞请求不得覆盖新桶）", rate, rok)
	}
}

// zeroWaitProber 是「探测可用但返回 wait=0」的自相矛盾实现（#449 窗口 2）：
// 限流器刚拒绝了本次放行，却说「立刻可重试」。
type zeroWaitProber struct{}

func (zeroWaitProber) Allow() bool                       { return false }
func (zeroWaitProber) AllowN(int) bool                   { return false }
func (zeroWaitProber) Reserve() (time.Duration, error)   { return 0, ErrNotReservable }
func (zeroWaitProber) Wait(context.Context) error        { return nil }
func (zeroWaitProber) RetryAfter() (time.Duration, bool) { return 0, true }

// TestKeyedLimiter_ProbeAllow_ZeroWait_FallsBackToRetryAfter 钉 #449 窗口 2：
// 探测回 0 的拒绝分支必须回退保守建议值（绝不静默回 0）。
func TestKeyedLimiter_ProbeAllow_ZeroWait_FallsBackToRetryAfter(t *testing.T) {
	const retryWait = 5 * time.Second
	kl := NewKeyedLimiterOf[string](func() Limiter { return zeroWaitProber{} },
		WithOverCapRetryAfter[string](retryWait))
	defer kl.Close(context.Background())

	wait, ok, overCap := kl.AllowWithRateWithRetryAfter("k", 100, func() Limiter {
		return zeroWaitProber{}
	})
	if ok {
		t.Fatal("零令牌桶必须拒绝")
	}
	if overCap {
		t.Fatal("不是容量护栏拒绝（overCap 必须为 false）")
	}
	if wait != retryWait {
		t.Fatalf("wait = %v, want %v（探测回 0 必须回退保守建议值，不得静默回 0）", wait, retryWait)
	}
}

// TestKeyedLimiter_AllowWithRate_RateFlipRace_KeepsLibraryRate 钉 #556：旧入口
// AllowWithRate 的慢路径同样要有安装序号护栏（#449 只修了组合入口）。交错同
// TestKeyedLimiter_RateFlipRace_KeepsLibraryRate：A（rate=6000）在锁外建桶期间，
// B 按新速率 60 先装库；A 落锁后必须让位现桶、按新速率判定，不得用旧配额满桶
// 覆盖回去（覆盖 = 满桶重置 + 旧速率放行 = 限流放松方向）。
func TestKeyedLimiter_AllowWithRate_RateFlipRace_KeepsLibraryRate(t *testing.T) {
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(6000, 6000) })
	defer kl.Close(context.Background())

	// 库内尚无 "k" ⇒ A 走慢路径（建桶在锁外）
	got := kl.AllowWithRate("k", 6000, func() Limiter {
		// B：热更降档 6000→60，在 A 建桶期间抢先装库（burst=1 ⇒ B 自己的
		// Allow 就把唯一令牌用掉）
		if !kl.AllowWithRate("k", 60, func() Limiter {
			return NewTokenBucket(60, 1)
		}) {
			t.Error("B 的降档（6000→60）应放行")
		}
		return NewTokenBucket(6000, 6000) // A 的旧速率满桶
	})
	if got {
		t.Fatal("A 必须按新速率（60）被判定：库内桶已被 B 用尽 ⇒ 应拒绝，却放行了（旧速率满桶覆盖了新桶）")
	}
	rate, rok := kl.CurrentRate("k")
	if !rok || rate != 60 {
		t.Fatalf("库内生效速率 = %d(ok=%v), want 60（旧速率的在飞请求不得覆盖新桶）", rate, rok)
	}
}

// TestKeyedLimiter_AllowWithRetryAfter_ZeroWait_FallsBackToRetryAfter 钉 #557：
// 旧入口 AllowWithRetryAfter 的探测分支同样不得把「拒绝却 wait=0」照抄返回
// （#449 只修了组合入口的 probeAllow）——回退 WithOverCapRetryAfter 保守值。
func TestKeyedLimiter_AllowWithRetryAfter_ZeroWait_FallsBackToRetryAfter(t *testing.T) {
	const retryWait = 5 * time.Second
	kl := NewKeyedLimiterOf[string](func() Limiter { return zeroWaitProber{} },
		WithOverCapRetryAfter[string](retryWait))
	defer kl.Close(context.Background())

	wait, ok := kl.AllowWithRetryAfter("k")
	if ok {
		t.Fatal("恒拒限流器必须拒绝")
	}
	if wait != retryWait {
		t.Fatalf("wait = %v, want %v（探测回 0 必须回退保守建议值，不得静默回 0）", wait, retryWait)
	}
}
