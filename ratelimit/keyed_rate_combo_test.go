package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/pkg/timex/clocktest"
)

// TestKeyedLimiter_AllowWithRateWithRetryAfter_OverCap 表满拒绝 ⇒ overCap 显式化
// （#443 验收第 1 条）：未登记 key 在表满时被容量护栏拒绝 ⇒ overCap=true 且
// wait=WithOverCapRetryAfter 的保守建议值。
//
// 判据用「显式 overCap 标记」而不是「拿 CurrentRate 反解」——这正是本单要消除的
// 胶水（消费方反解二义的两次调用之间存在 TOCTOU 窗口）。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_OverCap(t *testing.T) {
	const overCapWait = 7 * time.Second
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(10, 10) },
		WithMaxEntries[string](1),
		WithIdleTTL[string](time.Hour),
		WithOverCapRetryAfter[string](overCapWait),
	)
	defer kl.Close(context.Background())

	// 占掉唯一名额
	if _, ok, overCap := kl.AllowWithRateWithRetryAfter("a", 100, func() Limiter {
		return NewTokenBucket(100, 100)
	}); !ok || overCap {
		t.Fatalf("first key: ok=%v overCap=%v want true,false", ok, overCap)
	}

	// 未登记 key + 表满 ⇒ 护栏拒绝
	wait, ok, overCap := kl.AllowWithRateWithRetryAfter("b", 100, func() Limiter {
		return NewTokenBucket(100, 100)
	})
	if ok {
		t.Fatal("unregistered key at capacity must be rejected")
	}
	if !overCap {
		t.Fatal("capacity guardrail rejection must report overCap=true（不得靠 CurrentRate 反解）")
	}
	if wait != overCapWait {
		t.Fatalf("wait=%v want %v (WithOverCapRetryAfter)", wait, overCapWait)
	}
	if kl.OverCapHits() == 0 {
		t.Fatal("over-cap rejection should be counted")
	}
	// 被拒的 key 未登记（不占名额）
	if kl.Len() != 1 {
		t.Fatalf("Len()=%d want 1 (rejected key must not register)", kl.Len())
	}
}

// TestKeyedLimiter_AllowWithRateWithRetryAfter_TokensExhausted 已登记 key 令牌耗尽
// ⇒ overCap=false 且 wait=桶的真实探测值（#443 验收第 2 条）。
//
// 用滑窗（窗口 1 分钟、额度 1）+ 假时钟 ⇒ 探测值确定等于 1 分钟（最早一条滑出
// 窗口的时刻），无 sleep 无 flake。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_TokensExhausted(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	kl := NewKeyedLimiterOf[string](func() Limiter {
		return NewSlidingWindow(time.Minute, 1, WithSlidingWindowClock(clock.Now))
	}, WithIdleTTL[string](time.Hour))
	defer kl.Close(context.Background())

	newBucket := func() Limiter {
		return NewSlidingWindow(time.Minute, 1, WithSlidingWindowClock(clock.Now))
	}

	// 首次：登记 + 放行
	if wait, ok, overCap := kl.AllowWithRateWithRetryAfter("k", 100, newBucket); !ok || overCap || wait != 0 {
		t.Fatalf("first call: wait=%v ok=%v overCap=%v want 0,true,false", wait, ok, overCap)
	}
	// 第二次：额度耗尽 ⇒ overCap=false（不是护栏拒绝）+ 真实 wait
	wait, ok, overCap := kl.AllowWithRateWithRetryAfter("k", 100, newBucket)
	if ok {
		t.Fatal("exhausted quota must be rejected")
	}
	if overCap {
		t.Fatal("token exhaustion must not report overCap=true")
	}
	if wait != time.Minute {
		t.Fatalf("wait=%v want %v (bucket real probe value)", wait, time.Minute)
	}
}

// TestKeyedLimiter_AllowWithRateWithRetryAfter_RateChange 速率变更 ⇒ 换桶生效；
// 同速率 ⇒ 不换桶（零分配）。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_RateChange(t *testing.T) {
	var builds atomic.Int32
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(1, 1) })
	defer kl.Close(context.Background())

	bucketOf := func() Limiter {
		builds.Add(1)
		return NewTokenBucket(1000, 1000)
	}

	for range 10 {
		if _, ok, _ := kl.AllowWithRateWithRetryAfter("k", 100, bucketOf); !ok {
			t.Fatal("fresh bucket should allow")
		}
	}
	if builds.Load() != 1 {
		t.Fatalf("builds=%d want 1 (same rate must not rebuild bucket)", builds.Load())
	}
	// 变速率 ⇒ 恰好换桶一次
	if _, ok, _ := kl.AllowWithRateWithRetryAfter("k", 200, bucketOf); !ok {
		t.Fatal("new rate bucket should allow")
	}
	if builds.Load() != 2 {
		t.Fatalf("builds=%d want 2 (rate change should rebuild exactly once)", builds.Load())
	}
	if r, ok := kl.CurrentRate("k"); !ok || r != 200 {
		t.Fatalf("CurrentRate=%d,%v want 200,true", r, ok)
	}
}

// TestKeyedLimiter_AllowWithRateWithRetryAfter_NilBucket newBucket 返回 nil ⇒
// 不登记、不放行、overCap=false（不是护栏拒绝），且 wait 非 0（绝不静默回 0——
// 429 + Retry-After: 0 直接引发重试风暴）。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_NilBucket(t *testing.T) {
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(10, 10) })
	defer kl.Close(context.Background())

	wait, ok, overCap := kl.AllowWithRateWithRetryAfter("k", 100, func() Limiter { return nil })
	if ok {
		t.Fatal("nil bucket must be rejected")
	}
	if overCap {
		t.Fatal("nil bucket is not a capacity rejection")
	}
	if wait <= 0 {
		t.Fatalf("wait=%v want >0 (never silently 0)", wait)
	}
	if kl.Len() != 0 {
		t.Fatalf("Len()=%d want 0 (nil bucket must not register)", kl.Len())
	}
}

// TestKeyedLimiter_AllowWithRateWithRetryAfter_InvalidArgs 非法参数构造期 panic
// （配置错误启动即暴露，同 AllowWithRate）。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_InvalidArgs(t *testing.T) {
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(10, 10) })
	defer kl.Close(context.Background())

	for _, tc := range []struct {
		name string
		rate int64
		nb   func() Limiter
	}{
		{"rate0", 0, func() Limiter { return NewTokenBucket(1, 1) }},
		{"rateNeg", -1, func() Limiter { return NewTokenBucket(1, 1) }},
		{"nilBucketFactory", 100, nil},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s must panic", tc.name)
				}
			}()
			kl.AllowWithRateWithRetryAfter("x", tc.rate, tc.nb)
		}()
	}
}

// TestKeyedLimiter_AllowWithRateWithRetryAfter_ConcurrentNoMisclassification 并发
// 「热更换速 + 表满」交错下无误分类（#443 验收第 3 条，-race 回归）。
//
// 表满（唯一名额被已登记 key 占住）时：
//   - 已登记 key 的换速请求 ⇒ 永不被护栏卡（热更不被卡）⇒ overCap 恒 false；
//   - 未登记 key 的请求 ⇒ 恒被护栏拒绝 ⇒ overCap 恒 true。
//
// 这正是旧三件套胶水会撕开的地方（ReplaceIfChanged 的 false 与随后的 CurrentRate
// 反解之间可被并发换速插队 ⇒ 误判成「表满拒绝」）。
func TestKeyedLimiter_AllowWithRateWithRetryAfter_ConcurrentNoMisclassification(t *testing.T) {
	const overCapWait = 3 * time.Second
	kl := NewKeyedLimiterOf[string](func() Limiter { return NewTokenBucket(1000, 1000) },
		WithMaxEntries[string](1),
		WithIdleTTL[string](time.Hour),
		WithOverCapRetryAfter[string](overCapWait),
	)
	defer kl.Close(context.Background())

	// 占掉唯一名额（额度充足 ⇒ 放行）
	if _, ok, overCap := kl.AllowWithRateWithRetryAfter("a", 100, func() Limiter {
		return NewTokenBucket(1000, 1000)
	}); !ok || overCap {
		t.Fatalf("register a: ok=%v overCap=%v want true,false", ok, overCap)
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for range 100 {
				// 已登记 key：交替速率 ⇒ 持续换桶；overCap 必须恒 false
				rate := int64(100 + i%2)
				_, _, overCap := kl.AllowWithRateWithRetryAfter("a", rate, func() Limiter {
					return NewTokenBucket(1000, 1000)
				})
				if overCap {
					t.Errorf("registered key must never report overCap")
					return
				}
			}
		}(i)
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				// 未登记 key + 表满 ⇒ 恒被护栏拒绝 ⇒ overCap 恒 true
				wait, ok, overCap := kl.AllowWithRateWithRetryAfter("b", 100, func() Limiter {
					return NewTokenBucket(1000, 1000)
				})
				if ok || !overCap {
					t.Errorf("unregistered key at capacity: ok=%v overCap=%v want false,true", ok, overCap)
					return
				}
				if wait != overCapWait {
					t.Errorf("wait=%v want %v", wait, overCapWait)
					return
				}
			}
		}()
	}
	wg.Wait()
}
