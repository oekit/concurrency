package ratelimit

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestKeyedLimiter_GetFactoryReentersManager 锁定 Get 的锁序修复：factory 必须
// 在库锁之外调用，消费方在 factory 内重入本管理器（Len/Delete/CurrentRate/
// OverCapHits/Evictions/Close 等会取 registry 锁或生命周期方法）不得死锁。
// 修复前 factory 在 reg.Lock() 持写锁期间调用，Len() 取读锁会自锁死。
func TestKeyedLimiter_GetFactoryReentersManager(t *testing.T) {
	var kl *KeyedLimiterOf[string]
	var calls atomic.Int32
	kl = NewKeyedLimiterByFunc[string](func(k string) Limiter {
		calls.Add(1)
		// 以下调用均会获取 registry 锁（或走 Close 守卫）；锁内调用 factory 时
		// 任一项都会死锁。
		_ = kl.Len()
		_ = kl.OverCapHits()
		_ = kl.Evictions()
		_, _ = kl.CurrentRate(k)
		kl.Delete(k)
		_ = kl.Close(context.Background())
		return NewSlidingWindow(time.Minute, 10)
	}, WithIdleTTL[string](time.Minute))

	type result struct {
		l Limiter
	}
	done := make(chan result, 1)
	go func() { done <- result{l: kl.Get("k")} }()

	select {
	case r := <-done:
		if r.l == nil {
			t.Fatal("factory 重入后 Get 应返回非 nil limiter")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Get 中 factory 重入本管理器死锁（factory 仍在库锁内被调用？）")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("factory 调用次数 = %d, want 1", got)
	}
	if n := kl.Len(); n != 1 {
		t.Fatalf("安装后 Len() = %d, want 1", n)
	}
}

// TestKeyedLimiter_GetConcurrentSameKeyFactory 锁定并发 Get 同 key 的契约：
// factory 在锁外被并发调用是安全的（可能多次），落锁双重检查后只有一方安装，
// 所有调用方拿到同一个已安装实例，Len 仍为 1（无重复条目/panic）。
func TestKeyedLimiter_GetConcurrentSameKeyFactory(t *testing.T) {
	const goroutines = 8
	var calls atomic.Int32
	secondArrived := make(chan struct{})
	var closeSecond sync.Once

	// 第一个进入 factory 的调用方等待第二个调用方到达（带上限防呆），
	// 以确定性制造 factory 并发执行窗口。
	kl := NewKeyedLimiterByFunc[string](func(k string) Limiter {
		if calls.Add(1) == 1 {
			select {
			case <-secondArrived:
			case <-time.After(2 * time.Second):
			}
		} else {
			closeSecond.Do(func() { close(secondArrived) })
		}
		return NewTokenBucket(100, 100)
	}, WithIdleTTL[string](time.Minute))
	defer kl.Close(context.Background())

	start := make(chan struct{})
	results := make([]Limiter, goroutines)
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = kl.Get("same-key")
		}(i)
	}
	close(start)
	wg.Wait()

	if got := calls.Load(); got < 2 {
		t.Fatalf("并发 Get 同 key 应至少并发调用 factory 2 次，got %d", got)
	}
	for i, l := range results {
		if l == nil {
			t.Fatalf("goroutine %d 拿到 nil limiter", i)
		}
		if l != results[0] {
			t.Fatalf("goroutine %d 拿到不同实例（应复用已安装条目）", i)
		}
	}
	if n := kl.Len(); n != 1 {
		t.Fatalf("并发 Get 后 Len() = %d, want 1（只安装一个条目）", n)
	}
	if hits := kl.OverCapHits(); hits != 0 {
		t.Fatalf("OverCapHits() = %d, want 0", hits)
	}
}

// TestKeyedLimiter_NilFactoryPanics 锁定构造期 fail-fast：三个构造器对 nil
// factory 一律 clear panic，而不是等到首次 Get 才 nil 解引用。
func TestKeyedLimiter_NilFactoryPanics(t *testing.T) {
	cases := []struct {
		name string
		fn   func()
	}{
		{"NewKeyedLimiter", func() { NewKeyedLimiter(nil, time.Minute) }},
		{"NewKeyedLimiterOf", func() { NewKeyedLimiterOf[string](nil) }},
		{"NewKeyedLimiterByFunc", func() { NewKeyedLimiterByFunc[string](nil) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("nil factory 应在构造期 panic")
				}
				msg, ok := r.(string)
				if !ok || !strings.Contains(msg, "must not be nil") {
					t.Fatalf("panic 信息应清晰含 must not be nil，got %v", r)
				}
			}()
			tc.fn()
		})
	}
}
