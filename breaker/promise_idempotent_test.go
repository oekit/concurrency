package breaker

// #561：googlePromise 无幂等防护（#336 正文点名的 breaker 半边）。契约是「二选一
// 回填结果」，但「defer p.Fail() 兜底 + 成功后 p.Pass()」这类防御性写法会回填两次；
// 此前两次都落账 ⇒ 全成功的下游被记成「一成一败」（自适应公式很快转正 ⇒ 开闸），
// 重复 Fail 让计数型触发提前，half-open 探测成功关闸后再 Fail 还会按普通失败落账。
// 对齐 shedPromise（#336）：settled CAS，同一承诺只结算一次。

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/pkg/timex/clocktest"
)

// TestGooglePromise_IdempotentReport 表驱动钉住「同一承诺只结算一次」：无论按什么
// 顺序/次数回填，窗口里只落一笔样本（第一次回填的那笔）。
func TestGooglePromise_IdempotentReport(t *testing.T) {
	cases := []struct {
		name   string
		settle func(p Promise)
		total  int64
		failed int64
	}{
		{"pass-then-fail", func(p Promise) { p.Pass(); p.Fail() }, 1, 0},
		{"fail-then-pass", func(p Promise) { p.Fail(); p.Pass() }, 1, 1},
		{"pass-pass", func(p Promise) { p.Pass(); p.Pass() }, 1, 0},
		{"fail-fail", func(p Promise) { p.Fail(); p.Fail() }, 1, 1},
		{"pass-then-fail-twice", func(p Promise) { p.Pass(); p.Fail(); p.Fail() }, 1, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			clock := clocktest.NewFakeClock(clocktest.TestEpoch())
			b := newTestGoogleBreaker(clock)
			p, err := b.allow()
			if err != nil {
				t.Fatalf("allow rejected: %v", err)
			}
			c.settle(p)
			total, failure := sumBucket(b)
			if total != c.total || failure != c.failed {
				t.Fatalf("window total=%d failure=%d, want %d/%d（同一承诺只结算一次）",
					total, failure, c.total, c.failed)
			}
		})
	}
}

// TestBreaker_DuplicateFail_DoesNotTripEarly 重复 Fail 不得让计数型触发提前：
// 阈值 2 下，同一次放行的 p.Fail(); p.Fail() 只算一笔失败（修复前双计 ⇒ 当场开闸）。
func TestBreaker_DuplicateFail_DoesNotTripEarly(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	cb := newProbeTestBreaker(clock, time.Minute, WithConsecutiveFailures(2))
	ctx := context.Background()

	p, err := cb.Allow(ctx)
	if err != nil {
		t.Fatalf("allow: %v", err)
	}
	p.Fail()
	p.Fail()
	if got := cb.State(); got != StateClosed {
		t.Fatalf("State = %v, want StateClosed（同一承诺重复 Fail 只算一笔失败，不得提前熔断）", got)
	}
	if got := cb.gb.consecFails; got != 1 {
		t.Fatalf("consecFails = %d, want 1（一笔失败只计一次）", got)
	}
}

// TestBreaker_ProbePromise_PassThenFail_NoOp half-open 探测承诺 Pass 关闸后同一承诺
// 再 Fail 必须 no-op（修复前 probeGen 已清零 ⇒ 按普通失败样本落账，能把刚恢复的
// 熔断器再次打开）。
func TestBreaker_ProbePromise_PassThenFail_NoOp(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	cb := newProbeTestBreaker(clock, time.Minute, WithConsecutiveFailures(1))
	ctx := context.Background()
	boom := errors.New("boom")

	// 阈值 1：一笔失败即 open（无探测位）
	if err := cb.Do(ctx, func() error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("Do err = %v, want boom", err)
	}
	if got := cb.State(); got != StateOpen {
		t.Fatalf("State = %v, want StateOpen", got)
	}

	clock.Advance(time.Minute) // 冷却期满 ⇒ 下一放行即半开探测
	probe, err := cb.Allow(ctx)
	if err != nil {
		t.Fatalf("探测放行被拒: %v", err)
	}
	probe.Pass()
	if got := cb.State(); got != StateClosed {
		t.Fatalf("State = %v, want StateClosed（探测成功应关闸）", got)
	}
	totalBefore, failBefore := sumBucket(cb.gb)
	failsBefore := cb.gb.consecFails

	probe.Fail() // 同一承诺的兜底 Fail：必须 no-op

	if got := cb.State(); got != StateClosed {
		t.Fatalf("State = %v, want StateClosed（关闸后的重复 Fail 不得再驱动迁移）", got)
	}
	if got := cb.gb.consecFails; got != failsBefore {
		t.Fatalf("consecFails = %d, want %d（同一承诺只结算一次）", got, failsBefore)
	}
	totalAfter, failAfter := sumBucket(cb.gb)
	if totalAfter != totalBefore || failAfter != failBefore {
		t.Fatalf("window total/failure = %d/%d → %d/%d，重复 Fail 不得落账",
			totalBefore, failBefore, totalAfter, failAfter)
	}
}

// TestBreaker_PassThenFail_AllSuccessStaysClosed 端到端复现（#561）：300 次全部
// 成功的调用、每次写「成功后 Pass + defer Fail」——修复前只放行 11 次就开闸；
// 修复后 300 次全部放行且 state 保持 closed。
func TestBreaker_PassThenFail_AllSuccessStaysClosed(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	b := NewBreaker("dup-pass-then-fail", WithBreakerClock(clock.Now))
	ctx := context.Background()
	var allowed, rejected atomic.Int64
	for i := 0; i < 300; i++ {
		p, err := b.Allow(ctx)
		if err != nil {
			rejected.Add(1)
			continue
		}
		allowed.Add(1)
		p.Pass()
		p.Fail() // 「defer p.Fail() 兜底」
	}
	if allowed.Load() != 300 || rejected.Load() != 0 {
		t.Fatalf("allowed=%d rejected=%d, want 300/0（重复回填不得把全成功的下游打成熔断）",
			allowed.Load(), rejected.Load())
	}
	if got := b.State(); got != StateClosed {
		t.Fatalf("State = %v, want StateClosed", got)
	}
}
