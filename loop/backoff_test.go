package loop

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBackoffNext_Sequence(t *testing.T) {
	b := &Backoff{Initial: 10 * time.Millisecond, Factor: 2, Max: 40 * time.Millisecond}
	want := []time.Duration{10, 20, 40, 40}
	for i, w := range want {
		if got := b.next(i + 1); got != w*time.Millisecond {
			t.Fatalf("next(%d) = %v，期望 %v", i+1, got, w*time.Millisecond)
		}
	}
}

func TestBackoffNext_FactorOneIsFixedInterval(t *testing.T) {
	b := &Backoff{Initial: 5 * time.Millisecond, Factor: 1}
	for i := 1; i <= 5; i++ {
		if got := b.next(i); got != 5*time.Millisecond {
			t.Fatalf("next(%d) = %v，期望固定 5ms", i, got)
		}
	}
}

// TestBackoffNext_FixedIntervalIsConstantTime 回归测试（#559）：Factor<=1（固定
// 间隔，含零值 Factor 钳到 1）时 next 必须 O(1) 短路——此前增长循环的三个 break
// 条件全部不可达，跑满 n-1 次 float 乘法是 O(n)；而 loopBackoff 的 fails 无上界
// ⇒ 持续失败的循环累计 O(n²)。判据：n=1<<30 在 O(n) 实现下要跑约 10⁹ 次乘法
// （秒级），短路后是常数时间。
func TestBackoffNext_FixedIntervalIsConstantTime(t *testing.T) {
	const (
		hugeN  = 1 << 30
		budget = 500 * time.Millisecond
	)
	cases := []struct {
		name string
		b    Backoff
		want time.Duration
	}{
		{"zero-factor-clamped-to-1", Backoff{Initial: time.Millisecond}, time.Millisecond},
		{"factor-1", Backoff{Initial: 2 * time.Second, Factor: 1}, 2 * time.Second},
		{"factor-below-1-max-clamps", Backoff{Initial: 3 * time.Second, Factor: 0.5, Max: time.Second}, time.Second},
		{"factor-below-1-max-above-initial", Backoff{Initial: 3 * time.Second, Factor: -2, Max: time.Hour}, 3 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			start := time.Now()
			got := c.b.next(hugeN)
			if elapsed := time.Since(start); elapsed > budget {
				t.Fatalf("next(%d) 耗时 %v（> %v）：固定间隔档仍在 O(n) 扫描（#559）", hugeN, elapsed, budget)
			}
			if got != c.want {
				t.Fatalf("next(%d) = %v，期望 %v", hugeN, got, c.want)
			}
		})
	}
}

func TestBackoffNext_MaxClampsBeforeJitter(t *testing.T) {
	// 抖动作用在封顶后的值上：实际等待不会越过 Max 的硬上限。
	j := 1.0
	b := &Backoff{Initial: 10 * time.Millisecond, Factor: 10, Max: 20 * time.Millisecond, Jitter: func() float64 { return j }}
	got := b.next(3)
	if got > 20*time.Millisecond {
		t.Fatalf("实际等待 %v 越过 Max 上限 20ms", got)
	}
}

func TestBackoffNext_JitterBounds(t *testing.T) {
	for _, c := range []struct {
		j    float64
		want time.Duration
	}{
		{0, 50 * time.Millisecond},
		{1, 100 * time.Millisecond},
	} {
		b := &Backoff{Initial: 100 * time.Millisecond, Factor: 1, Jitter: func() float64 { return c.j }}
		if got := b.next(1); got != c.want {
			t.Fatalf("jitter=%v 时 next(1)=%v，期望 %v", c.j, got, c.want)
		}
	}
}

func TestBackoffNext_JitterOutOfRangeClamped(t *testing.T) {
	for _, j := range []float64{-1, 2} {
		b := &Backoff{Initial: 100 * time.Millisecond, Factor: 1, Jitter: func() float64 { return j }}
		got := b.next(1)
		if got < 50*time.Millisecond || got > 100*time.Millisecond {
			t.Fatalf("jitter=%v（出界）时 next(1)=%v，未钳到 [50ms,100ms]", j, got)
		}
	}
}

func TestBackoffNext_ZeroInitialNoWait(t *testing.T) {
	b := &Backoff{}
	if got := b.next(1); got != 0 {
		t.Fatalf("Initial<=0 时 next(1)=%v，期望 0", got)
	}
}

func TestBackoffNext_OverflowSaturates(t *testing.T) {
	b := &Backoff{Initial: time.Hour, Factor: 1e9}
	got := b.next(200)
	if got <= 0 {
		t.Fatalf("溢出未饱和成正数：%v", got)
	}
}

func TestLoopBackoff_GrowsAfterFailureResetsAfterSuccess(t *testing.T) {
	// 首轮立即；连续失败 ⇒ 等待增长（50ms → 150ms）；成功 ⇒ 重置回 Initial（50ms）。
	// 用注入的假等待记录每轮请求的退避时长（不真实 sleep、不读墙钟）：
	// 断言的是循环实际请求的退避序列，并发测试负载下的调度延迟不再影响判据（#541）。
	var (
		mu    sync.Mutex
		waits []time.Duration
	)
	fakeWait := func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return nil
	}
	cfg := Config{
		Name:    "backoff-test",
		Backoff: &Backoff{Initial: 50 * time.Millisecond, Factor: 3},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rounds := 0
	l := run(ctx, cfg, func(context.Context) {
		rounds++
		switch rounds {
		case 1, 2:
			panic("boom") // 连续两轮失败
		case 4:
			cancel() // 第四轮后停机
		}
	}, fakeWait)
	l.Wait()

	mu.Lock()
	got := append([]time.Duration(nil), waits...)
	mu.Unlock()
	if len(got) < 3 {
		t.Fatalf("退避等待次数不足：%v", got)
	}
	if got[0] != 50*time.Millisecond {
		t.Fatalf("首次失败后退避 = %v，期望 50ms（Initial）", got[0])
	}
	if got[1] != 150*time.Millisecond {
		t.Fatalf("失败后退避未增长：gap1=%v gap2=%v，期望 150ms（Initial×Factor）", got[0], got[1])
	}
	if got[2] != 50*time.Millisecond {
		t.Fatalf("成功后未重置回 Initial：gap2=%v gap3=%v，期望 50ms", got[1], got[2])
	}
}

func TestLoopBackoff_IntervalConflictPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("Backoff 与 Interval 同时设置应 panic（构造期 fail-fast）")
		}
	}()
	_ = Run(context.Background(), Config{
		Interval: time.Second,
		Backoff:  &Backoff{Initial: time.Millisecond},
	}, func(context.Context) {})
}
