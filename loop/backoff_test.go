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
	var (
		mu     sync.Mutex
		stamps []time.Time
	)
	cfg := Config{
		Name:    "backoff-test",
		Backoff: &Backoff{Initial: 50 * time.Millisecond, Factor: 3},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := Run(ctx, cfg, func(context.Context) {
		mu.Lock()
		stamps = append(stamps, time.Now())
		n := len(stamps)
		mu.Unlock()
		switch n {
		case 1, 2:
			panic("boom") // 连续两轮失败
		case 4:
			cancel() // 第四轮后停机
		}
	})
	l.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(stamps) < 4 {
		t.Fatalf("轮次不足：%d", len(stamps))
	}
	gap1 := stamps[1].Sub(stamps[0])
	gap2 := stamps[2].Sub(stamps[1])
	gap3 := stamps[3].Sub(stamps[2])
	if gap2 <= gap1 {
		t.Fatalf("失败后退避未增长：gap1=%v gap2=%v", gap1, gap2)
	}
	if gap3 >= gap2 {
		t.Fatalf("成功后未重置回 Initial：gap2=%v gap3=%v", gap2, gap3)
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
