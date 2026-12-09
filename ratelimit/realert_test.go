package ratelimit

import (
	"testing"
	"time"

	"github.com/oekit/pkg/timex/clocktest"
)

func newTestRealert[K comparable](window time.Duration, clock *clocktest.FakeClock, opts ...RealertOption) *Realert[K] {
	return NewRealert[K](window, append([]RealertOption{WithRealertClock(clock.Now)}, opts...)...)
}

// TestRealert_FirstThenRealert 钉住核心契约：首报 → 窗口内抑制（计数继续累加）
// → 窗口到期重报（计数不归零）→ Forget 后重新首报。
func TestRealert_FirstThenRealert(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	r := newTestRealert[string](30*time.Second, clock)

	if count, ran := r.Alert("k"); !ran || count != 1 {
		t.Fatalf("首报: count=%d ran=%v", count, ran)
	}
	for i, want := range []int{2, 3, 4} {
		if count, ran := r.Alert("k"); ran || count != want {
			t.Fatalf("窗口内第 %d 次抑制: count=%d ran=%v（want count=%d ran=false）", i+2, count, ran, want)
		}
	}
	clock.Advance(30 * time.Second)
	if count, ran := r.Alert("k"); !ran || count != 5 {
		t.Fatalf("窗口到期重报，计数不归零: count=%d ran=%v", count, ran)
	}
	// Forget：成功一次即清零，下次重新首报
	r.Forget("k")
	if count, ran := r.Alert("k"); !ran || count != 1 {
		t.Fatalf("Forget 后重新首报: count=%d ran=%v", count, ran)
	}
	if got := r.Count("k"); got != 1 {
		t.Fatalf("Count 应与在记状态一致: %d", got)
	}
}

// TestRealert_IndependentKeys 每个 key 独立记账与独立窗口。
func TestRealert_IndependentKeys(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	r := newTestRealert[string](time.Minute, clock)

	if _, ran := r.Alert("a"); !ran {
		t.Fatal("a 首报")
	}
	if count, ran := r.Alert("b"); !ran || count != 1 {
		t.Fatalf("b 独立首报: %d %v", count, ran)
	}
	if count, ran := r.Alert("a"); ran || count != 2 {
		t.Fatalf("a 的窗口不被 b 影响: %d %v", count, ran)
	}
}

// TestRealert_NoSuppressionWindow window<=0 = 不节流档：每次事件都放行。
func TestRealert_NoSuppressionWindow(t *testing.T) {
	r := NewRealert[string](0)
	for i := 1; i <= 3; i++ {
		if count, ran := r.Alert("k"); !ran || count != i {
			t.Fatalf("不节流档每次放行: 第 %d 次 count=%d ran=%v", i, count, ran)
		}
	}
}

// TestRealert_MaxEntriesEvictOldest 条目上限护栏：超限淘汰上次放行最旧的条目
// （fail-open：被淘汰者下次重新首报）。
func TestRealert_MaxEntriesEvictOldest(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	r := newTestRealert[string](time.Hour, clock, WithRealertMaxEntries(2))

	r.Alert("first")
	clock.Advance(time.Second)
	r.Alert("second")
	clock.Advance(time.Second)
	r.Alert("third") // 超限 → 淘汰放行最旧的 first

	if got := r.Len(); got != 2 {
		t.Fatalf("超限应淘汰至上限: %d", got)
	}
	if got := r.Count("first"); got != 0 {
		t.Fatalf("被淘汰的 first 应无在记状态: %d", got)
	}
	// second/third 的记账未丢（此时仍在上限内，Alert 才会再触发淘汰）
	if got := r.Count("second"); got != 1 {
		t.Fatalf("未淘汰条目不受影响: %d", got)
	}
	// 已在上限：这次 Alert 同样先淘汰放行最旧的 second（fail-open 持续生效）
	if count, ran := r.Alert("first"); !ran || count != 1 {
		t.Fatalf("被淘汰者下次重新首报（fail-open）: %d %v", count, ran)
	}
	if got := r.Count("second"); got != 0 {
		t.Fatalf("超限 Alert 持续淘汰最旧: %d", got)
	}
}

// TestRealert_CountZeroForUnknown 未知 key 的 Count 为 0 且不建账。
func TestRealert_CountZeroForUnknown(t *testing.T) {
	clock := clocktest.NewFakeClock(clocktest.TestEpoch())
	r := newTestRealert[string](time.Minute, clock)
	if got := r.Count("ghost"); got != 0 {
		t.Fatalf("未知 key: %d", got)
	}
	if got := r.Len(); got != 0 {
		t.Fatalf("Count 不应建账: %d", got)
	}
}
