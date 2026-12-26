package shedding

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// manualClock 可前进/回拨的手动时钟（clocktest.FakeClock 只支持前进，时钟回拨
// 用例需要负向推进）。
type manualClock struct{ ns atomic.Int64 }

func newManualClock() *manualClock {
	c := &manualClock{}
	c.ns.Store(int64(time.Second))
	return c
}

func (c *manualClock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *manualClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// TestShedder_ClockRollbackDoesNotPoisonMinRt #546 回归：跨在途请求的时钟回拨
// （now < start，Pass 计算出负 RT）丢弃该 RT 样本——此前负值落桶后 minRt 取
// 全窗最小值恒为负，maxFlight 坍缩到下限 1，过载/冷却窗口内 flying=1 即全拒。
func TestShedder_ClockRollbackDoesNotPoisonMinRt(t *testing.T) {
	stub := &cpuStub{}
	stub.set(100) // 低 CPU，不触发降载
	useCPUStub(t, stub)

	clk := newManualClock()
	as := NewAdaptiveShedder(
		WithShedderWindow(testWindow, testBuckets),
		WithShedderClock(clk.now),
	).(*adaptiveShedder)

	ctx := context.Background()
	step := func(rt time.Duration) {
		t.Helper()
		p, err := as.Allow(ctx)
		if err != nil {
			t.Fatalf("Allow 被拒: %v", err)
		}
		clk.advance(rt)
		p.Pass()
	}

	// 健康样本：多轮 RT=10ms 铺满多个桶（跨桶使统计可见）。
	for range 12 {
		step(10 * time.Millisecond)
	}
	if got := as.minRt(); got != 10 {
		t.Fatalf("健康基线 minRt = %v, want 10", got)
	}

	// 时钟回拨 90ms 跨在途请求两端 ⇒ 该次 Pass 的 RT = -90ms。
	p, err := as.Allow(ctx)
	if err != nil {
		t.Fatalf("回拨前 Allow 被拒: %v", err)
	}
	clk.advance(-90 * time.Millisecond)
	p.Pass()
	// 继续推进并回填一笔正常请求，使毒化桶（若写入）进入 Reduce 视野。
	clk.advance(200 * time.Millisecond)
	step(10 * time.Millisecond)

	if got := as.minRt(); got <= 0 {
		t.Fatalf("时钟回拨毒化 minRt：got %v（应为正的健康值 10）", got)
	} else if got != 10 {
		t.Fatalf("回拨后 minRt = %v, want 10（负 RT 样本应被丢弃）", got)
	}
}

// TestShedder_ZeroRTKeepsPositiveFloor #546 姊妹面：elapsed==0 的 Pass（假时钟
// 未推进/亚毫秒）不得记 RT=0（会把 minRt 拉到 0）；正下限 1ms 与 ceil(>0) 同口径。
func TestShedder_ZeroRTKeepsPositiveFloor(t *testing.T) {
	stub := &cpuStub{}
	stub.set(100)
	useCPUStub(t, stub)

	clk := newManualClock()
	as := NewAdaptiveShedder(
		WithShedderWindow(testWindow, testBuckets),
		WithShedderClock(clk.now),
	).(*adaptiveShedder)

	ctx := context.Background()
	// elapsed == 0：RT 记正下限 1ms
	p, err := as.Allow(ctx)
	if err != nil {
		t.Fatalf("Allow 被拒: %v", err)
	}
	p.Pass()

	// 跨入后续桶并写入一笔正常 RT=10ms，使首桶（RT=1）进入 Reduce 视野
	clk.advance(150 * time.Millisecond)
	p2, err := as.Allow(ctx)
	if err != nil {
		t.Fatalf("Allow 被拒: %v", err)
	}
	clk.advance(10 * time.Millisecond)
	p2.Pass()

	if got := as.minRt(); got != 1 {
		t.Fatalf("RT=0 样本的最小值 = %v, want 1（正下限，不得为 0）", got)
	}
}
