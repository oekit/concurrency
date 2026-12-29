package timewheel

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// newHeadlessWheel 构造不启动事件循环的时间轮，等价于「事件循环被同步到期
// 任务占住」的静止态：测试直接驱动 send / drainOverflow，排除 select 调度
// 随机性，确定性地判定主队列与溢出队列的双路重放顺序（#584）。
func newHeadlessWheel(eventChCap int) *TimingWheel {
	const numSlots = 8
	tw := &TimingWheel{
		interval:   10 * time.Millisecond,
		numSlots:   numSlots,
		slots:      make([]map[*timerEntry]struct{}, numSlots),
		timers:     make(map[any]*timerEntry),
		eventCh:    make(chan opEvent, eventChCap),
		overflowCh: make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
	}
	for i := range tw.slots {
		tw.slots[i] = make(map[*timerEntry]struct{})
	}
	return tw
}

// testDrainEventCh 模拟事件循环从主队列逐条取事件处理直至清空。
func testDrainEventCh(tw *TimingWheel) {
	for {
		select {
		case ev := <-tw.eventCh:
			tw.handleOp(ev)
			continue
		default:
		}
		return
	}
}

// TestTimingWheel_OverflowReplayTotalOrder 确定性回归（#584）：事件循环被
// 同步任务占住期间，首条事件占满主 eventCh，第二条事件落溢出队列；当
// select 选中溢出分支（drainOverflow）时，修复前只重放溢出队列，更早的
// 主队列事件留到之后处理 ⇒ 两路相对序与投递序不一致：
//   - SetTimer("x") 先投递（主队列）、RemoveTimer("x") 后投递（溢出队列）：
//     Remove 在 x 尚未建立时被当 no-op，随后更早的 Set 把 x 复活；
//   - RemoveTimer("x") 先投递（主队列）、SetTimer("x") 后投递（溢出队列）：
//     更早的 Remove 后处理，把新建立的 x 误删。
//
// 修复后重放先排空主队列再取溢出批次，总序与投递序一致。本用例不依赖
// select 随机性：直接以 overflowCh 分支被选中为前置条件。
func TestTimingWheel_OverflowReplayTotalOrder(t *testing.T) {
	cases := []struct {
		name        string
		first       opKind
		second      opKind
		wantPresent bool
	}{
		{"SetTimer 后 RemoveTimer：已移除定时器不得被更早的 Set 复活", opSet, opRemove, false},
		{"RemoveTimer 后 SetTimer：新定时器不得被更早的 Remove 误删", opRemove, opSet, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// eventCh cap=1：首条事件占满主队列，第二条事件因缓冲满落
			// 溢出队列——与「事件循环忙、缓冲满」时双路并存的状态一致。
			tw := newHeadlessWheel(1)
			sendOne := func(kind opKind) {
				switch kind {
				case opSet:
					tw.SetTimer("x", func() {}, time.Hour)
				case opRemove:
					tw.RemoveTimer("x")
				}
			}
			sendOne(c.first)
			sendOne(c.second)

			if len(tw.eventCh) != 1 || len(tw.overflow) != 1 {
				t.Fatalf("用例前提不成立：eventCh=%d overflow=%d，期望 (1,1)", len(tw.eventCh), len(tw.overflow))
			}

			// 模拟事件循环 select 选中 overflowCh 分支：重放溢出队列。
			tw.drainOverflow()
			// 随后主队列剩余事件由事件循环常规路径处理。
			testDrainEventCh(tw)

			_, present := tw.timers["x"]
			if present != c.wantPresent {
				t.Fatalf("重放后 x present=%v，want %v（主队列与溢出队列双路重放乱序，#584）", present, c.wantPresent)
			}
			if len(tw.eventCh) != 0 || len(tw.overflow) != 0 {
				t.Fatalf("重放后仍有残留事件：eventCh=%d overflow=%d", len(tw.eventCh), len(tw.overflow))
			}
		})
	}
}

// waitQueuesQuiescent 等待主队列与溢出队列排空（仅失败路径超时）。队列空
// 后 loop 最多还在同步处理已取走的批次，其后的查询事件一定排在批次之后，
// 因此随后 HasTimer 观察到的是最终态。
func waitQueuesQuiescent(t *testing.T, tw *TimingWheel) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		tw.overflowMu.Lock()
		nOverflow := len(tw.overflow)
		tw.overflowMu.Unlock()
		if len(tw.eventCh) == 0 && nOverflow == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待事件队列排空超时：eventCh=%d overflow=%d", len(tw.eventCh), nOverflow)
		}
		runtime.Gosched()
	}
}

// TestTimingWheel_OverflowReplayOrderEndToEnd 端到端回归（#584）：真实事件
// 循环被同步到期任务占住时，eventCh（cap 64）先放首条事件与 63 条填充塞满，
// 第二条事件落入溢出队列；任务返回后 select 随机在 eventCh / overflowCh 间
// 选择。旧实现约半数轮次出现乱序（第二事件先于第一事件被处理）；修复后
// 任意调度下最终态都与投递序一致。多轮运行放大旧实现的暴露概率，新实现
// 每轮确定性通过。
func TestTimingWheel_OverflowReplayOrderEndToEnd(t *testing.T) {
	const rounds = 20
	cases := []struct {
		name        string
		first       opKind
		second      opKind
		wantPresent bool
	}{
		{"SetTimer 后 RemoveTimer：已移除定时器不得被更早的 Set 复活", opSet, opRemove, false},
		{"RemoveTimer 后 SetTimer：新定时器不得被更早的 Remove 误删", opRemove, opSet, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for round := range rounds {
				tw, tk := newTestWheel(t, 10*time.Millisecond, 8)

				started := make(chan struct{})
				release := make(chan struct{})
				tw.SetTimer("block", func() {
					close(started)
					<-release
				}, 10*time.Millisecond)
				barrier(tw) // 确保 block 已落槽

				tk.fire()
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("阻断任务未触发（用例前提不成立）")
				}

				// 事件循环已被 block 任务占住：以下事件只能排队。
				sendOne := func(kind opKind) {
					switch kind {
					case opSet:
						tw.SetTimer("x", func() {}, time.Hour)
					case opRemove:
						tw.RemoveTimer("x")
					}
				}
				sendOne(c.first) // 1) 首条事件 → eventCh
				for i := range 63 {
					tw.SetTimer(fmt.Sprintf("f-%d", i), func() {}, time.Hour) // 2) 填满 eventCh（cap 64）
				}
				sendOne(c.second) // 3) 缓冲满 ⇒ 溢出队列

				close(release)
				waitQueuesQuiescent(t, tw)
				if got := tw.HasTimer("x"); got != c.wantPresent {
					t.Fatalf("第 %d 轮：HasTimer(x)=%v，want %v（主队列与溢出队列双路重放乱序，#584）", round, got, c.wantPresent)
				}
			}
		})
	}
}
