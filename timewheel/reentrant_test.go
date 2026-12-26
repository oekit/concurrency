package timewheel

import (
	"fmt"
	"testing"
	"time"
)

// TestTimingWheel_ReentrantSetTimerWithFullEventBuffer #543 回归：事件循环被
// 同步到期任务占住期间 eventCh（cap 64）被塞满；任务收尾时的自续订 SetTimer
// 不得阻塞在满缓冲上（转存溢出队列，任务返回后由循环重放）——此前 send 阻塞
// 导致「循环等任务返回、任务等循环消费」整轮永久死锁，唯一出路 Close。
func TestTimingWheel_ReentrantSetTimerWithFullEventBuffer(t *testing.T) {
	tw, tk := newTestWheel(t, 10*time.Millisecond, 8)

	taskStarted := make(chan struct{})
	release := make(chan struct{})
	rearmed := make(chan struct{})

	tw.SetTimer("boom", func() {
		close(taskStarted)
		<-release // 占住事件循环
		// 轻量自续订：缓冲已满时亦不得阻塞（#543）
		tw.SetTimer("rearm", func() {}, 10*time.Millisecond)
		close(rearmed)
	}, 10*time.Millisecond)
	barrier(tw) // 确保 boom 的 SetTimer 已落槽

	tk.fire() // 推进一格触发 boom
	select {
	case <-taskStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("到期任务未被触发（用例前提不成立）")
	}

	// 事件循环被任务占住，eventCh 缓冲（cap 64）被填满
	for i := range 64 {
		tw.SetTimer(fmt.Sprintf("filler-%d", i), func() {}, time.Hour)
	}

	close(release)
	select {
	case <-rearmed:
	case <-time.After(2 * time.Second):
		t.Fatal("任务内自续订 SetTimer 阻塞（事件循环与自身任务互等）")
	}

	// 任务返回后溢出事件被重放：整轮恢复正常，自续订落槽可查询
	done := make(chan bool, 1)
	go func() { done <- tw.HasTimer("rearm") }()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("任务内重入 SetTimer 的事件丢失（溢出队列未被重放）")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("任务返回后 HasTimer 仍阻塞——事件循环未恢复消费")
	}
}
