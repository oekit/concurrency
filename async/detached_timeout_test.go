package async

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestDetachedWithTimeout_Bounded #459：上界生效、parent 取消不波及。
func TestDetachedWithTimeout_Bounded(t *testing.T) {
	parent, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()

	ctx, cancel := DetachedWithTimeout(parent, 30*time.Millisecond)
	defer cancel()

	// parent 先取消：脱钩面不应被打断
	parentCancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("应有明确截止时间")
	}
	if time.Until(deadline) > time.Second {
		t.Fatalf("截止时间应在 timeout 量级: %v", time.Until(deadline))
	}
	select {
	case <-ctx.Done():
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			t.Fatalf("到点应 DeadlineExceeded: %v", ctx.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("上界未生效（收场悬挂）")
	}
}

// TestDetachedWithTimeout_KeepsValues values 经 Value 链保留。
func TestDetachedWithTimeout_KeepsValues(t *testing.T) {
	type keyT string
	parent := context.WithValue(context.Background(), keyT("k"), "v")
	ctx, cancel := DetachedWithTimeout(parent, time.Second)
	defer cancel()
	if got, _ := ctx.Value(keyT("k")).(string); got != "v" {
		t.Fatalf("values 应保留: %q", got)
	}
}

// TestDetachedWithTimeout_NonPositive timeout<=0 等价 DetachedContext（无上界）。
func TestDetachedWithTimeout_NonPositive(t *testing.T) {
	if _, ok := DetachedContext(context.Background()).Deadline(); ok {
		t.Fatal("前置：DetachedContext 无 deadline")
	}
	ctx, cancel := DetachedWithTimeout(context.Background(), 0)
	defer cancel()
	if _, ok := ctx.Deadline(); ok {
		t.Fatal("timeout=0 应无上界（由调用方自管）")
	}
	ctx2, cancel2 := DetachedWithTimeout(context.Background(), -time.Second)
	defer cancel2()
	if _, ok := ctx2.Deadline(); ok {
		t.Fatal("timeout<0 应无上界")
	}
}
