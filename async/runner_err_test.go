package async

import (
	"context"
	"errors"
	"testing"
	"time"
)

// waitReport 等一次上报（实例或全局）。
func waitReport(t *testing.T, ch chan any, what string) any {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("%s 未收到上报", what)
		return nil
	}
}

func TestRunner_GoSafeWithErr_ReportsToInstanceHandlerOnly(t *testing.T) {
	errX := errors.New("fn failed")
	prev := panicHandler.Load()
	t.Cleanup(func() { panicHandler.Store(prev) })

	globalCh := make(chan any, 4)
	var h PanicHandler = func(ctx context.Context, r any, stack []byte) { globalCh <- r }
	panicHandler.Store(&h)

	instCh := make(chan any, 4)
	r := Runner{Handler: func(ctx context.Context, v any, stack []byte) { instCh <- v }}
	r.GoSafeWithErr(func() error { return errX })

	v := waitReport(t, instCh, "实例 handler")
	err, ok := v.(error)
	if !ok || !errors.Is(err, errX) {
		t.Fatalf("实例 handler 收到的不是 fn 错误：%v", v)
	}
	select {
	case gv := <-globalCh:
		t.Fatalf("全局 handler 不该收到 fn 错误，却收到 %v", gv)
	case <-time.After(200 * time.Millisecond):
	}
}

func TestRunner_RunSafeWithErr_ReportsAndReturns(t *testing.T) {
	errX := errors.New("fn failed")
	instCh := make(chan any, 4)
	r := Runner{Handler: func(ctx context.Context, v any, stack []byte) { instCh <- v }}

	got := r.RunSafeWithErr(func() error { return errX })
	if !errors.Is(got, errX) {
		t.Fatalf("返回值应是 fn 的错误，实际 %v", got)
	}
	v := waitReport(t, instCh, "实例 handler")
	if e, ok := v.(error); !ok || !errors.Is(e, errX) {
		t.Fatalf("实例 handler 收到的不是 fn 错误：%v", v)
	}
}

func TestRunner_RunSafeWithErr_PanicStillCollected(t *testing.T) {
	instCh := make(chan any, 4)
	r := Runner{Handler: func(ctx context.Context, v any, stack []byte) { instCh <- v }}

	got := r.RunSafeWithErr(func() error { panic("boom") })
	var pe *PanicError
	if !errors.As(got, &pe) {
		t.Fatalf("panic 应被收编为 *PanicError，实际 %T", got)
	}
	_ = waitReport(t, instCh, "实例 handler")
}

func TestRunner_GoSafeWithContext_ReportsWithCtx(t *testing.T) {
	errX := errors.New("fn failed")
	type ctxKey struct{}
	instCh := make(chan any, 4)
	ctxSeen := make(chan any, 4)
	r := Runner{Handler: func(ctx context.Context, v any, stack []byte) {
		ctxSeen <- ctx.Value(ctxKey{})
		instCh <- v
	}}

	ctx := context.WithValue(context.Background(), ctxKey{}, "tag")
	r.GoSafeWithContext(ctx, func(c context.Context) error { return errX })

	v := waitReport(t, instCh, "实例 handler")
	if e, ok := v.(error); !ok || !errors.Is(e, errX) {
		t.Fatalf("实例 handler 收到的不是 fn 错误：%v", v)
	}
	got := waitReport(t, ctxSeen, "ctx")
	if got != "tag" {
		t.Fatalf("汇报未携带调用方 ctx：%v", got)
	}
}
