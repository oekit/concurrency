package gopool

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestPool_NilTaskRejectedNoWaitGroupLeak nil 任务必须被提交口拒绝且不占用
// wg 计数：历史实现把 f == nil 与内部 ticker 唤醒信号混用，worker/drain
// 跳过 nil 任务时漏掉 wg.Done，Close 永久挂死（core#deep-1223）。
func TestPool_NilTaskRejectedNoWaitGroupLeak(t *testing.T) {
	p := NewPool("nil-task", PoolOption{TaskChanBuffer: 8})

	if err := p.CtxGo(context.Background(), nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("CtxGo(nil task) err = %v, want ErrNilTask", err)
	}
	if err := p.Go(nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("Go(nil task) err = %v, want ErrNilTask", err)
	}
	if err := p.CtxGo(nil, nil); !errors.Is(err, ErrNilTask) { //nolint:staticcheck // SA1012 故意传 nil，验证 ErrNilTask 与 nil ctx 归一
		t.Fatalf("CtxGo(nil ctx, nil task) err = %v, want ErrNilTask", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatalf("nil 任务泄漏 WaitGroup 计数，Close 超时/失败: %v", err)
	}
}

// TestPool_CtxGoNilContextNormalized nil ctx 按 Background 归一：任务 panic
// 时 PanicHandler 拿到的 ctx 不得为 nil（core#159 全仓口径）。
func TestPool_CtxGoNilContextNormalized(t *testing.T) {
	p := NewPool("nil-ctx", PoolOption{TaskChanBuffer: 4})
	gotCtx := make(chan context.Context, 1)
	p.SetPanicHandler(func(ctx context.Context, _ any, _ []byte) {
		gotCtx <- ctx
	})

	if err := p.CtxGo(nil, func() { panic("boom") }); err != nil { //nolint:staticcheck // SA1012 故意传 nil，验证 nil ctx 归一
		t.Fatalf("CtxGo(nil ctx) err = %v, want nil", err)
	}
	select {
	case ctx := <-gotCtx:
		if ctx == nil {
			t.Fatal("PanicHandler 收到 nil ctx（CtxGo 未归一 nil ctx）")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PanicHandler 未被调用")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
