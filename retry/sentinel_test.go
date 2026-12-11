package retry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestOnSentinel_RetriesOnlyTarget(t *testing.T) {
	stale := errors.New("stale")
	calls := 0
	err := Do(context.Background(), OnSentinel(stale, 3), func(attempt int) error {
		calls++
		if calls < 3 {
			return fmt.Errorf("wrapped: %w", stale)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("第三次命中哨兵应成功，实际 %v", err)
	}
	if calls != 3 {
		t.Fatalf("调用次数 = %d，期望 3", calls)
	}
}

func TestOnSentinel_NonTargetErrorNotRetried(t *testing.T) {
	stale := errors.New("stale")
	other := errors.New("other")
	calls := 0
	err := Do(context.Background(), OnSentinel(stale, 5), func(attempt int) error {
		calls++
		return other
	})
	if !errors.Is(err, other) {
		t.Fatalf("期望上抛 other，实际 %v", err)
	}
	if calls != 1 {
		t.Fatalf("非哨兵错误不应重试：调用 %d 次", calls)
	}
}

func TestOnSentinel_AttemptsExhausted(t *testing.T) {
	stale := errors.New("stale")
	calls := 0
	err := Do(context.Background(), OnSentinel(stale, 2), func(attempt int) error {
		calls++
		return stale
	})
	if !errors.Is(err, stale) {
		t.Fatalf("期望返回哨兵错误，实际 %v", err)
	}
	if calls != 2 {
		t.Fatalf("调用次数 = %d，期望 2（attempts 含首次）", calls)
	}
}

func TestOnSentinel_ZeroBackoff(t *testing.T) {
	stale := errors.New("stale")
	start := time.Now()
	calls := 0
	_ = Do(context.Background(), OnSentinel(stale, 50), func(attempt int) error {
		calls++
		return stale
	})
	if calls != 50 {
		t.Fatalf("调用次数 = %d，期望 50", calls)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("零退避档耗时 %v，期望无退避等待（<1s）", elapsed)
	}
}

func TestOnSentinel_NilTargetNeverRetries(t *testing.T) {
	calls := 0
	err := Do(context.Background(), OnSentinel(nil, 5), func(attempt int) error {
		calls++
		return errors.New("boom")
	})
	if err == nil {
		t.Fatal("期望返回错误")
	}
	if calls != 1 {
		t.Fatalf("nil 哨兵应 fail-closed（只跑一次），实际调用 %d 次", calls)
	}
}
