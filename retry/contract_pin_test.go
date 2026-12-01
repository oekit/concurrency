package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestDo_DelayHintNotJittered（2026-12-01 弹性族审计条目 3 契约钉子）：
// DelayHint 命中的等待必须原样尊重服务端建议（仅 MaxDelay 封顶），不叠加
// 客户端抖动——建议是服务端对限流窗口的直接指令，抖动会把它变成随机档。
// 开满 JitterRatio 的配置下，hint 路径的等待必须逐次精确等于建议值。
func TestDo_DelayHintNotJittered(t *testing.T) {
	const hint = 200 * time.Millisecond
	cfg := Config{
		Attempts:    2,
		Delay:       time.Second,
		JitterRatio: 0.5, // 计算退避会抖，hint 路径不许抖
		DelayHint:   func(error) (time.Duration, bool) { return hint, true },
		Retryable:   func(error) bool { return true },
	}
	start := time.Now()
	attempts := 0
	_ = Do(context.Background(), cfg, func(int) error {
		attempts++
		return errors.New("always")
	})
	elapsed := time.Since(start)
	// 一次重试等待 = hint（200ms）。若 hint 被叠了 0.5 比例抖动，
	// 等待 ∈ [200ms, 300ms)，且 100ms 的容差足够把抖动暴露出来。
	if elapsed < hint-time.Millisecond*20 || elapsed > hint+time.Millisecond*20 {
		t.Fatalf("hint 路径被叠抖动或时长漂移: elapsed=%v want≈%v", elapsed, hint)
	}
	if attempts != 2 {
		t.Fatalf("attempts=%d want 2", attempts)
	}
}

// TestIdempotentMethod（2026-12-01 弹性族审计条目 4 集合钉子）：与
// httpx idempotentForRetry / nns-endpoint methodIdempotent 的方法集一致
// （RFC 9110 幂等 + TRACE）；大小写不敏感；POST/PATCH 恒否（#129 教训）。
func TestIdempotentMethod(t *testing.T) {
	yes := []string{"GET", "get", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE"}
	no := []string{"POST", "post", "PATCH", "CONNECT", "", "QUERY"}
	for _, m := range yes {
		if !IdempotentMethod(m) {
			t.Errorf("IdempotentMethod(%q) = false, want true", m)
		}
	}
	for _, m := range no {
		if IdempotentMethod(m) {
			t.Errorf("IdempotentMethod(%q) = true, want false", m)
		}
	}
}
