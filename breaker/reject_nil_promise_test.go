package breaker

import (
	"context"
	"errors"
	"testing"
)

// TestRejectReturnsNilPromise #545 回归：Allow / AllowGen 被熔断拒绝时返回
// (nil, [0,] ErrCircuitOpen) 契约——此前返回的 Promise 包装 googlePromise{}
// 零值（typed-nil 接口，p != nil 判真，p.Pass() 即 nil 指针解引用 panic）。
func TestRejectReturnsNilPromise(t *testing.T) {
	br := NewBreaker("reject-nil-promise", WithConsecutiveFailures(1))
	p, err := br.Allow(context.Background())
	if err != nil || p == nil {
		t.Fatalf("首次 Allow 应放行：p=%v err=%v", p, err)
	}
	p.Fail() // 触发熔断（连续失败阈值 1）

	p2, err2 := br.Allow(context.Background())
	if !errors.Is(err2, ErrCircuitOpen) {
		t.Fatalf("第二次 Allow 应被拒：err=%v", err2)
	}
	if p2 != nil {
		t.Fatalf("Allow 拒绝时 Promise 非 nil：%T %#v（godoc 承诺拒绝返回裸 ErrCircuitOpen）", p2, p2)
	}

	gb, ok := br.(GenBreaker)
	if !ok {
		t.Fatal("*circuitBreaker 未实现 GenBreaker")
	}
	p3, gen, err3 := gb.AllowGen(context.Background())
	if !errors.Is(err3, ErrCircuitOpen) {
		t.Fatalf("AllowGen 应被拒：err=%v", err3)
	}
	if p3 != nil || gen != 0 {
		t.Fatalf("AllowGen 拒绝应返回 (nil, 0, ErrCircuitOpen)，实际 promise==nil? %v gen=%d", p3 == nil, gen)
	}
}
