package ratelimit

import (
	"context"
	"testing"
)

// TestKeyedLimiterOf_TypedNilLimiterRejected 钉住 concurrency#588：三处登记
// 入口（Create / Replace / ReplaceIfChanged）的 nil 拒绝必须含 typed-nil——
// (*SlidingWindow)(nil) 接口非 nil，接口恒等判定会放行并登记成功，之后该 key
// 每次 Allow 在滑动窗口内部 nil-deref panic（Replace 是速率热更入口，一次
// typed-nil 热更即把正在服务的 key 打成恒 panic）。
func TestKeyedLimiterOf_TypedNilLimiterRejected(t *testing.T) {
	kl := NewKeyedLimiterOf[string](func() Limiter {
		return NewTokenBucket(1, 1)
	})
	defer kl.Close(context.Background())

	var typedNil *SlidingWindow
	cases := []struct {
		name     string
		register func() bool
	}{
		{"Create", func() bool { return kl.Create("create", typedNil) }},
		{"Replace", func() bool { return kl.Replace("replace", typedNil) }},
		{"ReplaceIfChanged", func() bool { return kl.ReplaceIfChanged("rate", 100, typedNil) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.register() {
				t.Fatalf("%s(typed-nil limiter) = true, want false", tc.name)
			}
			if kl.Len() != 0 {
				t.Fatalf("len = %d, want 0（typed-nil 不得登记）", kl.Len())
			}
		})
	}
}
