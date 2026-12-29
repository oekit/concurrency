package ratelimit

import "reflect"

// isNilInterface 判定接口值是否为 nil（含 typed-nil，concurrency#588）：
// 无类型 nil 直接判等；指针/映射/切片/通道/函数等可 nil 种类用反射 IsNil。
//
// KeyedLimiterOf 三处登记入口（[KeyedLimiterOf.Create] /
// [KeyedLimiterOf.Replace] / [KeyedLimiterOf.ReplaceIfChanged]）的 nil 拒绝
// 共用此判据：接口恒等判定只挡无类型 nil，(*SlidingWindow)(nil) 会被登记
// 成功，之后该 key 每次 Allow 在滑动窗口内部 nil-deref panic。同规则见
// batch/executor.go 的 isNilTaskContainer（#574）、retry/httpx 的
// isNilInterface。
func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}
