package httpx

import "reflect"

// isNilInterface 判定接口值是否为 nil（含 typed-nil，concurrency#588）：
// 无类型 nil 直接判等；指针/映射/切片/通道/函数等可 nil 种类用反射 IsNil。
//
// [RetryableWithHeaders] 的 h 判定共用此判据：接口恒等判定只挡无类型 nil，
// (*http.Header)(nil) 会在 403 路径上触发 h.Get（nil 指针值方法调用）裸
// panic。同规则见 batch/executor.go 的 isNilTaskContainer（#574）。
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
