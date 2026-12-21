package async

import (
	"runtime/debug"

	pkgerrors "github.com/oekit/pkg/errors"
)

// PanicError 是 panic 收编为 error 的载体——全矩阵唯一载体
// pkg/errors.PanicError 的类型别名。
//
// Value/Stack/Task 字段与 Error()/ValueType()/Unwrap() 方法全部单源
// pkg/errors（v0.86.0 起 pkg 载体增 Task 字段）：Labeled 变体的 Task 标签
// 写入 Task 字段，非空时 Error() 以 "task=<Task>: " 前缀标识任务来源。
// 本包不再自持第二份载体或 As 互认桥——两族类型同一。
type PanicError = pkgerrors.PanicError

// NewPanicError 供包内其他收编点（syncx.FanInErr 逐槽、singleflight waiter）
// 构造统一载体；外部消费方一般不需要——错误已经从 RunSafe*/Slot.Err 拿到。
func NewPanicError(r any) *PanicError {
	return newPanicError("", r)
}

// newRecoveredPanicError 把 recover() 的返回值经 org 单源收编（#261）：
// pkg errors.Recovered 负责 r==nil 判定、栈采集与 error 身份内建（全矩阵
// 唯一实现），本函数只补 Task 标签。r 为 nil（无 panic）返回 nil——defer
// 惯用法直接 `if pe := newRecoveredPanicError(recover()); pe != nil`。
func newRecoveredPanicError(task string, r any) *PanicError {
	perr := pkgerrors.Recovered(r)
	if perr == nil {
		return nil
	}
	pe := perr.(*pkgerrors.PanicError) // pkg/errors 契约：Recovered 恒返 *PanicError
	pe.Task = task
	return pe
}

// newPanicError 组装 PanicError（内部统一入口，带任务标签）。
func newPanicError(task string, r any) *PanicError {
	if pe := newRecoveredPanicError(task, r); pe != nil {
		return pe
	}
	// r 为 nil 的显式构造（Recovered 的 nil 语义是「没有 panic」，
	// 与本入口的「构造一个 Value 为 nil 的载体」不同）
	return &PanicError{Stack: debug.Stack(), Task: task}
}
