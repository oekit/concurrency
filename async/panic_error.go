package async

import (
	"fmt"
	"runtime/debug"

	pkgerrors "github.com/oekit/pkg/errors"
)

// PanicError 是 panic 收编为 error 的统一载体（#12）。
//
// RunSafeErr / RunSafeRet / RunSafeRetLabeled 的 panic 分支、syncx.FanInErr
// 的逐槽收编、singleflight.Flight 的 waiter 错误路径均使用本类型——调用方
// 用 errors.As 即可区分「panic 失败」与「业务错误」，拿到原始 payload 与栈，
// 再按自己的 logger 补挂领域上下文后决定降级或透传。
//
// Error() 文案**类型段恒在场**（v0.49.0 起）："panic: <类型>: <值>"
// （Labeled 变体 "task=<Task>: panic: <类型>: <值>"）——与 org 单源
// pkg/errors.PanicError 的文案**逐字一致**，两族载体不再分叉。
//
// ⚠️ v0.49.0 的文案变更属**可观测语义 breaking**（BREAKING，CHANGELOG 有
// 公告）：旧形态不带类型段，按 panic 文案做匹配的调用方（如正则
// `panic: (\w+)`）会失配。兼容期出口见 [PanicError.ErrorLegacy]
// （旧形态精确复刻，保留一个 minor，v0.50.0 删除）。
//
// 与 org panic 收编单源（pkg/errors.PanicError，#381）的分工：捕获与转换
// 全部走 pkg errors.Recovered（全矩阵唯一实现——nil 判定、栈采集、error
// 身份内建）；本类型是本仓的兼容载体，额外携带 Task 标签并保留历史 Error()
// 文案，Unwrap（#267）与 pkg 同口径。
type PanicError struct {
	// Value 是 recover() 的原始值。
	Value any
	// Stack 是 panic 时的调用栈（pkg errors.Recovered 采集，与 PanicHandler
	// 收到的同一份）。
	Stack []byte
	// Task 是 Labeled 变体的任务标签；非 Labeled 为空。
	Task string
}

func (e *PanicError) Error() string {
	if e.Task != "" {
		return fmt.Sprintf("task=%s: panic: %s: %v", e.Task, e.ValueType(), e.Value)
	}
	return fmt.Sprintf("panic: %s: %v", e.ValueType(), e.Value)
}

// Unwrap 返回 panic 值中的 error（panic 值不是 error 时返回 nil）（#267）：
// 业务侧 panic(err)（断言失败、require 类 panic 的常见形态）经收编后，
// 调用方仍能 errors.Is / errors.As 穿透本类型直达原始错误——错误身份全链
// 不再丢，与 pkg errors.PanicError 及同簇 fanout.ItemError 的 Unwrap 纪律
// 对齐。
func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}

// As 让 errors.As 能把 *PanicError 判成 *pkgerrors.PanicError（#470）。
//
// 背景：panic 收编有两个载体——本仓的兼容载体 *async.PanicError（多带一个
// Task 标签）与 org 单源的 *pkgerrors.PanicError（#381）。跨收编点搬运错误
// 的调用方必须对两种具体类型各写一次 As 分支（同一 panic 事件经不同收编点
// 产出不同类型），按 panic 文案做的告警正则（panic: (\w+)）在两族日志里
// 命中率也不同。
//
// 本方法让两个载体**单向互认**：errors.As(asyncErr, &pkgErr) 现在能取到
// *pkgerrors.PanicError（Value 与 Stack 逐字搬运）。Task 标签是本仓专有
// 字段，pkg 载体里没有对应位置——标签只在本仓载体上保留。
//
// 单向的原因：pkg 是零内部依赖底座，不能反向引 concurrency ⇒ pkg 侧的
// *pkgerrors.PanicError 无法反向认本仓载体（那需要 pkg 引 concurrency，
// 破红线）。本仓引 pkg 是允许的方向边。
//
// 文案口径（v0.49.0 起两族一致）：async 的 Error() 文本与 pkg 载体的
// "panic: <类型>: <值>" 逐字相同——本载体不再丢类型信息（#470 文案面）。
// 旧文案形态以 [PanicError.ErrorLegacy] 保留一个 minor 兼容期。
func (e *PanicError) As(target any) bool {
	if t, ok := target.(**pkgerrors.PanicError); ok {
		*t = &pkgerrors.PanicError{Value: e.Value, Stack: e.Stack}
		return true
	}
	return false
}

// ValueType 返回 panic 值的类型名（%T 口径）——类型信息的**程序化读取面**
// （#470）。
//
// 为什么要有它：#470 的病灶是「类型信息只存在于文案里」——pkg 载体的
// Error() 文本带 %T，但调用方要按类型做判定（分类 / 告警路由 / 序列化）
// 只能正则啃文案；本仓载体的文案连类型段都没有，类型信息对调用方彻底
// 失焦。本方法把类型信息补成可编程读取的面。
//
// 口径单源：规则本体在 org 收编单源 pkg/errors.PanicError.ValueType
// （v0.79.0 起），本仓载体是兼容载体，转调之，不自研第二份 %T 口径——
// 两族载体各写一份规则正是 #470 指出的漂移形态。
//
// 本方法与 [PanicError.Error] 的类型段同源：Error() 的 %T 段直接取自
// 本方法（转调 pkg 单源），两处永不各写一份 %T 规则（#470 文案面）。
func (e *PanicError) ValueType() string {
	carrier := pkgerrors.PanicError{Value: e.Value}
	return carrier.ValueType()
}

// ErrorLegacy 返回 **v0.49.0 之前**的旧文案形态（不带类型段）。
//
// Deprecated: 旧文案形态的兼容期出口，**v0.50.0 删除**。新代码用
// [PanicError.Error]（类型段恒在场，且与 org 单源 pkg/errors.PanicError
// 逐字一致）；仍在按旧文案匹配日志的调用方，在兼容期内改用本方法并把
// 自己的匹配逻辑迁到类型段上。
//
// 本方法是 v0.49.0 之前文案的**精确复刻**（"panic: <值>"；Labeled 变体
// "task=<Task>: panic: <值>"），不是新文案的别名——兼容期出口给的是旧形态
// 本身，调用方拿到的文本与升级前逐字相同。
func (e *PanicError) ErrorLegacy() string {
	if e.Task != "" {
		return fmt.Sprintf("task=%s: panic: %v", e.Task, e.Value)
	}
	return fmt.Sprintf("panic: %v", e.Value)
}

// NewPanicError 供包内其他收编点（syncx.FanInErr 逐槽、singleflight waiter）
// 构造统一载体；外部消费方一般不需要——错误已经从 RunSafe*/Slot.Err 拿到。
func NewPanicError(r any) *PanicError {
	return newPanicError("", r)
}

// newRecoveredPanicError 把 recover() 的返回值经 org 单源收编为本仓载体
// （#261）：pkg errors.Recovered 负责 r==nil 判定、栈采集与 error 身份
// 内建（全矩阵唯一实现），本函数只补 Task 标签。r 为 nil（无 panic）返回
// nil——defer 惯用法直接 `if pe := newRecoveredPanicError(recover()); pe != nil`。
func newRecoveredPanicError(task string, r any) *PanicError {
	perr := pkgerrors.Recovered(r)
	if perr == nil {
		return nil
	}
	// Recovered 非 nil 时恒为 *pkgerrors.PanicError
	pe, ok := perr.(*pkgerrors.PanicError)
	if !ok { // 防御：单源契约变更时退回裸构造，不 panic
		return &PanicError{Value: r, Stack: debug.Stack(), Task: task}
	}
	return &PanicError{Value: pe.Value, Stack: pe.Stack, Task: task}
}

// newPanicError 组装 PanicError（内部统一入口，带任务标签）。
func newPanicError(task string, r any) *PanicError {
	if pe := newRecoveredPanicError(task, r); pe != nil {
		return pe
	}
	// r 为 nil 的显式构造（Recovered 的 nil 语义是「没有 panic」，
	// 与本入口的「构造一个 Value 为 nil 的载体」不同）——保持历史行为
	return &PanicError{Stack: debug.Stack()}
}
