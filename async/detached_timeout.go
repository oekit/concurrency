package async

import (
	"context"
	"time"
)

// DetachedWithTimeout 返回「脱离 parent 取消信号 + 保留 values/观测信息 +
// 明确截止上界」的派生 ctx 与其 cancel（#459）。
//
// 语义 = DetachedContext(parent) 与 context.WithTimeout 的组合——收场场景
// 的通用两步拼装（停机后仍须完成收场，且不得无限挂）：进程收场时 parent
// 已经取消，直接用 parent 的清理协程会被立即打断；而不带上界的脱钩 ctx
// 又可能在卡死的下游上悬挂。本函数一次给出「收场照常跑 + 到点必停」的
// 两个保证，values 与 trace 富化与 DetachedContext 完全一致。
//
//   - timeout > 0：返回的 ctx 在 timeout 后 DeadlineExceeded；parent 的
//     取消/超时不波及（脱钩面语义不变）。
//   - timeout <= 0：等价 DetachedContext（无上界，收场时长由调用方自管），
//     返回的 cancel 是空操作。
//
// 调用方负责调用 cancel 释放计时器（ defer cancel()）；TTL 钳制策略
// （如把超长 timeout 收敛到上界）由调用方定，本函数不做钳制。
func DetachedWithTimeout(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return DetachedContext(parent), func() {}
	}
	return context.WithTimeout(DetachedContext(parent), timeout)
}
