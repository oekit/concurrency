// Package async 提供安全的 goroutine 启动工具。
//
// 适用于所有使用此包的后端服务，防止 goroutine panic 导致进程崩溃。
//
// # 核心特性
//
//   - 自动 recover panic 并记录堆栈
//   - 支持共享 channel 收集错误（GoSafeWithErrChannel）
//   - 一行代码替代 go func(){...}()
//
// # 快速接入
//
// 替代裸 go 关键字：
//
//	async.GoSafe(func() {
//	    doSomething()
//	})
//
// 需要收集多个 goroutine 的错误到同一 channel 时：
//
//	ch := make(chan error, 10)
//	async.GoSafeWithErrChannel(ch, func() error {
//	    return doSomething()
//	})
//
// 错误只需日志上报的后台任务：
//
//	async.GoSafeWithErr(func() error {
//	    return flushBatch(ctx)
//	})
//
// 携带 context 的安全 goroutine：
//
//	async.GoWithContext(ctx, func(ctx context.Context) { doWork(ctx) })
//	async.GoSafeWithContext(ctx, func(ctx context.Context) error { return doWork(ctx) })
//
// 命名后台任务（panic 日志带 task 标签，可按任务聚合告警）：
//
//	async.GoSafeLabeled("janitor", func() { sweep() })
//	async.RunSafeLabeled("batch-flush", func() { flush() })
//
// 脱离请求生命周期、但保留 trace 追踪的后台任务（fire-and-forget 可观测）：
//
//	async.GoDetached(ctx, "deploy-trigger", func(ctx context.Context) { trigger(ctx) })
//
// 旁路任务带句柄（脱离请求生命周期 + 限时 join 主路径，主路径失败也不腰斩旁路）：
//
//	h := async.Spawn(ctx, "operation-stats", func(ctx context.Context) (Stats, error) {
//	    return collectStats(ctx)
//	})
//	list, err := svc.ListOperations(ctx) // 主路径并行跑
//	stats, serr, timedOut := h.WaitUpTo(context.Background(), 5*time.Second)
//	if timedOut || serr != nil {
//	    stats = degradedStats() // 旁路超时/失败 ⇒ 降级数据源（任务继续跑完、结果丢弃）
//	}
//
// 在**别人的 goroutine 边界**上就地收编 panic（第三方 SDK 回调，外层监督够不着），
// 且收编后要把 panic 连同 ctx 交给调用方自己记：
//
//	err := async.RunSafeCtx(ctx, func(ctx context.Context) { handleEvent(ctx, ev) })
//	var pe *async.PanicError
//	if errors.As(err, &pe) { log.ErrorContext(ctx, "事件处理 panic", "panic", pe.Value) }
//
// 需要同时拿返回值用 RunSafeCtxRet：panic 时返回零值与 *PanicError。
// # 使用场景
//
//   - 后台任务：日志上报、指标采集、缓存预热
//   - 并发请求：同时调用多个下游服务
//   - 异步处理：消息发送、文件处理
//
// # Panic 处理
//
// panic 被 recover 后会：
//  1. 记录 panic 信息和完整堆栈到日志
//  2. GoSafeWithErrChannel 会将 panic 转为 error 发送到共享 channel
//  3. 不会影响主 goroutine 的正常运行
//
// # 为什么使用标准库 log 而非 logx
//
// 本包是使用方的 panic 兜底层，必须保持零内部依赖（依赖叶子节点）。
// logx 会间接依赖 middleware、ratelimit 等上层包，而这些包又依赖 async，
// 若 async 反向依赖 logx 将形成导入环。因此本包刻意使用标准库 log。
//
// 生命周期: Stable
package async
