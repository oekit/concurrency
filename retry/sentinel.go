package retry

import "errors"

// OnSentinel 构造「只对某个哨兵错误重试 + 零退避」的预设配置（#467）。
//
// 这是跨仓复现率最高的重试形态：CAS 乐观并发冲突（compare-and-swap 撞了
// 就要重试）、分布式锁抢占失败、幂等键撞车——「只重试这一种错误、其余
// 第一次就上抛、且两次之间不等待」是它们的共同诉求。此前各使用方手抄
// Config 字面量（下游同一仓里甚至出现两份逐字双胞胎，只有哨兵名不同），
// 改一次参数要改 N 处、漏一处没人知道。
//
// 语义（逐条钉死）：
//
//   - Retryable = errors.Is(err, target)：命中 target（含被包装的形态——
//     errors.Is 穿透 Unwrap 链）才重试；其余错误**第一次就上抛**，不重试；
//   - **零退避**：Delay/MaxDelay/Jitter 均为 0，Linear/Exponential 均 false
//     ⇒ 两次尝试之间不等待（DoValue 的 delay<=0 分支直接续跑）。CAS 重试是
//     「同一请求再来一次」，不是「退避后再来」——退避在这里是纯粹的浪费；
//   - attempts <= 1 视为 1（与 Config.Attempts 同口径：跑一次即止）；
//     attempts < 0 = 无界重试（[UnboundedAttempts] 同口径，直到成功或 ctx 取消）；
//   - target 为 nil ⇒ 判据恒假（errors.Is(err, nil) 只在 err == nil 时为真，
//     而 nil 错误是成功路径）⇒ 等价于「只跑一次」。fail-closed：宁可一次
//     就上抛，也不因为哨兵写错而变成「什么都重试」。
//
// ctx 取消感知不因零退避而失效：DoValue 每轮开头检查 ctx.Err()（Delay=0
// 的忙等路径同样感知取消，见 DoValue 契约）。
//
// 用法：
//
//	cfg := retry.OnSentinel(ErrStale, 4)
//	err := retry.Do(ctx, cfg, func(attempt int) error { return casUpdate(ctx) })
func OnSentinel(target error, attempts int) Config {
	return Config{
		Attempts: attempts,
		Retryable: func(err error) bool {
			return errors.Is(err, target)
		},
	}
}
