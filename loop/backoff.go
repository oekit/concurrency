package loop

import (
	"math"
	"time"
)

// Backoff 退避节奏参数（#466）。
//
// 面向「长驻轮询远端资源」形态：资源不可用期用恒定间隔是忙等轰击，标准
// 应对是指数退避 + 抖动。此前 loop 的节奏模型只有恒定间隔（Config.Interval），
// 宿主要么硬扛恒定间隔、要么退出 loop 自写 backoff 循环——后者正是 loop
// 立包要收编的手写轮子（retry.Do 面向有限次调用退避，长驻轮询的退避归
// loop 管，分工不同）。
//
// 退避序列（逐条钉死）：
//
//   - 第 n 次**连续失败**后的等待时长 = Initial * Factor^(n-1)，封顶 Max；
//   - Factor <= 1 视为 1（固定间隔，不增长；计算 O(1)，不随 n 扫描，#559）；
//   - Max <= 0 = 不封顶；
//   - Initial <= 0 视为 0（不等待）；
//   - 抖动：注入 [Backoff.Jitter] 后，实际等待 = 计算值 * (0.5 + 0.5*随机数)
//     ⇒ 落在 [计算值/2, 计算值] 区间内。下限恒为计算值的一半——打散同时
//     失败的重试风暴，且**不会退化成忙等**（下限不塌到 0）。nil = 无抖动
//     （实际等待 = 计算值）。注入点存在的理由是可测：测试注入确定性序列
//     即可断言实际等待时长，不必依赖真实随机源。
//
// 「失败/成功」的判据（轮次函数没有 error 返回值，panic 收编是当前 API 下
// 唯一可观测的失败信号）与组合语义见 [Config.Backoff]。
type Backoff struct {
	// Initial 首轮（重置后）退避时长；<=0 视为 0（不等待）。
	Initial time.Duration
	// Max 单次退避上限；<=0 = 不限。
	Max time.Duration
	// Factor 每次失败的倍数因子；<=1 视为 1（固定间隔，不增长）。
	Factor float64
	// Jitter 可选抖动源：返回 [0,1) 的随机数，出界值被钳到 [0,1]。
	// nil = 无抖动。注入点为了可测。
	Jitter func() float64
}

// next 返回第 n 次连续失败后的等待时长（n 从 1 起；n<1 视为 1）。
//
// 计算值先封顶 Max 再叠抖动：抖动作用在**封顶后的**值上（否则实际等待
// 可能越过 Max 这道硬上限）。溢出饱和到 MaxInt64 而不是回绕成负值。
func (b *Backoff) next(n int) time.Duration {
	if b == nil || b.Initial <= 0 {
		return 0
	}
	if n < 1 {
		n = 1
	}
	factor := b.Factor
	if factor <= 1 {
		factor = 1
	}
	d := float64(b.Initial)
	// factor<=1（固定间隔，含零值 Factor 钳到 1）已短路：d 恒为 Initial，增长循环的
	// 三个 break 条件（Max 封顶/Inf/MaxInt64）全部不可达 ⇒ 此前跑满 n-1 次乘法是
	// O(n) 空转；而 loopBackoff 的 fails 无上界 ⇒ 长驻失败循环累计 O(n²)（#559）。
	// 与 retry 退避的封顶/溢出短路口径对齐：固定间隔档直接 O(1) 取值。
	if factor > 1 {
		for i := 1; i < n; i++ {
			if b.Max > 0 && d >= float64(b.Max) {
				d = float64(b.Max)
				break
			}
			d *= factor
			if math.IsInf(d, 1) || d > float64(math.MaxInt64) {
				d = float64(math.MaxInt64)
				break
			}
		}
	}
	if b.Max > 0 && d > float64(b.Max) {
		d = float64(b.Max)
	}
	if b.Jitter != nil {
		j := b.Jitter()
		if j < 0 {
			j = 0
		}
		if j > 1 {
			j = 1
		}
		d *= 0.5 + 0.5*j
	}
	// float64(math.MaxInt64) 实际是 2^63（int64 上界在 float64 里不可精确
	// 表示）⇒ 直接转 time.Duration 会溢出成负值（-2562047h47m16.854775808s）。
	// 这里按「>= 上界」判并返回 MaxInt64 本身（int64 常量，转换精确）。
	if d >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(d)
}
