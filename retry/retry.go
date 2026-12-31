// Package retry 可取消的重试与轮询原语（stdlib-only）：带退避的动作重试 +
// 到 deadline 为止的条件轮询。收编自消费方三类手写形态——SQLite busy 退避
// 重试（线性递增）、双副本首启的固定间隔回读、并发败者/终态等待的条件轮询。
package retry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/oekit/pkg/contextx"
	"github.com/oekit/pkg/timex"
)

// ErrTimeout Poll 超时（调用方按需区分「条件未达成」与真错误）。
var ErrTimeout = errors.New("retry: 轮询超时")

// UnboundedAttempts Config.Attempts 的无界档（任意负值等效）：重试直到 fn 成功
// 或 ctx 取消。与「<=1 视为 1」明确区分——1 仍是只跑一次，零值配置不变。
// 命名常量替代消费方的 1<<30 占位写法，意图不再靠注释（#129）。
const UnboundedAttempts = -1

// Config 重试参数。零值 = 只执行一次、不重试。
type Config struct {
	// Attempts 总尝试次数（含首次）；<=1 视为 1（零值 = 只执行一次）。
	// 取负值（推荐常量 UnboundedAttempts）= 无界重试：直到 fn 成功或 ctx 取消，
	// 适用于长驻消费循环（NATS JetStream Fetch、队列拉取、watch stream），
	// 替代 1<<30 占位 hack：
	//
	//	batch, err := retry.DoValue(subCtx, retry.Config{
	//		Attempts:    retry.UnboundedAttempts,
	//		Delay:       100 * time.Millisecond,
	//		MaxDelay:    5 * time.Second,
	//		Exponential: true,
	//	}, fetchFn)
	Attempts int
	// Delay 退避基数。Linear=false 固定间隔；Linear=true 第 i 次失败后等待 Delay*i。
	// Exponential=true 时第 i 次失败后等待 Delay*2^(i-1)（见 Exponential）。
	// **负值 panic**（#136）：负退避 = 零退避，会静默消灭「打散重试风暴」这道
	// 包内核心防线——「漏个负号」的配置错误必须当场暴露而不是静默吞掉（对齐
	// 同矩阵 Lockout「非法值 panic」的哲学；MaxDelay 的负值是「安全忽略=不限」，
	// 没有这类后果，故两者守卫形态不同）。零退避请显式设 0。
	Delay time.Duration
	// MaxDelay 单次退避上限（<=0 不限）。
	MaxDelay time.Duration
	// Linear true=线性递增退避（Delay*i），false=固定间隔。
	// 与 Exponential 同时为 true 时 Exponential 优先。
	Linear bool
	// Exponential true=指数退避 Delay*2^(attempt-1)，受 MaxDelay 封顶。
	// 外部频控（429/5xx）的标准应对姿势。
	Exponential bool
	// Jitter 可选抖动：每次退避在计算结果上叠加 [0, Jitter) 随机量。
	// 0 = 关闭。用于打散同时失败的重试风暴。
	// JitterRatio > 0 时本字段不生效（比例抖动优先，见 JitterRatio）。
	Jitter time.Duration
	// JitterRatio 按当次退避幅度的比例抖动（单边向上）：最终退避 ∈ [d, d*(1+ratio))。
	// 固定 Jitter 在高 attempt 档占比趋零（指数退避下 32s 档 500ms 只占 1.5%），
	// 打散重试风暴失效——比例抖动让占比恒定。>0 时优先于固定 Jitter；0 = 关闭。
	JitterRatio float64
	// DelayHint 从本次错误提取服务端退避建议（如 429/503 的 Retry-After）；
	// ok=true 时建议值取代计算退避，仍受 MaxDelay 封顶（避免服务端小时级建议
	// 把调用方钉死），且**不叠加客户端抖动**——建议是服务端对本次限流窗口的
	// 直接指令，客户端抖动会把它变成 [d, d*(1+ratio)) 的随机档，打乱服务端
	// 的窗口调度（2026-12-01 弹性族审计条目 3 裁决：矩阵 DelayHint 契约
	// =「建议覆盖 + MaxDelay 封顶 + 不叠抖动」三段，与 httpx 同口径；
	// httpx/nns-endpoint 的对照差异见各自 godoc）；ok=false 或 nil 走计算退避。
	// 「仅限流失败采信建议」等门控放在实现里（配合 retry/httpx 的
	// RetryAfterHint 一行接入）。
	DelayHint func(err error) (d time.Duration, ok bool)
	// Retryable 判定错误是否可重试；nil = 所有错误都重试。
	Retryable func(error) bool
}

// Do 执行 fn 至多 Attempts 次（Attempts < 0 时无界，见 UnboundedAttempts），
// 失败按 Config 退避后重试；返回最后一次错误。
// 退避等待感知 ctx 取消（nil 视为 context.Background()）。
//
// 实现上**委托给 DoValue**——退避序列、抖动比例、MaxDelay 封顶、DelayHint 优先、
// Retryable 门控只有一份实现。若这里另写一份循环，任何退避规则的改动都要改两处，
// 早晚会漏（#48 的根因正是「同一个仓里两份实现」）。
func Do(ctx context.Context, cfg Config, fn func(attempt int) error) error {
	_, err := DoValue(ctx, cfg, func(attempt int) (struct{}, error) {
		return struct{}{}, fn(attempt)
	})
	return err
}

// DoValue 是 Do 的泛型伴生：执行 fn 至多 Attempts 次（Attempts < 0 时无界），
// 失败按 Config 退避后重试；
// 成功返回 fn 的结果与 nil，失败返回**零值**与最后一次错误。
//
// 与 Do 同源——Do 即本函数的薄包装，因此「调用方自己重写一遍退避+抖动」导致的
// 语义漂移（#48 的诉求）不会发生：DelayHint 优先、MaxDelay 封顶、比例抖动、
// Retryable 门控、ctx 取消，全部只有一份实现。
//
// 典型用法（装饰器型：重试并返回结果）：
//
//	msg, err := retry.DoValue(ctx, cfg, func(attempt int) (*Message, error) {
//		return callModel(ctx, prompt)
//	})
//
// 契约：
//   - err == nil 时返回值有效；err != nil 时返回**零值**——失败那次的中间结果
//     不可用，返回它会诱导调用方误用未成功的产物。需要拿「失败伴生数据」做
//     错误分类/审计（如状态码、响应摘要）时，让 fn 把它装进 DetailError
//     （见 WithDetail/Detail，#138）——零值契约不动，伴生数据随 lastErr 送达。
//   - 退避等待期间 ctx 取消 → 返回零值与 ctx.Err()。
//   - 每次重试启动前 ctx 已取消 → 返回零值与 ctx.Err()（fn 不再调用；
//     Delay=0 的忙等路径同样感知取消，无界重试不会在取消后空转）。
//   - cfg.Retryable 判为不可重试 → 立即返回零值与该错误。
//   - cfg.Attempts < 0（UnboundedAttempts）= 无界：直到 fn 成功或 ctx 取消。
//   - cfg 零值 = 只执行一次（同 Do）。
func DoValue[T any](ctx context.Context, cfg Config, fn func(attempt int) (T, error)) (T, error) {
	ctx = contextx.OrBackground(ctx)
	unbounded := cfg.Attempts < 0
	attempts := cfg.Attempts
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for attempt := 1; unbounded || attempt <= attempts; attempt++ {
		if attempt > 1 {
			if err := ctx.Err(); err != nil {
				var zero T
				return zero, err
			}
		}
		v, err := fn(attempt)
		if err == nil {
			return v, nil
		}
		lastErr = err
		if !unbounded && attempt == attempts {
			break
		}
		if cfg.Retryable != nil && !cfg.Retryable(err) {
			var zero T
			return zero, err
		}
		delay := backoff(cfg, attempt, err)
		if delay <= 0 {
			continue
		}
		if err := Wait(ctx, delay); err != nil {
			var zero T
			return zero, err
		}
	}
	var zero T
	return zero, lastErr
}

// Backoff 计算第 attempt 次失败后的单次退避时长（attempt 从 1 起、与 fn(attempt)
// 同口径；attempt < 1 视为 1）。供**预计算**场景使用——典型如给分布式锁的 TTL
// 做覆盖预算（锁必须活过整个重试窗口，否则重试中途锁过期、并发实例双跑）：
//
//	ttl := execTimeout + retry.TotalBackoff(cfg, cfg.Attempts)
//
// 与 Do/DoValue 实跑共用同一公式（见 computedDelay）：库内公式改动同步反映到
// 预计算面，消费方不必手抄指数退避、不存在「库内改了手抄版没改」的漂移（#128）。
//
// 抖动口径 = **上限**：返回值是实跑等待的保守上界。JitterRatio > 0 时上界为
// 计算值*(1+ratio)，否则 Jitter > 0 时为 计算值+Jitter（均饱和到 MaxInt64），
// 实跑等待落在 [计算值, 本返回值) 内；Jitter=0 时本函数即精确等待值。
//
// DelayHint 不参与预计算：服务端建议依赖具体错误，预计算无从得知。启用
// DelayHint 的配置做预算时，请以 MaxDelay 作为单次退避的上界另计。
func Backoff(cfg Config, attempt int) time.Duration {
	return jitterCeiling(capDelay(computedDelay(cfg, attempt), cfg.MaxDelay), cfg)
}

// Delay 计算第 attempt 次失败后的**实际等待时长**——实跑口径：抖动取真实随机量、
// DelayHint 服务端建议覆盖计算值、MaxDelay 封顶。失败侧（attempt 从 1 起）。
//
// 与 Backoff 互补，两者**不是**同一量纲：
//
//   - Backoff 返回**上界**（抖动取满），供预算预计算——锁 TTL、重试窗口预算这类
//     「我要先把最坏情况算清楚」的场景；
//   - Delay 返回**这一次真的会等多久**，供自己写等待/循环的调用方。拿 Backoff 当
//     实跑等待会让抖动退化成「恒取上界」的确定值，同一批同时失败的实例仍然撞在
//     同一点上，打散重试风暴的意义随之消失。
//
// Do/DoValue 的实跑退避与本函数同源（见 backoff）：公式、抖动、DelayHint 优先、
// MaxDelay 封顶只有一份实现，消费方不必手抄指数退避（#128 的根因正是手抄）。
//
// cfg.Delay 为负会 panic（与 Do 同口径，#136）。
func Delay(cfg Config, attempt int, err error) time.Duration {
	return backoff(cfg, attempt, err)
}

// TotalBackoff 预计算 attempts 次尝试（含首次，与 Config.Attempts 同口径）的
// 总退避窗口 = 第 1..attempts-1 次失败后各次退避上限之和，供锁 TTL/预算场景；
// 「N 次重试」即 TotalBackoff(cfg, N+1)。attempts <= 1 返回 0。
//
// 口径与 Backoff 一致（含抖动上限）；求和溢出与 attempts < 0（无界重试没有
// 有限窗口）均饱和返回 math.MaxInt64，不回绕为负。
func TotalBackoff(cfg Config, attempts int) time.Duration {
	const maxDur = time.Duration(math.MaxInt64)
	if attempts < 0 {
		return maxDur
	}
	var total time.Duration
	for i := 1; i < attempts; i++ {
		d := Backoff(cfg, i)
		if d <= 0 {
			continue
		}
		if total > maxDur-d {
			return maxDur
		}
		total += d
	}
	return total
}

// SaturatedBackoff 计算第 attempt 次失败后的**饱和指数退避**（不含抖动）：
// initial * 2^(attempt-1)，受 maxDelay 封顶；溢出饱和而非回绕为负——翻倍即将
// 溢出 int64 时（#283 护栏，与 computedDelay 指数分支共用同一实现）直接取
// 封顶值：真实等待只会更大，封顶即正确答案。负等待 = 零等待，会静默绕过退避。
//
// 口径:
//   - attempt < 1 视为 1（与 Config.Attempts / fn(attempt) 同口径）；
//   - initial <= 0 返回 0（无退避 = 立即重试，热循环风险调用方自担）；
//   - maxDelay <= 0 返回 initial（无封顶就不做指数——无界翻倍只会饱和成
//     MaxInt64 纳秒的天文数字，等待原语拿它没有意义）。注意这与 Config.MaxDelay
//     「<=0 不限」的实跑口径刻意不同：那是配置面「0=不限」的直觉，本函数是
//     供自管等待循环的计算原语，无封顶的指数等待没有可辩护语义；
//   - initial >= maxDelay 返回 maxDelay。
//
// 与 Config{Exponential: true} 的关系：initial > 0 且 maxDelay > 0 时与
// computedDelay 指数分支 + MaxDelay 封顶完全同源。收敛自 async/supervise.go
// 的 restartBackoff（#362）——指数公式与 #283 溢出护栏只有一份，监督重启/
// 调度侧的手抄版不会再出现「库内修了护栏、手抄版不跟」的漂移。需要抖动打散
// 重试风暴的场景请走 Config + Do/DoValue/Delay（Jitter/JitterRatio 有单源实现）。
//
// 典型用法（监督/调度侧自算第 k 次连续失败的重启节奏）:
//
//	wait := retry.SaturatedBackoff(1*time.Second, 30*time.Second, consec)
func SaturatedBackoff(initial, maxDelay time.Duration, attempt int) time.Duration {
	if initial <= 0 {
		return 0
	}
	if maxDelay <= 0 {
		return initial
	}
	if initial >= maxDelay {
		return maxDelay
	}
	return capDelay(computedDelay(Config{Delay: initial, Exponential: true, MaxDelay: maxDelay}, attempt), maxDelay)
}

// computedDelay 第 attempt 次失败后的公式退避（Exponential > Linear > 固定间隔），
// 不含 DelayHint 覆盖、MaxDelay 封顶与抖动。退避公式的**唯一**实现：
// Backoff/TotalBackoff 预计算面与 Do 实跑面共用它——「预计算」与「实跑」同源，
// 公式改动不可能只落在一侧（#128 的根因是消费方只能手抄公式）。
func computedDelay(cfg Config, attempt int) time.Duration {
	// Delay 负值守卫（#136）：守在公式唯一实现处，Do/DoValue/Backoff/TotalBackoff
	// 四个面同口径暴露——负值在哪条路径上都不该静默变成零退避
	if cfg.Delay < 0 {
		panic(fmt.Sprintf("retry: Config.Delay 不能为负（got %s）——负退避等于零退避，会静默消灭防重试风暴防线；零退避请显式设 0", cfg.Delay))
	}
	if attempt < 1 {
		attempt = 1
	}
	switch {
	case cfg.Exponential:
		// Delay * 2^(attempt-1)；溢出饱和而非回绕为负。
		// 护栏判据必须含边界（#283）：delay 恰为 1<<62 时翻倍即 1<<63，int64
		// 回绕成负——旧实现用严格 `>` 把这个值放行成负 delay（#166 认定的
		// 「指数路径有防御」实测差一位）。`>=` 与「先护栏后翻倍」配套：进入
		// 翻倍前的 delay 上界是 1<<62，翻倍后 ≤ MaxInt64 恒可表示。
		delay := cfg.Delay
		for i := 1; i < attempt; i++ {
			if delay <= 0 {
				break
			}
			if cfg.MaxDelay > 0 && delay >= cfg.MaxDelay {
				break
			}
			if delay >= time.Duration(1<<62) {
				delay = time.Duration(1<<63 - 1)
				break
			}
			delay *= 2
		}
		return delay
	case cfg.Linear:
		// 线性裸乘溢出回绕成负（#166）：负 delay 原样穿过 capDelay/addJitter，
		// 到 DoValue 变成 delay<=0 直通——退避静默消失，无界重试退化成紧循环。
		// 复用指数路径的溢出饱和口径：attempt 超过 MaxInt64/Delay 即饱和到
		// MaxInt64，三条退避路径的防御保持一致（固定路径天然安全）。
		if cfg.Delay > 0 && int64(attempt) > int64(math.MaxInt64)/int64(cfg.Delay) {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(attempt) * cfg.Delay
	default:
		return cfg.Delay
	}
}

// capDelay MaxDelay 封顶（<=0 不限）。
func capDelay(delay, max time.Duration) time.Duration {
	if max > 0 && delay > max {
		return max
	}
	return delay
}

// jitterCeiling 含抖动的单次退避上界（Backoff 的「上限」口径）：计算值 +
// 抖动幅度（JitterRatio 比例抖动优先，否则固定 Jitter），饱和不回绕。
// 与 addJitter 的实际取值 [0, span) 对齐：任何实跑等待都 < 返回值。
func jitterCeiling(delay time.Duration, cfg Config) time.Duration {
	var span int64
	switch {
	case cfg.JitterRatio > 0:
		span = jitterSpanRatio(delay, cfg.JitterRatio)
	case cfg.Jitter > 0:
		span = int64(cfg.Jitter)
	}
	if span <= 0 {
		return delay
	}
	if delay > time.Duration(math.MaxInt64)-time.Duration(span) {
		return time.Duration(math.MaxInt64)
	}
	return delay + time.Duration(span)
}

// backoff Do 实跑口径：计算退避（见 computedDelay）→ DelayHint 建议覆盖 →
// MaxDelay 封顶 → 抖动（JitterRatio 比例抖动优先，否则固定 Jitter）。
func backoff(cfg Config, attempt int, err error) time.Duration {
	// 服务端退避建议覆盖计算退避（负值视为无效走计算值）。建议命中时
	// 直接封顶返回——**跳过抖动段**（Config.DelayHint 契约：服务端指令
	// 不叠客户端随机档；此前的「建议值再叠抖动」与 httpx 的「建议不叠」
	// 互斥，2026-12-01 弹性族审计条目 3 裁决采 httpx 语义）。
	if cfg.DelayHint != nil {
		if d, ok := cfg.DelayHint(err); ok && d >= 0 {
			return capDelay(d, cfg.MaxDelay)
		}
	}

	delay := capDelay(computedDelay(cfg, attempt), cfg.MaxDelay)

	// 抖动：比例抖动（单边向上 [d, d*(1+ratio))）优先于固定 Jitter
	//
	// 抖动幅度必须自己钳到 (0, n]：rand.Int63n 的契约是 n > 0，传 0 或负数
	// **直接 panic**。而「退避幅度为 0」是生产可达路径（#55）——
	// cfg.Delay=0（固定/线性/指数三种模式都是 0）、DelayHint 返回 0
	// （服务端 Retry-After: 0）；另有 float64 → int64 溢出成负数的那条路。
	if cfg.JitterRatio > 0 {
		delay = addJitter(delay, jitterSpanRatio(delay, cfg.JitterRatio))
	} else if cfg.Jitter > 0 {
		delay = addJitter(delay, int64(cfg.Jitter))
	}
	return delay
}

// jitterSpanRatio 算比例抖动的幅度 int64(delay*ratio)，钳到 [0, math.MaxInt64]。
//
// float64 → int64 的溢出在 Go 里是实现定义的（amd64 上得到负数），
// 而 rand.Int63n(负数) 同样 panic——一并钳掉。
//
// 幅度算出来为 0（delay*ratio < 1ns，如 1ns×0.5）时返回 0 = 不抖动，
// 不抬成 1ns——那会破坏「按比例」的口径（1ns 的退避不该被抖成 2ns）。
//
// 不用 pkg/mathx.UpwardDuration 的原因：它不承诺饱和（d 接近 MaxInt64 时
// float64 往返会溢出成负延迟），且本包承诺 stdlib-only（见包注释）。
func jitterSpanRatio(delay time.Duration, ratio float64) int64 {
	f := float64(delay) * ratio
	if !(f > 0) { // 0 / 负数 / NaN
		return 0
	}
	if f >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(f)
}

// addJitter 给 delay 加一段 [0, n) 的随机抖动，**饱和**而非回绕成负数。
//
// 「delay + 抖动」本身也会溢出：delay 已接近 MaxInt64 时相加得到负 duration
// → time.After(负数) 立刻返回 → 退避形同虚设（与 pkg/httpjson#45 同源的
// 失效形态：负延迟既绕开封顶又让该轮零等待）。
//
// 实现单源委托 pkg/timex.AddJitter（2026-11-30 深挖审计收编，pkg#628：
// 与 pkg/httpjson 的逐字双生 + httpx 手写内联三份归一；饱和语义与 span
// 语义逐字保持，随机流换 math/rand/v2——jitter 本身非确定性，无行为契约）。
func addJitter(delay time.Duration, n int64) time.Duration {
	return timex.AddJitter(delay, n)
}

// Poll 按 interval 间隔轮询 cond 直到返回 done 或超过 timeout：cond 返回错误
// 立即中止并透传；超时返回 ErrTimeout（调用方可继续走兜底路径）；ctx 取消
// 透传 ctx.Err()。cond 立即先执行一次（不改语义地覆盖「条件可能已满足」）。
//
// interval <= 0 直接 panic（#292，与同包 Delay<0 的 #136 口径一致——非法
// 间隔必须当场暴露）：Wait 对非正时长立即返回，循环退化成对 cond 的
// 热轮询（实测 interval=0 时 200ms 内调用 cond 约 113 万次）——单核打满直到
// timeout/ctx 取消，cond 带锁/连接池时还放大成资源争用。触发来源是配置计算
// （cfg.Timeout/cfg.MaxRetries 除出 0）与漏赋值零值，正是 panic 要拦的形态。
// 「cond 本身阻塞（服务端 hold）」的立即重拉场景请显式传小正间隔（如 1ms），
// 或改用 poll 包的 IdleDelay（该形态有专门文档）。
func Poll(ctx context.Context, interval, timeout time.Duration, cond func() (bool, error)) error {
	if interval <= 0 {
		panic(fmt.Sprintf("retry: Poll interval 不能 <=0（got %s）——非正间隔让等待立即返回，"+
			"轮询退化成对 cond 的忙轮询（实测 200ms 约 113 万次调用）；"+
			"要立即重拉请显式传小正间隔，服务端 hold 形态用 poll 包（#292）", interval))
	}
	ctx = contextx.OrBackground(ctx)
	deadline := time.Now().Add(timeout)
	for {
		done, err := cond()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if !time.Now().Before(deadline) {
			return ErrTimeout
		}
		if err := Wait(ctx, interval); err != nil {
			return err
		}
	}
}

// Wait 可取消的定时等待：等满 d 返回 nil；ctx 先取消/到期则立即返回 ctx.Err()，
// 并即时停表释放 timer（time.After 的 timer 会挂到 d 到期才释放，无界重试档
// 长跑下每轮遗留一个、且每轮新分配，#272）。
//
// 本包的**仓内**唯一等待原语：Do/DoValue 的退避等待与 Poll 的轮询间隔共用
// 本实现；导出（#362）后 poll/loop/async 各处的同款「NewTimer + Stop +
// select ctx.Done/timer.C」内联 select 也收敛到此，**仓内**等待原语不再有
// 第二份写法。
//
// 跨仓对账锚点（#472）：pkg/timex.SleepContext 是同一份
// 「NewTimer + defer Stop + select{ctx.Done, timer.C}」形态的**逐字双生**
// ——pkg 是零内部依赖底座、不能引 concurrency ⇒ 分层所致的合法双份，不是
// 复制粘贴的破口。两侧**唯一已知差异**是 d<=0 口径：本函数让 timer 即时
// 触发（ctx 已取消时两个分支同时就绪，select 随机 ⇒ 可能返回 ctx.Err()），
// 而 timex.SleepContext 在 d<=0 时直接返回 nil、不查 ctx。**一侧语义变更
// 须两处同步**——这个锚点就是同步的凭据。
// 典型形态：
//
//	if err := retry.Wait(ctx, interval); err != nil {
//	    return // ctx 已取消：停机/退出路径
//	}
//
// d <= 0 时 timer 即时触发，效果为「探测一次 ctx 后立即返回 nil」——需要
// 对非正间隔设护栏的循环（防忙轮询）请在调用侧自管（参照 Poll 对 interval<=0
// 的 panic 口径）。与 time.Sleep 的差异：可被 ctx 取消即时打断，不等满 d。
//
// ctx 为 nil 视为 context.Background()（与 Do/DoValue/Poll 同口径，#595）。
func Wait(ctx context.Context, d time.Duration) error {
	ctx = contextx.OrBackground(ctx)
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
