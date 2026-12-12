package drain

import (
	"context"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/errors"
)

// log 排水留痕。Delegating 懒解析：宿主 SetDefault 之前也能用，之后自动跟随。
var log = logx.Delegating("oekit-drain")

// ErrDeadline 排水预算耗尽的强制取消原因（宿主按此与普通停机区分留痕来源）。
var ErrDeadline = errors.New("停机排水超时，轮次强制中断")

// DefaultTimeout 缺省排水预算：覆盖绝大多数轮内余量。
//
// 部署侧的宽限期（docker stop --grace-period / k8s terminationGracePeriodSeconds）
// **须 ≥ 本值 + 启动对账余量**，否则外层 SIGKILL 会先于本包收刀，排水形同虚设。
const DefaultTimeout = 60 * time.Second

// DrainBudget 排水预算。
//
// 它是**命名类型**而不是 time.Duration 别名，这是刻意的编译期护栏：
// `context.WithTimeout(ctx, drain.Budget(x))` 因此是编译错误，而不是运行期
// 得到一个立即过期的 ctx——收尾协程秒退、一句错都不报，症状是「优雅停机
// 静默变硬切」。收尾预算一律走 ShutdownBudget（它返回普通 time.Duration）。
//
// 本类型只在 Budget / Drain / DrainSession / DetachCtx 之间流动。需要当普通
// 时长用时显式写 `time.Duration(b)`——那个转换就是一次「我知道自己在做什么」。
type DrainBudget time.Duration

// Budget 解析排水预算（0=缺省）。日志与部署口径共用此函数，避免两处各写一遍。
//
// **负值原样透传，且这是刻意的**：<0 是本包 Drain / DrainSession / DetachCtx 的
// 「整体关闭排水」配置语义。本函数**不得**把负值归一——那会把「关闭排水」
// 静默翻成「排水 60 秒」，方向由「少做」变成「多做」且配置意图被吞掉（issue #24）。
//
// **返回值不能喂给 context.WithTimeout**：一是语义不对（负值得到立即过期的 ctx），
// 二是类型不对（DrainBudget 不是 time.Duration，编译期即拒）。收尾预算一律走
// ShutdownBudget。
//
// 两个方向由 drain_test.go 的 TestBudget、TestShutdownBudget 与
// TestBudgetAndShutdownBudgetAreNotInterchangeable 钉住，
// 后者的注释写明如何反向验证（把 d == 0 改成 d <= 0 必红）。
func Budget(d time.Duration) DrainBudget {
	if d == 0 {
		return DrainBudget(DefaultTimeout)
	}
	return DrainBudget(d)
}

// ShutdownBudget 解析**停机收尾预算**（0=缺省；负值同 0=缺省）。
//
// 与 Budget 的分工：宿主的「关闭排水」配置语义普遍用负值表达（排水关闭
// ≠ 停机路径不要收尾余量），把这种配置值直接喂给 context.WithTimeout 会
// 得到一个立即过期的 ctx——优雅停机静默变硬切。停机收尾场景（给
// WithTimeout / 自定义硬上限用的预算）一律走本函数：d <= 0 都归
// DefaultTimeout。要不要做轮排水（Budget 的负值语义）仍由 Drain 自己判。
func ShutdownBudget(d time.Duration) time.Duration {
	if d <= 0 {
		return DefaultTimeout
	}
	return d
}

// Turns 在途轮次的最小能力面：计数 + 批量取消。
//
// 实现须**快照后逐个调用**，不得持锁调取消回调——取消会触发收尾路径，
// 持锁重入即死锁。
type Turns interface {
	// Active 在途轮数。
	Active() int
	// CancelAll 强制取消全部在途轮（cause 传 ErrDeadline）。
	CancelAll(cause error)
}

// Drain 等在途轮自然收敛；ctx 预算耗尽（或关停链二次取消）时强制收刀。
//
// budget < 0 = 整体关闭（轮 ctx 未脱钩，天然随根 ctx 取消，本函数无操作）。
// 留痕经 logx 出往宿主后端；本函数无返回值——排水失败不阻断关停链。
//
// 期限由 ctx 承载、不由 budget 承载：budget 进留痕并决定部署侧宽限口径
// （见 DefaultTimeout），超时判定看 ctx。ctx 没有期限时按 budget 自建兜底
// 期限（issue #206）——「调用方忘了 WithTimeout」曾让 Drain 永不返回，
// 停机链卡死到外层 SIGKILL，比不排水更坏。
func Drain(ctx context.Context, t Turns, budget DrainBudget) {
	if budget < 0 {
		return // 脱钩关闭态：无排水语义（存量行为）
	}
	awaitConverged(ctx,
		convergeTarget{active: t.Active, cancel: t.CancelAll},
		msgGlobal, budget)
}

// DetachCtx 轮 ctx 与根 ctx 取消脱钩：取消与值保留，取消传播切断；
// **入参 Deadline 不保留**（context.WithoutCancel 契约：返回 no Deadline），
// 需要超时请在脱钩后用 context.WithTimeout 重建。budget < 0 时原样返回
// （未脱钩=存量语义，此时入参 Deadline 当然还在）。
//
// 脱钩后**必须**仍有一条取消通路兜底（脱钩后重建的轮内超时 / Drain 的
// 强制收刀），否则轮会真的泄漏——这是本包唯一危险的使用前提。
func DetachCtx(ctx context.Context, budget DrainBudget) context.Context {
	if budget < 0 {
		return ctx
	}
	return context.WithoutCancel(ctx)
}
