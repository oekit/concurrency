package gopool

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/pkg/contextx"

	"github.com/oekit/concurrency/async"
)

// PanicHandler panic 恢复处理函数：ctx 为提交任务时的上下文（可能为
// context.Background），r 为 recover 值，stack 为调用栈。
type PanicHandler func(ctx context.Context, r any, stack []byte)

// OverflowPolicy 队列满（溢出）处置策略（#520）。零值 OverflowBypass = 既有
// 行为，不做本能力的池不改任何行为。
type OverflowPolicy int

const (
	// OverflowBypass 缺省策略 = 既有行为：队列满时回退为一次性 goroutine
	// 直跑，任务不丢、调用方不阻塞。持续过载下池保护被架空（goroutine 无
	// 上界）——该事实现在经 Pool.Overflows 计数可观测（此前零信号）。
	OverflowBypass OverflowPolicy = iota
	// OverflowReject 队列满时拒绝提交：任务不执行，CtxGo/Go 返回
	// ErrQueueFull，调用方自行降级（与 breaker/shedding 组合，或转同步执行）。
	OverflowReject
	// OverflowCallback 队列满时调用 OnOverflow(ctx, f)（提交方 goroutine 内
	// 同步执行），处置权在回调——直跑、丢弃、转持久化队列都由它定；池不执行
	// 该任务。提交口仍返回 ErrQueueFull（「未入池」的事实口径）。回调自身
	// panic 原样上抛（回调是调用方自己的代码，跑在提交方 goroutine 上）。
	OverflowCallback
)

// ErrQueueFull 是 OverflowReject/OverflowCallback 策略下队列满时提交口返回
// 的哨兵，判定一律用 errors.Is。
var ErrQueueFull = errors.New("gopool: task queue full")

// ErrPoolClosed 是池已关闭后提交返回的哨兵（判定一律用 errors.Is）：
// Close 之后不再接受新任务（不再旁路执行——旁路会绕过排空等待与溢出策略）。
var ErrPoolClosed = errors.New("gopool: pool closed")

// ErrNilTask 是向池提交 nil 任务（f == nil）时返回的哨兵（判定一律用
// errors.Is）。nil 任务不是合法任务，提交口 fail-closed 拒绝、不执行也不
// 计入排空等待；历史实现把它与内部 ticker 唤醒信号混用（f == nil），
// worker/drain 跳过时漏掉 wg.Done，导致 Close 永久挂死。
var ErrNilTask = errors.New("gopool: nil task")

// PoolOption 池参数。零值字段取对应默认值。
type PoolOption struct {
	// MaxIdleWorkers 常驻 worker 上限；超出部分即用即走（取完存量任务立即退出）。
	// <=0 取默认 1000。
	MaxIdleWorkers int
	// WorkerMaxAge worker 空闲老化时长，超龄退出。<=0 取默认 time.Minute。
	WorkerMaxAge time.Duration
	// TaskChanBuffer 任务队列长度；队列满时按 OverflowPolicy 处置（缺省
	// 回退为直接 `go` 执行）。<=0 取默认 1000。
	TaskChanBuffer int
	// OverflowPolicy 队列满处置策略（#520）。零值 OverflowBypass = 既有
	// 行为；显式选 OverflowCallback 时必须同时给 OnOverflow，否则构造期
	// panic。多个 opt 按序叠加时零值策略不覆盖前者（与本结构体其余字段的
	// 「非零才覆盖」合并口径一致）。
	OverflowPolicy OverflowPolicy
	// OnOverflow 是 OverflowCallback 策略的溢出回调：队列满时在提交方
	// goroutine 内同步调用，收到 (ctx, f) 后自行处置（回调不跑任务除非它
	// 自己执行 f）。仅在 OverflowPolicy == OverflowCallback 时被调用。
	OnOverflow func(ctx context.Context, f func())
}

// DefaultPoolOption 返回带默认值的 PoolOption。
func DefaultPoolOption() PoolOption {
	return PoolOption{
		MaxIdleWorkers: 1000,
		WorkerMaxAge:   time.Minute,
		TaskChanBuffer: 1000,
	}
}

type task struct {
	ctx  context.Context
	f    func()
	wake bool // 内部 ticker 唤醒信号（no-op，不计入 WaitGroup）；不再复用 f == nil 表达
}

// Pool goroutine 池。零值不可用，经 NewPool 构造；Pool 并发安全。
type Pool struct {
	name string
	opt  PoolOption

	tasks   chan task
	workers atomic.Int32
	// clock 共享时钟（unix 毫秒；0 表示 ticker 未运行）：worker 借它做老化
	// 检查，避免每个 worker 挂独立 timer
	clock  atomic.Int64
	maxage int64 // 毫秒

	panicHandler atomic.Pointer[PanicHandler]

	// overflows 累计队列满事件（#520，任何策略都计数）：bypass 缺省下这是
	// 「池保护被架空」的唯一信号（goroutine 直跑无上界），非零可告警。
	overflows atomic.Int64

	wg        sync.WaitGroup // 在池路径提交的任务计数（Close 排空用）
	closed    atomic.Bool
	closeCh   chan struct{}
	closeOnce sync.Once
	// submitMu 串行化「检查 closed + wg.Add(1)」与 Close 的「置 closed」。
	//
	// WaitGroup 的规则：计数器为 0 时的 Add 必须发生在 Wait 之前，否则运行时
	// panic（"sync: WaitGroup misuse: Add called concurrently with Wait"）。
	// 单靠 closed 标志挡不住——提交方读到 closed==false 与 Close 进入 Wait
	// 之间仍有窗口 ⇒ 提交方在 Wait 期间 Add ⇒ panic（实测：并发提交 + Close
	// 偶发崩在提交方 goroutine 上）。
	//
	// Close 持锁**只到置位为止**，wg.Wait() 在锁外：否则「任务里再提交任务」
	// 会与 Close 互等（提交要锁、Close 等任务完成、任务等提交）⇒ 死锁。
	submitMu sync.Mutex
}

// NewPool 创建名为 name 的池；opts 为空或字段零值时取默认值。
// 多个 opt 按序叠加（后者的非零字段覆盖前者），此前只读 opts[0]
// 静默丢弃其余——调用方传了配置却不生效是最恶的缺省（#399）。
//
// 构造期非法值 fail-fast（本仓纪律：无 error 通道的构造器 panic）：
// OverflowCallback 未配 OnOverflow、或未知 OverflowPolicy 值即 panic。
func NewPool(name string, opts ...PoolOption) *Pool {
	opt := DefaultPoolOption()
	for _, o := range opts {
		if o.MaxIdleWorkers > 0 {
			opt.MaxIdleWorkers = o.MaxIdleWorkers
		}
		if o.WorkerMaxAge > 0 {
			opt.WorkerMaxAge = o.WorkerMaxAge
		}
		if o.TaskChanBuffer > 0 {
			opt.TaskChanBuffer = o.TaskChanBuffer
		}
		if o.OverflowPolicy != OverflowBypass {
			opt.OverflowPolicy = o.OverflowPolicy
		}
		if o.OnOverflow != nil {
			opt.OnOverflow = o.OnOverflow
		}
	}
	switch opt.OverflowPolicy {
	case OverflowBypass, OverflowReject:
	case OverflowCallback:
		if opt.OnOverflow == nil {
			panic("gopool: OverflowCallback policy requires OnOverflow")
		}
	default:
		panic(fmt.Sprintf("gopool: unknown OverflowPolicy %d", int(opt.OverflowPolicy)))
	}
	p := &Pool{
		name:    name,
		opt:     opt,
		tasks:   make(chan task, opt.TaskChanBuffer),
		maxage:  opt.WorkerMaxAge.Milliseconds(),
		closeCh: make(chan struct{}),
	}
	// panicHandler 保持 nil（不预存缺省处理器）：recoverRun 的 async 全局
	// 回退分支才真实可达（#338/#542）——async.SetPanicHandler 注入的处理器
	// 对任何未显式 SetPanicHandler 的池（含本构造的池与包级默认池）生效。
	return p
}

// Go 在池中后台执行 f。队列满时按池的 OverflowPolicy 处置：缺省 bypass
// （回退直跑，恒返回 nil）；reject/callback 策略返回 ErrQueueFull。
// f 为 nil 返回 ErrNilTask（不执行、不计入排空等待）。
func (p *Pool) Go(f func()) error {
	return p.CtxGo(context.Background(), f)
}

// CtxGo 在池中后台执行 f；panic 时把 ctx 传给 PanicHandler。
// 队列满时按池的 OverflowPolicy 处置（#520）：
//
//   - OverflowBypass（缺省 = 既有行为）：回退为一次性 goroutine 直跑
//     （任务不丢、依然 recover），返回 nil；
//   - OverflowReject：拒绝执行，返回 ErrQueueFull（调用方自行降级）；
//   - OverflowCallback：调用 OnOverflow(ctx, f) 后返回 ErrQueueFull。
//
// 无论何种策略，队列满事件都计入 Pool.Overflows。Close 后提交返回
// ErrPoolClosed（fail-closed：不再旁路执行，不绕过排空等待与溢出策略）。
//
// f == nil 返回 ErrNilTask（不执行、不占 wg 计数）；nil ctx 按 Background
// 归一（pkg/contextx.OrBackground 全仓口径，panic 处理器与 OnOverflow 都
// 会拿到非 nil ctx）。
//
// wg 计数先于入队，保证 Close 的排空等待不漏任务；拒绝/回调路径立即归减，
// 不留悬挂计数。
func (p *Pool) CtxGo(ctx context.Context, f func()) error {
	ctx = contextx.OrBackground(ctx)
	if f == nil {
		return ErrNilTask
	}
	// 「检查 closed + wg.Add(1)」必须在 submitMu 内：Close 在同一把锁内置位
	// closed，于是「Add 发生在 Wait 之前」恒成立（WaitGroup 的硬要求）。
	p.submitMu.Lock()
	if p.closed.Load() {
		p.submitMu.Unlock()
		// Close 后不再接受新任务：fail-closed 返回哨兵，不旁路执行。
		return ErrPoolClosed
	}
	p.wg.Add(1)
	p.submitMu.Unlock()
	select {
	case p.tasks <- task{ctx: ctx, f: f}:
	default:
		p.overflows.Add(1)
		switch p.opt.OverflowPolicy {
		case OverflowReject:
			// 拒绝：任务不执行，立即归减 wg（不留悬挂计数拖 Close 排空）
			p.wg.Done()
			return ErrQueueFull
		case OverflowCallback:
			p.wg.Done()
			p.opt.OnOverflow(ctx, f)
			return ErrQueueFull
		default:
			// 队列满：回退为一次性 goroutine 直跑（任务不丢）。任务 panic 由
			// runTask→recoverRun 收敛，与池内 worker 同一保护路径。
			go p.runTask(ctx, f)
			return nil
		}
	}
	// len==0 说明入队即被空闲 worker 取走；非空说明全部 worker 忙，扩容
	if len(p.tasks) == 0 {
		return nil
	}
	// 裸起（未走本包 goSafe）：worker 循环内的用户任务 panic 已由 recoverRun
	// 收敛；但循环体自身代码若 panic（内部 bug 场景），该 worker goroutine
	// 会静默退出、池有效并发减一且无告警——给循环体引入可 panic 路径前，
	// 应先改为 goSafe 启动。
	go p.runWorker()
	return nil
}

// Overflows 返回队列满事件的累计次数（#520）：任何 OverflowPolicy 都计数
// ——bypass 缺省下 goroutine 直跑无上界，这是「池保护被架空」的唯一可见
// 信号，非零可告警。进程内累计口径（只增不减、无重置）。
func (p *Pool) Overflows() int64 { return p.overflows.Load() }

// SetPanicHandler 设置池级 panic 处理器；nil 清除显式设置、恢复跟随 async
// 全局（async.SetPanicHandler 注入的处理器，缺省标准库 log）——与
// async.SetPanicHandler(nil) 的「恢复默认」同口径（#165/#542）。
// 未显式设置过的池（NewPool 新建池与包级默认池）的回退路径见 recoverRun。
func (p *Pool) SetPanicHandler(h PanicHandler) {
	if h == nil {
		p.panicHandler.Store(nil)
		return
	}
	p.panicHandler.Store(&h)
}

// CurrentWorkers 返回当前存活 worker 数。
func (p *Pool) CurrentWorkers() int { return int(p.workers.Load()) }

// Closed 返回池是否已关闭。
func (p *Pool) Closed() bool { return p.closed.Load() }

// Close 优雅排空：置关闭标记（此后提交走旁路）、唤醒全部 worker，
// 并等待所有已提交任务执行完成；ctx 到期返回其错误。
// 调用方应先停止提交再 Close；Close 可重复调用。
func (p *Pool) Close(ctx context.Context) error {
	// 口径单源：pkg/contextx.OrBackground（nil = Background，即「无限等排空」）。
	ctx = contextx.OrBackground(ctx)
	// 置位在 submitMu 内：与 CtxGo 的「检查 + Add」互斥 ⇒ 不会有 Add 发生在
	// 随后的 wg.Wait() 期间（否则运行时 panic：WaitGroup misuse）。
	// wg.Wait() 必须在锁外：任务里再提交任务时要拿这把锁。
	p.submitMu.Lock()
	p.closed.Store(true)
	p.submitMu.Unlock()
	p.closeOnce.Do(func() { close(p.closeCh) })
	done := make(chan struct{})
	goSafe(func() {
		p.wg.Wait()
		close(done)
	})
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runTask 执行单任务并归减任务计数。
func (p *Pool) runTask(ctx context.Context, f func()) {
	defer p.wg.Done()
	p.recoverRun(ctx, f)
}

// recoverRun 执行 f 并 recover panic。
func (p *Pool) recoverRun(ctx context.Context, f func()) {
	defer func() {
		if r := recover(); r != nil {
			h := p.panicHandler.Load()
			if h == nil {
				// #338：池级处理器未显式设置 ⇒ 回退 async 全局（async godoc
				// 的注入覆盖默认池，不再各说各话）；显式 SetPanicHandler 过
				// 的池保持自有行为。
				gh := PanicHandler(async.GlobalPanicHandler())
				h = &gh
			}
			// 处理器自身 panic 就地收编：此处已在 recover 闭包内，
			// 再 panic 不会被同一个 defer 恢复，会直接打死进程
			defer func() {
				if rr := recover(); rr != nil {
					log.Printf("[gopool:%s] panic handler itself panicked: %v", p.name, rr)
				}
			}()
			(*h)(ctx, r, debug.Stack())
		}
	}()
	f()
}

// runWorker worker 主循环：超出常驻额度的 worker 取完存量任务即退；
// 常驻 worker 借共享时钟做老化检查，超龄（存量清空后）或池关闭（存量清空后）
// 退出——三条退出路径（close/临时 worker/老化）对队列存量的保证对称。
func (p *Pool) runWorker() {
	id := p.workers.Add(1)
	defer p.workers.Add(-1)

	if id > int32(p.opt.MaxIdleWorkers) {
		// 临时 worker：清空队列后直接退出，不等待
		p.drainTasks()
		return
	}

	createdAt := time.Now().UnixMilli()
	for {
		select {
		case t := <-p.tasks:
			if !t.wake {
				p.runTask(t.ctx, t.f)
			}
			// wake 是 ticker 唤醒信号：不执行任务，但要落到下面的查龄逻辑
		case <-p.closeCh:
			// 关闭后队列可能仍有存量：清完再退，保证 Close 排空可达
			p.drainTasks()
			return
		}
		now := p.clock.Load()
		if now == 0 {
			// ticker 未运行：CAS 抢占启动，输家拿本地时间兜底查龄
			now = time.Now().UnixMilli()
			if p.clock.CompareAndSwap(0, now) {
				goSafe(p.runTicker)
			}
		}
		if now-createdAt > p.maxage {
			// 老化退出与 close/临时 worker 两条退出路径对称（#163）：退出前清空
			// 队列存量。最后一个常驻 worker 查龄退出时队列可能还有积压——若直接
			// 返回且此后长期无新提交（CtxGo 的 len!=0 → spawn 不再发生），积压将
			// 无限期滞留、无人消费；drainTasks 本身非阻塞扫描，退出不会被新任务
			// 永久拖住。
			p.drainTasks()
			return
		}
	}
}

// drainTasks 清空队列存量任务（Close 排空路径与临时 worker 退出路径共用）。
func (p *Pool) drainTasks() {
	for {
		select {
		case t := <-p.tasks:
			if t.wake {
				continue
			}
			p.runTask(t.ctx, t.f)
		default:
			return
		}
	}
}

func (p *Pool) runTicker() {
	// 退出即清零，下次有活跃 worker 时重新拉起
	defer p.clock.Store(0)

	// 每 WorkerMaxAge/100 唤醒一次 worker 查龄；下限 1ms 防极端值空转
	d := time.Duration(p.maxage) * time.Millisecond / 100
	if d < time.Millisecond {
		d = time.Millisecond
	}
	tk := time.NewTicker(d)
	defer tk.Stop()

	for now := range tk.C {
		if p.CurrentWorkers() == 0 {
			return
		}
		p.clock.Store(now.UnixMilli())
		select {
		case p.tasks <- task{wake: true}:
		default:
			// 队列满时丢弃唤醒信号：worker 处理完真实任务后照样查龄
		}
	}
}

// goSafe 池内部 goroutine 兜底 recover（内部代码不回调用户逻辑，纯保险）。
func goSafe(fn func()) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Printf("[gopool] internal goroutine panic: %v\n%s", r, debug.Stack())
			}
		}()
		fn()
	}()
}

// ---- 包级默认池 ----

var defaultPool = NewPool("default")

// Go 在默认池中后台执行 f。溢出处置见 Pool.Go（缺省 bypass 恒 nil）。
func Go(f func()) error { return defaultPool.Go(f) }

// CtxGo 在默认池中后台执行 f。溢出处置见 Pool.CtxGo（缺省 bypass 恒 nil）。
func CtxGo(ctx context.Context, f func()) error { return defaultPool.CtxGo(ctx, f) }

// SetPanicHandler 设置默认池的 panic 处理器；nil 清除显式设置（跟随 async 全局）。
func SetPanicHandler(h PanicHandler) { defaultPool.SetPanicHandler(h) }

// CurrentWorkers 返回默认池当前存活 worker 数。
func CurrentWorkers() int { return defaultPool.CurrentWorkers() }
