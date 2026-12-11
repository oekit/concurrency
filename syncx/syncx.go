// Package syncx 并发编排原语（stdlib-only）：在飞闸门（按键分档位 / 全局单一
// 配额，取用分排队与即拒两档）+ 按序扇出收集。
// 收编自消费方手写形态——LLM 按模型名限在飞（429 风暴治理）、「这个进程总共
// 最多 N 个在飞」的手搓信号量，与「按 index 写结果免锁」的并行扇出样板。
package syncx

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/oekit/pkg/contextx"

	"github.com/oekit/concurrency/async"
)

// KeyedGate 按键在飞上限闸门（并发安全；channel 令牌先到先得；键集由调用方
// 保证有界——如按模型名/租户名，键量级恒小不回收）。
//
// 按 key 分档位（"每个模型最多 N 个在飞"）。要的是**单一全局配额**
// （"整个进程总共最多 N 个在飞"）用 Gate——两者语义不同，不要用固定 key 硬凑。
type KeyedGate struct {
	mu    sync.Mutex
	cap   int
	slots map[string]*gateSlot
}

// gateSlot 单键档位：ch 是令牌通道（容量 = 该键的在飞上限）；pending 是
// 「已取到档位、尚未完成取名」的调用方数——Delete 的空闲判定必须把它算进去
// （#471）：否则「取到档位、还没把令牌塞进通道」的窗口里删档位会让那次
// 取名落在一个已脱钩的通道上，同键随后重建新档位 ⇒ 同一键同时放行两个
// 持有者（超发）。
type gateSlot struct {
	ch      chan struct{}
	pending int
}

// NewKeyedGate 构造；cap<=0 = 不限（Acquire 直通零开销）。
func NewKeyedGate(cap int) *KeyedGate {
	return &KeyedGate{cap: cap, slots: map[string]*gateSlot{}}
}

// slot 取（必要时建）某键的档位，并把 pending 加一——调用方须在取名动作
// 结束后经 settle 归还（无论取到没取到）。
func (g *KeyedGate) slot(key string) *gateSlot {
	g.mu.Lock()
	defer g.mu.Unlock()
	s, ok := g.slots[key]
	if !ok {
		s = &gateSlot{ch: make(chan struct{}, g.cap)}
		g.slots[key] = s
	}
	s.pending++
	return s
}

// settle 取名动作结束：pending 减一（档位可能已被 Delete 脱钩——此时减的是
// 已脱钩档位的计数，不影响 map 里任何档位）。
func (g *KeyedGate) settle(s *gateSlot) {
	g.mu.Lock()
	defer g.mu.Unlock()
	s.pending--
}

// Len 返回当前已建立的键档位数（观测口，#471）。
//
// 进程内「每模型/每租户在飞数」这类 KeyedGate 天然掌握的指标由此导出；
// 键下线后也可据此核对档位是否已回收（配合 [KeyedGate.Delete]）。
//
// cap<=0（不限额）时恒返回 0：不限额档位不建槽位（Acquire 直通）。
func (g *KeyedGate) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.slots)
}

// Delete 回收某键的档位（回收口，#471）：该键当前**空闲**（无在途持有者、
// 无在途取名）时删除档位并返回 true；否则返回 false（不删）。
//
// 语义边界：
//
//   - 键不存在 ⇒ 返回 false（没有可删的档位）；
//   - 该键有在途持有者（令牌在通道里）⇒ 返回 false（删了会让持有者归还
//     令牌时落进已脱钩的通道，且同键重建后超发）；
//   - 该键有在途取名（已取到档位、令牌还没进通道）⇒ 返回 false（同上，
//     见 [gateSlot.pending]）；
//   - 删除后同键再次 Acquire 会重建档位（行为与首次使用逐字一致）。
//
// 键集有界性仍由调用方保证（包文档既有免责不变）——Delete 提供的是
// 「键下线后按 key 释放」的显式回收口，不是自动回收。
func (g *KeyedGate) Delete(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	s, ok := g.slots[key]
	if !ok {
		return false
	}
	if len(s.ch) > 0 || s.pending > 0 {
		return false
	}
	delete(g.slots, key)
	return true
}

// Acquire 取一个键下在飞名额；ctx 取消（排队等待中）返回 ctx.Err()。
// 返回的 release 归还名额，幂等可重复调用（atomic CAS 实现，见
// idempotentRelease——与同包 Gate 共用同一实现，#263）。
//
// ctx 为 nil 时按 context.Background() 处理（永不取消），与 Gate 一致。
func (g *KeyedGate) Acquire(ctx context.Context, key string) (func(), error) {
	if g.cap <= 0 {
		return func() {}, nil
	}
	ctx = contextx.OrBackground(ctx)
	s := g.slot(key)
	defer g.settle(s)
	select {
	case s.ch <- struct{}{}:
		return idempotentRelease(func() { <-s.ch }), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TryAcquire 尝试取一个键下在飞名额，**不等待**：该 key 档位已满时**立即**返回
// ok=false（不排队、不占名额）。
//
// 与 Acquire 的区别是**排队 vs 即拒**，两者并存、命名区分（同包 Gate 的同款分档）：
//
//   - Acquire(ctx, key)：该 key 满额时**排队**等名额，等 ctx 取消才返回 ctx.Err()；
//   - TryAcquire(key)：该 key 满额时**立刻拒**，一个名都不占。
//
// 什么时候要即拒：防重入场景的常见形态——同一个 key 正在处理中就**立刻拒绝**
// （回 409/429），而不是排队等它做完。此前消费方只能手搓 map[K]*sync.Mutex +
// TryLock + sync.Once 兜底幂等归还：每仓各写一遍，once 包装又容易漏（漏了就是
// 双重解锁 panic）。KeyedGate.Acquire 是排队语义，套不上——要「忙即拒」就得上
// 调用方自己再套一层 goroutine + select，绕开了原语的语义。
//
// ok=false 只有一个含义：**该 key 档位已满**（非阻塞取名额没有别的失败原因），
// 调用方可据此返回 409 / 429，而不是泛化成 500。
//
// 返回的 release 归还名额，幂等可重复调用（与 Acquire 一致，atomic CAS 实现）。
// cap<=0（不限）时恒返回 ok=true——不限额的闸门没有「满」这回事。
//
// 用法:
//
//	release, ok := gate.TryAcquire("account:42:sync")
//	if !ok {
//	    return errBusy // 409 / 429
//	}
//	defer release()
func (g *KeyedGate) TryAcquire(key string) (func(), bool) {
	if g.cap <= 0 {
		return func() {}, true
	}
	s := g.slot(key)
	defer g.settle(s)
	select {
	case s.ch <- struct{}{}:
		return idempotentRelease(func() { <-s.ch }), true
	default:
		return nil, false
	}
}

// runSlot 执行单个槽位并把结果/错误写进 slots[i]（#263 三个 FanIn 变体共用的
// 逐槽骨架）：fn 正常返回 → Val/Err 如实记录；fn panic → 该槽 Err 收编为
// *async.PanicError（构造经 org 单源 pkg errors.Recovered），并经
// async.ReportPanic 上报——该槽 Val 保持零值，其余槽位与收口不受影响。
func runSlot[T any](slots []Slot[T], i int, fn func() (T, error)) {
	defer func() {
		if r := recover(); r != nil {
			slots[i].Err = async.NewPanicError(r)
			async.ReportPanic(r)
		}
	}()
	v, err := fn()
	slots[i].Val, slots[i].Err = v, err
}

// FanIn 并行执行 fn(0..n-1)，各 goroutine 只写自己的 results[i] 槽位（免锁），
// 全部完成后按 index 序返回。fn 经 async.GoSafe 收编（AGENTS.md「禁裸 go func」，
// v0.2.1 前为裸 go、fn panic 会打死宿主进程）：单个 fn panic 被恢复并走全局
// panic handler 落日志，该槽位保持零值、其余槽位与收口不受影响——消费方按
// 「空槽降级」处理（零值歧义由调用方区分）。n<=0 返回空切片。
func FanIn[T any](n int, fn func(i int) T) []T {
	if n <= 0 {
		return nil
	}
	results := make([]T, n)
	var wg sync.WaitGroup
	for i := range n {
		// sync.WaitGroup.Go（go 1.25+，本仓地板 1.26）：Add/Done 配对由
		// stdlib 接管；panic 收编边界保持 async.RunSafe（AGENTS.md 禁裸
		// go func——wg.Go 自身不 recover）
		wg.Go(func() {
			async.RunSafe(func() { results[i] = fn(i) })
		})
	}
	wg.Wait()
	return results
}

// Slot 是 FanInErr 的逐槽结果：Val/Err 为 fn 的正常返回；fn panic 时
// Err 承载 *async.PanicError（errors.As 可辨、携带栈，#12）且 Val 为零值。
// （历史兼容字段 Panicked 已于 v0.36.0 删除——panic payload 改由
// errors.As(&async.PanicError) 从 Err 读取。）
type Slot[T any] struct {
	Val T
	// Err 正常错误，或 panic 收编的 *async.PanicError。
	Err error
}

// FanInErr 逐槽错误变体：并行执行 fn(0..n-1)（fn 可返回 error），全部完成后
// 按 index 序返回逐槽结果。fn 正常返回 → Val/Err 如实记录；fn panic → 该槽
// Err=*async.PanicError（v0.7.0 起统一收编，errors.As 可辨、携带栈；Panicked
// 同写原始 payload，已 Deprecated）、Val 零值，并经 ReportPanic 上报——不再
// 静默（FanIn 契约保留不动，供无 error 形态的轻量路径）。n<=0 返回空切片。
func FanInErr[T any](n int, fn func(i int) (T, error)) []Slot[T] {
	if n <= 0 {
		return nil
	}
	slots := make([]Slot[T], n)
	var wg sync.WaitGroup
	for i := range n {
		// sync.WaitGroup.Go（go 1.25+）：Add/Done 配对由 stdlib 接管；
		// runSlot 是 recover 边界（fn panic 收编进槽并上报）
		wg.Go(func() {
			runSlot(slots, i, func() (T, error) { return fn(i) })
		})
	}
	wg.Wait()
	return slots
}

// FanInLimit 是 FanInErr 的受限并发变体（#23）：n 槽结果语义不变，内部固定
// w = min(limit, n) 个 worker 经原子计数器拉取 index 执行——goroutine O(w)，
// 供「n 可达数十以上、fn 是有成本 IO（DB/远端查询）」的 fan-out 限并发，
// 防下游过载（收编消费方手写的 channel 信号量样板）。其余语义与 FanInErr
// 一致：按 index 序返回逐槽结果、panic 进该槽 Err（*async.PanicError）并
// ReportPanic 上报。limit<=0 = 不设上限（等价 FanInErr 行为）。
func FanInLimit[T any](n, limit int, fn func(i int) (T, error)) []Slot[T] {
	if n <= 0 {
		return nil
	}
	if limit <= 0 || limit > n {
		limit = n
	}
	slots := make([]Slot[T], n)
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)
	for range limit {
		// sync.WaitGroup.Go（go 1.25+）：Add/Done 配对由 stdlib 接管；
		// runSlot 是 recover 边界（fn panic 收编进槽并上报）
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				runSlot(slots, i, func() (T, error) { return fn(i) })
			}
		})
	}
	wg.Wait()
	return slots
}

// FanInLimitCtx 是 FanInLimit 的 ctx 感知变体（#27）：fn 携带 ctx 供单项内部
// 使用；引擎级取消语义——worker 每轮拉取 index 前先查 ctx.Err()（worker 内
// 缓存，取消后零额外锁开销），命中即不再启动新工作（fn 一次都不调），当前及
// 剩余槽一次遍历快速排空为该错误（context.Canceled）；已在飞 item 跑完、结果
// 照常落槽。其余语义与 FanInLimit 一致（panic 进槽并上报、limit<=0 = 不设上限、
// n<=0 = nil；ctx 为 nil 时按 context.Background() 处理）。
func FanInLimitCtx[T any](ctx context.Context, n, limit int, fn func(ctx context.Context, i int) (T, error)) []Slot[T] {
	ctx = contextx.OrBackground(ctx)
	if n <= 0 {
		return nil
	}
	if limit <= 0 || limit > n {
		limit = n
	}
	slots := make([]Slot[T], n)
	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)
	for range limit {
		// sync.WaitGroup.Go（go 1.25+）：Add/Done 配对由 stdlib 接管；
		// runSlot 是 recover 边界（fn panic 收编进槽并上报）
		wg.Go(func() {
			var cancelErr error // worker 内缓存：取消后一次锁调用，排空零额外开销
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if cancelErr == nil {
					cancelErr = ctx.Err()
				}
				if cancelErr != nil {
					// 引擎级 fail-fast：不再启动新工作，剩余槽快速排空
					slots[i].Err = cancelErr
					continue
				}
				runSlot(slots, i, func() (T, error) { return fn(ctx, i) })
			}
		})
	}
	wg.Wait()
	return slots
}
