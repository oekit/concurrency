package ratelimit

import (
	"sync"
	"time"
)

// Realert 是「首报 + 窗口重报 + per-key 累计计数」的键控告警节流原语（#458）。
//
// # 与 Throttle 的分工（勿混）
//
// Throttle 服务**幂等副作用**的写合并（first-then-suppress）：同 key 窗口内
// 只需生效一次，后续静默抑制——fn 失败还要撤销放行戳（写失败等于没写）。
//
// Realert 服务**可观测失败**的上报节流（first-then-re-alert）：同一 key 的
// 连续失败——首次立刻上报；此后每窗口重报一次（失败还在持续，不能静音）；
// 被抑制的事件**按 key 累计计数**，让消费方知道「不是偶发一次」。上报是
// 尽力而为：Alert 只做判定与记账，**不执行回调**（回调在调用方手里，失败
// 不重试也不撤销——观测出口自己坏了不该反噬业务路径）。
//
// 典型场景：
//
//   - 后台循环里被吞掉的失败（List 失败当作无任务、收场失败裸 return）：
//     不节流 ⇒ 每拍一条噪音；全静音 ⇒ 故障完全不可诊断。Realert 给出
//     「首报 + 30s 重报 + 连续 N 次」的观测口径。
//   - 告警降噪：同一目标的持续告警首报 + 周期性重提醒，成功后 Forget 清零。
//
// # 语义
//
//   - Alert(key)：key 的首次事件返回 (1, true)；窗口内的后续事件返回
//     (count, false)——count 是**自上次放行以来**的累计事件数（含本次）；
//     窗口到期后的下一个事件再放行（count 继续累加，不归零）。
//   - 窗口以**上次放行时刻**为锚点（固定窗口）。时钟可注入
//     （WithRealertClock），假时钟下可确定性断言。
//   - window <= 0 ⇒ 不节流（每次事件都放行），便于「配置关掉节流」。
//   - Forget(key)：成功一次即清零（计数与放行戳一并删除），下次失败重新首报。
//   - 有界：WithRealertMaxEntries 设条目上限（缺省 0 = 不设上限）；超限淘汰
//     上次放行**最旧**的条目（长跑进程护栏；成功即 Forget 的正常路径下
//     条目数 ≈ 当前在失败的目标数）。
//   - 并发安全：内部互斥锁，无回调执行，Alert 恒快速返回。
type Realert[K comparable] struct {
	window time.Duration
	now    func() time.Time
	max    int

	mu     sync.Mutex
	states map[K]*realertState
}

// realertState 一个 key 的连续事件计数与上次放行时刻。
type realertState struct {
	count    int
	reported time.Time
}

// RealertOption 配置 Realert。
type RealertOption func(*realertConfig)

type realertConfig struct {
	now func() time.Time
	max int
}

// WithRealertClock 注入时钟（缺省 time.Now）。测试用假时钟可确定性断言窗口边界。
func WithRealertClock(now func() time.Time) RealertOption {
	return func(c *realertConfig) {
		if now != nil {
			c.now = now
		}
	}
}

// WithRealertMaxEntries 设 key 条目上限（缺省 0 = 不设上限）。
//
// 超限时淘汰上次放行**最旧**的一条（在失败目标通常有热度局部性，最旧的
// 放行戳最可能已被 Forget 或不再被关心）。淘汰是 fail-open 的：被淘汰的
// key 下一次事件重新首报，最坏结果只是多报一次，不会丢后续事件。
func WithRealertMaxEntries(n int) RealertOption {
	return func(c *realertConfig) {
		if n > 0 {
			c.max = n
		}
	}
}

// NewRealert 构造键控告警节流器。window 是重报窗口，window <= 0 表示不节流。
func NewRealert[K comparable](window time.Duration, opts ...RealertOption) *Realert[K] {
	cfg := realertConfig{now: time.Now}
	for _, fn := range opts {
		if fn != nil {
			fn(&cfg)
		}
	}
	return &Realert[K]{
		window: window,
		now:    cfg.now,
		max:    cfg.max,
		states: make(map[K]*realertState),
	}
}

// Alert 记一次事件：返回 (count, ran)。
//
// count 是自上次放行以来的累计事件数（含本次）；ran=true 表示本次应上报
// （首报或窗口到期重报）。ran=false 时调用方什么都不做即可——事件已并入
// 记账，下次放行时 count 会带上它。
func (r *Realert[K]) Alert(key K) (count int, ran bool) {
	stamp := r.now()
	r.mu.Lock()
	st := r.states[key]
	if st == nil {
		if r.max > 0 && len(r.states) >= r.max {
			r.evictLocked()
		}
		st = &realertState{}
		r.states[key] = st
	}
	st.count++
	count = st.count // 锁内快照：解锁后不再读共享 state（并发 Alert 会继续自增）
	due := r.window <= 0 || count == 1 || stamp.Sub(st.reported) >= r.window
	if due {
		st.reported = stamp
	}
	r.mu.Unlock()
	return count, due
}

// Forget 清掉某个 key 的记账（成功一次即清：计数与放行戳一并删除），
// 该 key 的下一次事件重新首报。
func (r *Realert[K]) Forget(key K) {
	r.mu.Lock()
	delete(r.states, key)
	r.mu.Unlock()
}

// Count 返回某 key 自上次放行以来的累计事件数（无在记状态返回 0）。
// 只读，不放行、不改窗口。
func (r *Realert[K]) Count(key K) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st, ok := r.states[key]; ok {
		return st.count
	}
	return 0
}

// Len 返回当前记账的 key 条数。
func (r *Realert[K]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.states)
}

// evictLocked 维护条目上限（调用方已持锁）：淘汰上次放行最旧的一条。
func (r *Realert[K]) evictLocked() {
	var oldestKey K
	var oldestAt time.Time
	first := true
	for k, st := range r.states {
		if first || st.reported.Before(oldestAt) {
			oldestKey, oldestAt, first = k, st.reported, false
		}
	}
	if !first {
		delete(r.states, oldestKey)
	}
}
