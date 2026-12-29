package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/async"
)

// KeyedLimiterOf 是按 key 隔离的限流器管理器（key 类型可定制）。
// 每个 key 维护独立的限流器实例，支持空闲回收、容量护栏、速率热更。
//
// 「键控 map + TTL 回收 + 容量护栏 + Close(done)」骨架经 #363 收编进
// keyedTTLRegistry（reg 字段）——清扫循环 / 表满 sweep-on-pressure / Close
// 幂等单源，本类型只保留限流语义（factory、速率元数据、Retry-After、
// 回收观测面）。
type KeyedLimiterOf[K comparable] struct {
	reg         *keyedTTLRegistry[K, *limiterEntry]
	closeOnce   sync.Once // Close 防重入（仓规「Close + sync.Once」守卫落在组件自身方法体）
	factory     func(K) Limiter
	retryAfter  time.Duration // 容量护栏拒绝时建议的 Retry-After
	evictFn     func(key K, idle time.Duration)
	now         func() time.Time // 时钟别名（与 reg.now 同一函数值，构造期固化；WithClock/#361）
	overCapHits atomic.Int64
	evictions   atomic.Int64
	// installSeq 是全局安装序号（#449）：每次安装条目 +1，供「库内条目是否
	// 比本地桶新」的判定使用（见 limiterEntry.installSeq）。
	installSeq atomic.Uint64
}

// KeyedLimiter 是 string key 的别名，兼容既有调用方。
type KeyedLimiter = KeyedLimiterOf[string]

// defaultTTL 是未提供或非法 ttl 时的兜底清理间隔。
const defaultTTL = time.Minute

// defaultOverCapRetryAfter 是容量护栏拒绝时建议的 Retry-After。
const defaultOverCapRetryAfter = time.Minute

// minCleanupInterval 是后台清扫 ticker 的间隔下限（panic 兜底档，对齐 pkg/cache
// 的 LocalCache.cleanup 口径）。
const minCleanupInterval = time.Second

// minTickInterval 是 ticker 的最小正间隔（1ms）——比 minCleanupInterval 更细一档：
// ttl 落在 ns 级时 ttl/2 会算出 1ns 这样的间隔，ticker 会以 GHz 频率空转烧核。
const minTickInterval = time.Millisecond

// cleanupInterval 返回后台清扫的 ticker 间隔（keyedTTLRegistry 的清扫节奏；
// KeyedLimiterOf 与 LockoutOf 经 #363 收编后共用同一份实现）。
//
// ttl/2 可能整除为 0（ttl=1ns 时 ttl/2=0），而 time.NewTicker(0) 直接 panic——
// panic 被 async.GoSafe 收编后进程不崩，但**后台清扫协程当场死亡**：
// 空闲条目永远不被回收（limiters / entries 两张 map 随 key 基数无界增长），
// 容量护栏 WithMaxEntries 也永远等不到回收腾位（表满后新 key 全被拒）。
//
// 下限兜底分两档：间隔整除为 0 ⇒ 1s（对齐 pkg/cache）；间隔为正但过小（ns 级）
// ⇒ 1ms（避免热循环烧核）。
//
// **ttl 语义不变**：过期/空闲判定仍按调用方给的 ttl 走，被兜底的只是清扫节奏。
func cleanupInterval(ttl time.Duration) time.Duration {
	interval := ttl / 2
	if interval <= 0 {
		return minCleanupInterval
	}
	if interval < minTickInterval {
		return minTickInterval
	}
	return interval
}

type limiterEntry struct {
	limiter  Limiter
	lastSeen atomic.Int64 // UnixNano，无锁更新
	rate     int64        // 速率元数据（WithRate 家族登记；见 ReplaceIfChanged）
	hasRate  bool         // rate=0 是合法元数据之外的「未登记」标记——不用 rate==0 判
	// installSeq 是本条目被安装时的全局安装序号（#449）：用于判定「库内条目
	// 是否比调用方本地桶新」——换速瞬间的在飞请求不得用旧配额的桶覆盖掉
	// 已经装好的新桶（见 AllowWithRateWithRetryAfter 的换速窗口说明）。
	//
	// 为什么不能用 lastSeen：lastSeen 在**每次命中**时也会刷新（快路径的
	// 存在性刷新），拿它当「安装时刻」会把「用过一次旧桶」误判成「库内更新」。
	// 安装序号只随安装递增 ⇒ 语义唯一。
	//
	// 读侧在 registry 读锁内、写侧在写锁内（条目创建后随指针发布）⇒ 无需原子。
	installSeq uint64
}

// KeyedOption 是 KeyedLimiterOf 的函数选项。
type KeyedOption[K comparable] func(*keyedConfig[K])

type keyedConfig[K comparable] struct {
	ttl        time.Duration
	maxEntries int
	retryAfter time.Duration
	evictFn    func(key K, idle time.Duration)
	now        func() time.Time
}

// WithIdleTTL 设置空闲回收周期；表满时也先触发回收再判满。
// <=0 使用默认 1 分钟。
//
// ⚠️ 不变量（#142）：**ttl 必须大于限流器的窗口长**。空闲回收回收的是整个
// Limiter 实例——下次该 key 再来时 factory 新建实例，**窗口计数清零**。对
// NewSlidingWindow 这类窗口语义实现，若 ttl ≤ window：key 每空闲 ttl 就被重建，
// 窗口计数永远攒不满 ⇒ **限流/预算闸静默失效**（不超任何请求、无任何报错——
// 失效方向是安全/预算面放松）。建议 ttl ≥ 2×窗口（一个窗口的回收余量）。
// TokenBucket 无固定窗口，不受此约束（余量清零即代价）。回收可观测面见
// WithEvictCallback / Evictions。
//
// 小于 2ns 的值不会让后台清扫 panic——清扫节奏有 1s 下限（见 cleanupInterval），
// 过期判定仍按本值走。
func WithIdleTTL[K comparable](ttl time.Duration) KeyedOption[K] {
	return func(c *keyedConfig[K]) { c.ttl = ttl }
}

// WithEvictCallback 注册空闲回收回调（#142）：key 空闲超 ttl 被回收时以
// (key, 空闲时长) 回调，让「计数清零」至少可观测（消费方可在回调里打日志/打点）。
// 回调在**库锁之外**同步执行（后台清扫与表满 sweep-on-pressure 两条路径统一），
// 回调内可安全重入本管理器的查询方法；回调自身 panic 经 async.RunSafeLabeled
// 收编（task=ratelimit.keyed.evict），不影响限流主路径。回调高频场景注意
// 同步执行的耗时——只做日志/计数这类轻活。
func WithEvictCallback[K comparable](fn func(key K, idle time.Duration)) KeyedOption[K] {
	return func(c *keyedConfig[K]) { c.evictFn = fn }
}

// WithMaxEntries 设置容量护栏上限（未登记 key 在表满时被拒绝，已登记 key 不受影响）。
// 0 = 不限（默认）。
func WithMaxEntries[K comparable](max int) KeyedOption[K] {
	return func(c *keyedConfig[K]) { c.maxEntries = max }
}

// WithOverCapRetryAfter 设置容量护栏拒绝时 AllowWithRetryAfter 返回的建议等待。
// <=0 使用默认 1 分钟。
func WithOverCapRetryAfter[K comparable](d time.Duration) KeyedOption[K] {
	return func(c *keyedConfig[K]) { c.retryAfter = d }
}

// WithClock 注入时钟（nil = time.Now；与 LockoutConfig.Now / budget.WithClock
// 同款，假时钟测试完全确定；#361）。
//
// 走此时钟的面：条目 lastSeen（安装与各条登记/快路径的刷新）、空闲过期判定
// （后台清扫与表满 sweep-on-pressure 两条路径）、回收 idle 的计算。清扫节奏
// 仍走真实 ticker（cleanupInterval 只定节奏），到期/空闲判定一律用本时钟——
// 假时钟下「Clock 推进 → 空闲条目被回收」完全确定，无 sleep。
//
// 同族口径：SlidingWindow 的 WithSlidingWindowClock / TokenBucket 的
// WithTokenClock / LockoutConfig.Now（#341）；本项补齐 KeyedLimiterOf——
// 此前空闲回收只有真实时间口径，idle 回收无法确定性测试。
func WithClock[K comparable](clock func() time.Time) KeyedOption[K] {
	return func(c *keyedConfig[K]) { c.now = clock }
}

// NewKeyedLimiter 创建 string key 的限流器管理器（兼容旧 API）。
//
// 参数:
//   - factory: 创建新限流器的工厂函数；nil 直接 panic（配置错误启动即暴露）
//   - ttl: 限流器空闲过期时间，超过此时间未使用的限流器会被清理
//
// 用法:
//
//	keyed := ratelimit.NewKeyedLimiter(func() ratelimit.Limiter {
//	    return ratelimit.NewTokenBucket(10, 20)
//	}, 10*time.Minute)
//
// ⚠️ ttl 必须大于限流器的窗口长（窗口语义实现空闲回收=计数清零，限流静默失效），
// 完整不变量与可观测面见 WithIdleTTL。
func NewKeyedLimiter(factory func() Limiter, ttl time.Duration) *KeyedLimiter {
	if factory == nil {
		panic("ratelimit: NewKeyedLimiter factory must not be nil")
	}
	return NewKeyedLimiterOf[string](factory, WithIdleTTL[string](ttl))
}

// NewKeyedLimiterOf 创建按 key 隔离的限流器管理器（key 任意 comparable 类型），
// 所有 key 共用同一份限流配额。
//
// 需要**按 key 给不同配额**（不同接口不同档位）请用 NewKeyedLimiterByFunc（#31）。
//
// 用法:
//
//	keyed := ratelimit.NewKeyedLimiterOf[uint](
//	    func() ratelimit.Limiter { return ratelimit.NewTokenBucket(10, 20) },
//	    ratelimit.WithIdleTTL[uint](10*time.Minute),
//	    ratelimit.WithMaxEntries[uint](10_000),
//	)
func NewKeyedLimiterOf[K comparable](factory func() Limiter, opts ...KeyedOption[K]) *KeyedLimiterOf[K] {
	if factory == nil {
		panic("ratelimit: NewKeyedLimiterOf factory must not be nil")
	}
	// 统一到按 key 的 factory（内部表示），旧 API 忽略 key 即共用配额
	return NewKeyedLimiterByFunc[K](func(K) Limiter { return factory() }, opts...)
}

// NewKeyedLimiterByFunc 创建按 key 隔离、且**配额由 key 决定**的限流器管理器（#31）。
//
// NewKeyedLimiterOf 的 factory 签名是 func() Limiter —— 不接受 key，因此一个管理器内
// 所有 key 只能共享同一份配额。业务上按接口维度分档位（同步类宽松 / 备份类严格 /
// 导入确认最严）是常见形态，此前只能把限流器实例的键从 (maxReq, window) 扩成
// (action, maxReq, window)，即每个 action 一个管理器 —— 那样按 key 隔离、空闲回收、
// 容量护栏、Len()/OverCapHits() 可观测出口这些价值基本被绕过，整体限流状态也没有
// 单一治理点。本构造函数是它的正解：一个管理器，按 key 定配额。
//
// 用法:
//
//	quota := map[string]struct {
//	    maxReq  int
//	    window  time.Duration
//	}{
//	    "backup/import/confirm": {2, 900 * time.Second},
//	    "car/syncAllTripData":   {3, 300 * time.Second},
//	}
//	keyed := ratelimit.NewKeyedLimiterByFunc[string](func(k string) ratelimit.Limiter {
//	    q := quota[k]
//	    return ratelimit.NewSlidingWindow(q.window, q.maxReq)
//	}, ratelimit.WithIdleTTL[string](10*time.Minute))
//	ok := keyed.Allow("car/syncAllTripData")   // 该 key 用自己那档配额
//
// ⚠️ 空闲回收不变量（#142）：factory 返回窗口语义实现（如上例 SlidingWindow）时，
// WithIdleTTL 的 ttl 必须**大于各 key 的窗口长**（建议 ≥ 2×窗口）——回收=实例重建=
// 窗口计数清零，ttl ≤ window 时限流/预算闸静默失效（无任何报错），完整说明见
// WithIdleTTL；多档位场景以最大窗口为准。
//
// ⚠️ 未在配额表里登记的 key 会拿到 factory 返回的值（若 factory 写了兜底默认值，
// 就是静默按兜底档限流）。这是 API 形状使然，不是库的 bug——但它曾导致一次迁移中
// 未登记的接口被按默认档限流。**配额表缺 key 时应让它显式失败**（factory 返回 nil
// 会让 Allow 返回 false，且 nil **不会被登记**为条目——见 Get 的说明），或在 Allow
// 处自行判空，避免静默降级。
//
// factory 为 nil 直接 panic（配置错误启动即暴露）。factory 在**库锁之外**调用
// （对齐 Get 的锁序：消费方可在 factory 内安全重入本管理器，如读 Len/Close/统计），
// 但同一 key 并发未命中时可能被并发调用多次——落锁双重检查后只有一方安装，其余
// 调用方复用已安装条目并丢弃自建的实例；factory 自身须并发安全。
func NewKeyedLimiterByFunc[K comparable](factory func(K) Limiter, opts ...KeyedOption[K]) *KeyedLimiterOf[K] {
	if factory == nil {
		panic("ratelimit: NewKeyedLimiterByFunc factory must not be nil")
	}
	cfg := keyedConfig[K]{
		ttl:        defaultTTL,
		retryAfter: defaultOverCapRetryAfter,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.ttl <= 0 {
		cfg.ttl = defaultTTL
	}
	if cfg.retryAfter <= 0 {
		cfg.retryAfter = defaultOverCapRetryAfter
	}
	if cfg.maxEntries < 0 {
		cfg.maxEntries = 0
	}
	if cfg.now == nil {
		cfg.now = time.Now // nil 时钟回退缺省（LockoutConfig.Now 同口径）
	}

	kl := &KeyedLimiterOf[K]{
		factory:    factory,
		retryAfter: cfg.retryAfter,
		evictFn:    cfg.evictFn,
		now:        cfg.now,
	}
	// 骨架（清扫循环/表满回收/Close 幂等）收编进 keyedTTLRegistry（#363）：
	// 条目判定回调化——空闲超 ttl 即过期（ttl 以 reg.ttl 为单源），回收 idle
	// 锁内按注入时钟采集，观测载荷锁外交 reportEvicts（#142）。
	kl.reg = newKeyedTTLRegistry[K, *limiterEntry](keyedTTLConfig[K, *limiterEntry]{
		ttl:        cfg.ttl,
		maxEntries: cfg.maxEntries,
		now:        cfg.now,
		expired:    kl.idleExpired,
		idleOf:     kl.idleDuration,
		onEvict:    kl.reportEvicts,
	})
	kl.reg.start() // 后台清扫（owner wiring 完成后再启动——回调反引 kl.reg）
	return kl
}

// idleExpired 是 registry 的条目过期判定：空闲（now - lastSeen）超 ttl。
// lastSeen 无锁更新（atomic），判定一律走注入时钟（WithClock/#361）。
func (kl *KeyedLimiterOf[K]) idleExpired(e *limiterEntry, now time.Time) bool {
	return now.Sub(time.Unix(0, e.lastSeen.Load())) > kl.reg.ttl
}

// idleDuration 是 registry 的回收 idle 计算（onEvict 观测载荷，锁内采集）。
func (kl *KeyedLimiterOf[K]) idleDuration(e *limiterEntry, now time.Time) time.Duration {
	return now.Sub(time.Unix(0, e.lastSeen.Load()))
}

// reportEvicts 记回收计数并在锁外逐个触发回调（#142）。回调 panic 按
// async.RunSafeLabeled 收编（task=ratelimit.keyed.evict），不影响主路径。
func (kl *KeyedLimiterOf[K]) reportEvicts(evicted []keyedEviction[K]) {
	if len(evicted) == 0 {
		return
	}
	kl.evictions.Add(int64(len(evicted)))
	if kl.evictFn == nil {
		return
	}
	for _, e := range evicted {
		async.RunSafeLabeled("ratelimit.keyed.evict", func() { kl.evictFn(e.key, e.idle) })
	}
}

// —— 登记入口护栏+安装单源（#260）——
//
// Get / Replace / ReplaceIfChanged / AllowWithRate / Create 五个登记入口的
// 「容量护栏 + 条目安装」块收敛为 installLocked（Get 在锁外调 factory 后，
// 落锁序列拆用 guardLocked + installEntryLocked 两段）——护栏判定
// （registry.allowNewLocked 的 sweep-on-pressure）/overCapHits/lastSeen/
// map 写入从 5 处人肉同步收敛到 1 处，#252「四个登记入口的护栏必须
// 一视同仁」的不变量由构造保证。

// guardLocked 容量护栏（调用方已持写锁）：registry.allowNewLocked 表满先
// 回收空闲条目（同 Allow 建桶路径的 sweep-on-pressure），仍满拒绝并计一次
// OverCapHits。返回 false = 拒绝登记；evicted 交调用方锁外回调（回收路径
// 统一收集、回调不允许在锁内触发——消费方回调里重入本管理器是合理需求，
// #142）。
func (kl *KeyedLimiterOf[K]) guardLocked(now time.Time) (evicted []keyedEviction[K], ok bool) {
	evicted, ok = kl.reg.allowNewLocked(now)
	if !ok {
		kl.overCapHits.Add(1)
	}
	return evicted, ok
}

// installEntryLocked 构造条目并安装（调用方已持写锁）：lastSeen 置现在
// （「现在」取注入时钟，WithClock）。
func (kl *KeyedLimiterOf[K]) installEntryLocked(key K, l Limiter, rate int64, hasRate bool) *limiterEntry {
	entry := &limiterEntry{limiter: l, rate: rate, hasRate: hasRate}
	entry.lastSeen.Store(kl.now().UnixNano())
	// 安装序号（#449）：只随安装递增，与「命中刷新 lastSeen」无关。
	entry.installSeq = kl.installSeq.Add(1)
	kl.reg.putLocked(key, entry)
	return entry
}

// installLocked 容量护栏 + 条目安装（调用方已持写锁；#260 唯一实现块）。
// key 未登记时先过护栏（表满回收空闲、仍满拒绝计 OverCapHits），已登记直接
// 安装——覆盖语义（Replace 热更）与「已存在拒绝/元数据比对」（Create/
// ReplaceIfChanged/AllowWithRate）由调用方先行判定后才走到这里。
// ok=false = 护栏拒绝（不安装）；evicted 交调用方锁外 reportEvicts。
func (kl *KeyedLimiterOf[K]) installLocked(key K, l Limiter, rate int64, hasRate bool) (ok bool, evicted []keyedEviction[K]) {
	if _, exists := kl.reg.lookupLocked(key); !exists {
		if evicted, ok = kl.guardLocked(kl.now()); !ok {
			return false, evicted
		}
	}
	kl.installEntryLocked(key, l, rate, hasRate)
	return true, evicted
}

// Get 获取指定 key 的限流器。以下两种情形返回 nil：
//   - 表满且 key 未登记（容量护栏拒绝，OverCapHits 计数）；
//   - factory 对该 key 返回 nil（#134）——此时**不登记**条目，对齐 Create/Replace
//     的拒 nil 契约：nil 若被注册成条目，会被后续 Get 的快路径持续刷新 lastSeen
//     ⇒ IdleTTL 永不回收（慢性泄漏），还会占住 WithMaxEntries 的名额把真 key
//     挤出护栏（OverCapHits 增长，症状与「限流命中」不可分辨）。
//
// 锁序：missing 路径的 factory 在**库锁之外**调用——factory 内可安全重入本
// 管理器（如 Len/Close/统计等会取 registry 锁的方法），不会与「消费方锁→库锁」
// 的正常路径形成锁序倒置死锁。代价是同一 key 并发未命中时 factory 可能被并发
// 调用多次；落锁后双重检查发现已安装则直接复用现有条目、丢弃自建实例，因此
// 每个 key 至多安装一个实例，容量护栏/OverCapHits/回收回调口径不变。
func (kl *KeyedLimiterOf[K]) Get(key K) Limiter {
	entry, ok := kl.reg.lookup(key)
	if ok {
		entry.lastSeen.Store(kl.now().UnixNano())
		return entry.limiter
	}

	// 慢路径：factory 必须在库锁之外调用（锁序修复——factory 内重入本管理器
	// 的读/写方法不应死锁；消费方自持锁与库锁的获取顺序也不再被库内锁放大）。
	limiter := kl.factory(key)
	if limiter == nil {
		return nil // nil 不登记（#134），也不占容量护栏名额
	}

	kl.reg.Lock()
	// 双重检查：并发方可能已安装同 key 的条目，直接复用、丢弃本实例。
	if cur, ok := kl.reg.lookupLocked(key); ok {
		cur.lastSeen.Store(kl.now().UnixNano())
		kl.reg.Unlock()
		return cur.limiter
	}
	// 容量护栏（表满先 sweep-on-pressure，仍满计 OverCapHits 并拒绝）。
	evicted, guardOK := kl.guardLocked(kl.now())
	if !guardOK {
		kl.reg.Unlock()
		kl.reportEvicts(evicted) // 拒绝路径的回收也要可观测
		return nil
	}
	entry = kl.installEntryLocked(key, limiter, 0, false)
	kl.reg.Unlock()
	kl.reportEvicts(evicted)
	return entry.limiter
}

// Allow 检查指定 key 是否允许请求。容量护栏拒绝未登记 key 时返回 false。
func (kl *KeyedLimiterOf[K]) Allow(key K) bool {
	l := kl.Get(key)
	if l == nil {
		return false
	}
	return l.Allow()
}

// AllowN 检查指定 key 是否允许 N 个请求。容量护栏拒绝未登记 key 时返回 false。
func (kl *KeyedLimiterOf[K]) AllowN(key K, n int) bool {
	l := kl.Get(key)
	if l == nil {
		return false
	}
	return l.AllowN(n)
}

// AllowWithRetryAfter 检查是否放行；拒绝时返回建议等待时长（不消耗令牌的探测）。
//
//   - ok=true：请求放行，wait=0
//   - ok=false：请求拒绝；wait 是下一个可用令牌的等待时长（Reserve→Delay→Cancel，
//     不消耗令牌），容量护栏拒绝时返回建议 Retry-After
//
// 探测语义：被拒请求不会自我消耗配额，避免放大限流（429 + Retry-After 场景）。
// TokenBucket / SlidingWindow 均支持真实探测（#246——滑窗此前恒回 wait=0，
// 429 + Retry-After: 0 直接引发重试风暴）；自定义实现未提供 RetryAfter、或
// 探测报告「限流器本身不可用」/ 探测自相矛盾地回 wait<=0（刚拒绝却说立即可用，
// #557）时，回退 WithOverCapRetryAfter 的保守建议值，绝不静默回 0。
func (kl *KeyedLimiterOf[K]) AllowWithRetryAfter(key K) (wait time.Duration, ok bool) {
	l := kl.Get(key)
	if l == nil {
		return kl.retryAfter, false
	}
	if l.Allow() {
		return 0, true
	}
	// probeOK=true 但 wait<=0 是**自相矛盾**的探测结果（限流器刚拒绝了本次放行，
	// 却说「立刻可重试」）——照抄它会让拒绝带着 wait=0 返回，违反「绝不静默回
	// 0」的承诺（429 + Retry-After: 0 ⇒ 客户端立即重试再被打回，重试风暴）。
	// 这类结果按「探测不可用」处理，回退保守建议值（与 probeAllow 同款，#557）。
	if wait, probeOK := peekRetryAfter(l); probeOK && wait > 0 {
		return wait, false
	}
	return kl.retryAfter, false // 不可探测/限流器不可用/探测回 0：保守建议，不回 0
}

// Replace 将指定 key 的限流器替换为新实例（速率热更）。
// 换桶即新配额，桶内余量归零（调用方接受）。
//
// 返回 true 表示已登记/已替换；false 表示 l 为 nil（含 typed-nil，#588）或**容量护栏拒绝**——
// key 未登记且表满时与 Create 同款走护栏（先回收空闲条目，仍满拒绝并计
// 一次 OverCapHits，#252）：四个登记入口的护栏必须一视同仁，否则速率热更/
// 配置下发路径为外部输入驱动的新 key 建桶时，表可无限涨过 WithMaxEntries，
// 护栏与 OverCapHits/Evictions 观测面双双静默失效。已登记 key 换桶不受护栏
// 影响（契约「已登记 key 不受影响」——热更不被卡）。
//
// Replace 不登记速率元数据——走 Replace 后，AllowWithRate / ReplaceIfChanged
// 下次调用会因「未登记元数据」重建一次。速率热更口径请统一走 WithRate 家族
// （ReplaceIfChanged / AllowWithRate，#141），元数据才是事实单源。
func (kl *KeyedLimiterOf[K]) Replace(key K, l Limiter) bool {
	if isNilInterface(l) {
		return false
	}
	kl.reg.Lock()
	ok, evicted := kl.installLocked(key, l, 0, false)
	kl.reg.Unlock()
	kl.reportEvicts(evicted) // 回调在锁外（消费方可重入本管理器，#142）；拒绝路径的回收也要可观测
	return ok
}

// ReplaceIfChanged 带速率元数据的热更登记（#141）：以库内登记的元数据为事实
// 来源比对——key 未登记、或登记的元数据 ≠ rate 时换桶（并登记新元数据）返回
// true；元数据一致时**不动桶**返回 false（余量保留、零分配）。
//
// 这把「速率是否变更」的判断从消费方的影子表收回库侧：消费方每次把当前配置
// 速率传进来即可，无需自维护 rates 镜像（影子表与库内真实状态是两份事实，
// Replace 之外的任何路径都会让影子表撒谎且无信号）。
//
// 语义细节：
//   - key 未登记：护栏内登记（同 Create——表满先回收空闲条目，仍满返回 false 并计
//     一次 OverCapHits）；
//   - key 已登记但此前走 Create/Replace（无元数据）：视为变更，换桶并登记元数据；
//   - rate <= 0：panic（对齐 NewSlidingWindow「配置错误启动即暴露」——负号漏
//     不能静默变成恒拒桶）；l 为 nil（含 typed-nil，#588）：返回 false（对齐 Create/Replace 拒 nil）。
//
// 惰性构造（只在真正需要换桶时才建新桶）见 AllowWithRate。
func (kl *KeyedLimiterOf[K]) ReplaceIfChanged(key K, rate int64, l Limiter) bool {
	if rate <= 0 {
		panic(fmt.Sprintf("ratelimit: ReplaceIfChanged rate must be > 0, got %d", rate))
	}
	if isNilInterface(l) {
		return false
	}
	kl.reg.Lock()
	if entry, ok := kl.reg.lookupLocked(key); ok && entry.hasRate && entry.rate == rate {
		entry.lastSeen.Store(kl.now().UnixNano())
		kl.reg.Unlock()
		return false
	}
	ok, evicted := kl.installLocked(key, l, rate, true)
	kl.reg.Unlock()
	kl.reportEvicts(evicted)
	return ok
}

// AllowWithRate 带速率热更的 Allow（#141，热更消费方的正解入口）：每次调用传入
// 当前配置速率 rate，库内比对 key 登记的元数据——一致直接 Allow（零分配、余量
// 保留）；不一致或未登记才调 newBucket 构造新桶并原子登记（元数据随之更新）。
//
// 典型形态（Nacos/DB 热更下沉到库内，消费方无需影子表也不需预建桶）:
//
//	ok := kl.AllowWithRate(key, perMin, func() ratelimit.Limiter {
//	    return ratelimit.NewSlidingWindow(window, perMin)
//	})
//
// 语义细节：
//   - newBucket 只在真正需要（重）建桶时调用，且在**库锁之外**执行（对齐 #33 的
//     锁序结论：消费方闭包里读自持锁的速率状态不会倒置）；并发下两方同时过慢路径
//     可能多建一次桶，落锁比对后只有一方真正安装，其余调用方复用库内现桶（多余的
//     桶被丢弃）。比对不只看「速率相同」：建桶在锁外 ⇒ 期间别的请求可能按新速率
//     装好了库内桶，此时以安装序号（installSeq）判「库内条目是否更新」——更新的
//     意图胜出，在飞的旧速率请求让位现桶，不得用旧配额的满桶覆盖回去（覆盖 ⇒
//     满桶重置 + 旧速率放行 = 限流放松方向，#449/#556）；
//   - newBucket 返回 nil：返回 false 不登记（对齐 Get 拒 nil 契约——nil 条目会
//     占护栏名额且永不被空闲回收）；
//   - key 未登记且表满：护栏拒绝（计一次 OverCapHits）返回 false；
//   - rate <= 0 或 newBucket 为 nil：panic（配置错误启动即暴露）。
func (kl *KeyedLimiterOf[K]) AllowWithRate(key K, rate int64, newBucket func() Limiter) bool {
	if rate <= 0 {
		panic(fmt.Sprintf("ratelimit: AllowWithRate rate must be > 0, got %d", rate))
	}
	if newBucket == nil {
		panic("ratelimit: AllowWithRate newBucket must not be nil")
	}

	// 快路径：元数据一致直接用现桶
	kl.reg.RLock()
	entry, ok := kl.reg.lookupLocked(key)
	if ok && entry.hasRate && entry.rate == rate {
		entry.lastSeen.Store(kl.now().UnixNano())
		l := entry.limiter
		kl.reg.RUnlock()
		return l.Allow()
	}
	kl.reg.RUnlock()

	// 慢路径：锁外建桶，落锁比对安装（竞态方以库内元数据为准）
	//
	// 换速窗口（#556，同 #449）：建桶在锁外 ⇒ 这段时间里别的请求可能按**新速率**
	// 装好了库内桶。此时若本请求拿**旧速率**的桶覆盖回去，被降档惩治的 key 就能借
	// 在飞窗口反复拿到满桶（限流**放松**方向）。用安装序号判定「库内条目是否比本地
	// 桶新」：序号更大 ⇒ 以库内为准（不覆盖），与快路径命中分支的处理对齐。
	seqBefore := kl.installSeq.Load()
	l := newBucket()
	if l == nil {
		return false
	}
	kl.reg.Lock()
	cur, hit := kl.reg.lookupLocked(key)
	if hit && cur.hasRate && cur.rate == rate {
		cur.lastSeen.Store(kl.now().UnixNano())
		kl.reg.Unlock()
		return cur.limiter.Allow() // 竞态方已装好同速率桶，白建的那只丢弃
	}
	if hit && cur.hasRate && cur.installSeq > seqBefore {
		// 库内条目是本请求建桶**期间**装上的（更新的意图）⇒ 以库内为准，
		// 不用旧配额的桶覆盖（#556：覆盖 ⇒ 满桶重置 + 旧速率放行 = 限流放松）。
		cur.lastSeen.Store(kl.now().UnixNano())
		kl.reg.Unlock()
		return cur.limiter.Allow()
	}
	ok, evicted := kl.installLocked(key, l, rate, true)
	kl.reg.Unlock()
	kl.reportEvicts(evicted)
	if !ok {
		return false
	}
	return l.Allow()
}

// AllowWithRateWithRetryAfter 按本次速率取配额：一次判定完成「速率热更 + 容量护栏 +
// 令牌探测 + Retry-After」（#443）。
//
// 这是 ReplaceIfChanged / CurrentRate / AllowWithRetryAfter 三件套的**组合入口**——
// 那三件套各自加锁、各自返回，消费方只能靠「ReplaceIfChanged 返回 false」再
// 「CurrentRate 反解」来区分「同速率已登记」与「表满拒绝新 key」；两次调用之间
// 存在窗口：并发换速时窗口内读到的是别的速率 ⇒ 把「已登记但被并发换速」误判成
// 「表满拒绝新 key」⇒ 返回 60s 保守建议而不是令牌桶的真实 wait（TOCTOU）。
//
// 本入口把判定收进**一次锁内**（速率热更判定 + 容量护栏判定），消费方不再需要
// 影子表、也不再需要反解二义：overCap 显式化，wait/ok 一次取回。
//
// 语义：
//   - ok=true：放行（wait=0）；
//   - ok=false 且 overCap=true：**容量护栏拒绝未登记 key**（表满）——wait 取
//     WithOverCapRetryAfter 的保守建议；
//   - ok=false 且 overCap=false：配额耗尽（已登记 key 的桶真的没令牌了）——
//     wait 取桶的真实探测值（探测不可用时回退 WithOverCapRetryAfter，绝不静默 0）。
//
// 与既有入口的关系：
//   - AllowWithRate：本入口的子集（少了 wait 与 overCap），判定口径一致
//     （含换速在飞窗口的安装序号护栏，#449/#556 同源）；
//   - AllowWithRetryAfter：不带速率元数据的固定配额入口（桶由 factory 建）；
//   - ReplaceIfChanged / CurrentRate：**签名不变**（additive），但动态配额消费方
//     应改走本入口——反解二义的胶水由此退役。
//
// 锁序纪律（与既有入口同款）：建桶在库锁之外（消费方闭包里读自持锁的速率状态
// 会与库锁形成锁序倒置，#33）；令牌探测（Allow/RetryAfter）在库锁之外对选中的
// 桶执行——库锁是全 key 共享的，在锁内探测会把所有 key 的探测串成一条线，且外部
// Limiter 若在回调里重入本管理器会自死锁。**判定**（速率/护栏）在一次锁内完成
// ——这才是消除 TOCTOU 的关键：overCap 与「用哪个桶」出自同一次锁获取，二者
// 不可能被并发换速撕开。
//
// 参数校验：rate<=0 或 newBucket 为 nil 一律 panic（配置错误启动即暴露，同
// AllowWithRate）。
func (kl *KeyedLimiterOf[K]) AllowWithRateWithRetryAfter(key K, rate int64, newBucket func() Limiter) (wait time.Duration, ok bool, overCap bool) {
	if rate <= 0 {
		panic(fmt.Sprintf("ratelimit: AllowWithRateWithRetryAfter rate must be > 0, got %d", rate))
	}
	if newBucket == nil {
		panic("ratelimit: AllowWithRateWithRetryAfter newBucket must not be nil")
	}

	// 快路径：库内登记的速率与本次一致 ⇒ 直接用现桶（零分配、不动桶）
	kl.reg.RLock()
	entry, found := kl.reg.lookupLocked(key)
	if found && entry.hasRate && entry.rate == rate {
		entry.lastSeen.Store(kl.now().UnixNano())
		l := entry.limiter
		kl.reg.RUnlock()
		w, allowed := kl.probeAllow(l)
		return w, allowed, false
	}
	kl.reg.RUnlock()

	// 慢路径：锁外建桶（#33 锁序结论），落锁内一次完成「换桶判定 + 护栏判定」
	//
	// 换速窗口（#449）：建桶在锁外 ⇒ 这段时间里别的请求可能按**新速率**装好了
	// 库内桶。此时若本请求拿**旧速率**的桶覆盖回去，被降档惩治的 key 就能借
	// 在飞窗口反复拿到满桶（限流**放松**方向，与本入口的宣称面相反）。
	// 用安装序号判定「库内条目是否比本地桶新」：序号更大 ⇒ 以库内为准
	// （不覆盖），与快路径命中分支的处理对齐。
	seqBefore := kl.installSeq.Load()
	l := newBucket()
	if l == nil {
		// newBucket 返回 nil：不登记（对齐 Get/AllowWithRate 拒 nil 契约），
		// 但 wait 仍给保守建议值——绝不静默回 0（否则 429 + Retry-After: 0
		// 直接引发重试风暴）。
		return kl.retryAfter, false, false
	}
	kl.reg.Lock()
	cur, hit := kl.reg.lookupLocked(key)
	if hit && cur.hasRate && cur.rate == rate {
		// 竞态方已装好同速率桶：白建的那只丢弃，以库内元数据为准
		cur.lastSeen.Store(kl.now().UnixNano())
		l = cur.limiter
		kl.reg.Unlock()
		w, allowed := kl.probeAllow(l)
		return w, allowed, false
	}
	if hit && cur.hasRate && cur.installSeq > seqBefore {
		// 库内条目是本请求建桶**期间**装上的（更新的意图）⇒ 以库内为准，
		// 不用旧配额的桶覆盖（#449：覆盖 ⇒ 满桶重置 + 旧速率放行 = 限流放松）。
		cur.lastSeen.Store(kl.now().UnixNano())
		l = cur.limiter
		kl.reg.Unlock()
		w, allowed := kl.probeAllow(l)
		return w, allowed, false
	}
	// 换桶（速率不一致或未登记元数据）：已登记 key 不受护栏约束（热更不被卡）；
	// 未登记 key 走护栏（表满先回收空闲条目，仍满 ⇒ 拒绝并计一次 OverCapHits）。
	installed, evicted := kl.installLocked(key, l, rate, true)
	kl.reg.Unlock()
	kl.reportEvicts(evicted)
	if !installed {
		// 容量护栏拒绝未登记 key ⇒ overCap 显式化（消费方不再靠 CurrentRate 反解）
		return kl.retryAfter, false, true
	}
	wait, ok = kl.probeAllow(l)
	return wait, ok, false
}

// probeAllow 取令牌并在被拒时给出建议等待（不消耗配额的探测）。
//
// 探测语义与 AllowWithRetryAfter 同款：支持探测的实现返回真实等待值；不支持
// 探测的外部 Limiter（或限流器本身不可用）回退 WithOverCapRetryAfter 的保守
// 建议值——绝不静默回 0（429 + Retry-After: 0 会让客户端立即重试再被打回，
// 重试风暴）。探测在库锁之外执行（库锁全 key 共享，见 AllowWithRateWithRetryAfter
// 的锁序说明）。
func (kl *KeyedLimiterOf[K]) probeAllow(l Limiter) (wait time.Duration, ok bool) {
	if l == nil {
		return kl.retryAfter, false
	}
	if l.Allow() {
		return 0, true
	}
	// probeOK=true 但 wait<=0 是**自相矛盾**的探测结果（限流器刚拒绝了本次
	// 放行，却说「立刻可重试」）——照抄它会让拒绝带着 wait=0 返回，违反本函数
	// 「绝不静默回 0」的承诺（429 + Retry-After: 0 ⇒ 客户端立即重试再被打回，
	// 重试风暴）。这类结果按「探测不可用」处理，回退保守建议值（#449）。
	if wait, probeOK := peekRetryAfter(l); probeOK && wait > 0 {
		return wait, false
	}
	return kl.retryAfter, false
}

// CurrentRate 返回 key 当前登记的速率元数据（#141 的元数据出口）：
// ok=false 表示 key 不存在或登记时未带元数据（factory/Create/Replace 路径）。
// 用于消费方观测/对账「这个 key 现在生效的是哪一档」——事实以库内登记为准。
func (kl *KeyedLimiterOf[K]) CurrentRate(key K) (rate int64, ok bool) {
	entry, exists := kl.reg.lookup(key)
	if !exists || !entry.hasRate {
		return 0, false
	}
	return entry.rate, true
}

// Create 在容量护栏内原子登记新 key 的限流器（[#33](https://github.com/oekit/concurrency/issues/33)）：
// 表满先回收空闲条目（与 Allow 建桶路径同一 sweep-on-pressure），仍满返回 false 并计一次
// OverCapHits。已登记的 key 返回 false 且**不覆盖**——速率热更请走 Replace（换桶不该被
// 护栏卡住）。l 为 nil（含 typed-nil，#588）返回 false。
//
// 与 NewKeyedLimiterByFunc 互补：Get 的 factory 已在库锁之外调用（锁序修复），
// 但同一 key 并发未命中时可能多次调用 factory；「每次调用传入当前配置速率」的
// 消费方（Nacos/DB 热更即时生效）仍应外部构造桶后用 Create 登记 / Replace 热更，
// 配额回收与护栏都留在库内。
func (kl *KeyedLimiterOf[K]) Create(key K, l Limiter) bool {
	if isNilInterface(l) {
		return false
	}
	kl.reg.Lock()
	if _, exists := kl.reg.lookupLocked(key); exists {
		kl.reg.Unlock()
		return false
	}
	ok, evicted := kl.installLocked(key, l, 0, false)
	kl.reg.Unlock()
	kl.reportEvicts(evicted)
	return ok
}

// Delete 删除指定 key 的限流器。
func (kl *KeyedLimiterOf[K]) Delete(key K) {
	kl.reg.Lock()
	defer kl.reg.Unlock()
	kl.reg.deleteLocked(key)
}

// Len 返回当前活跃的限流器数量。
func (kl *KeyedLimiterOf[K]) Len() int {
	return kl.reg.len()
}

// OverCapHits 返回容量护栏拒绝未登记 key 的累计次数（可观测性）。
func (kl *KeyedLimiterOf[K]) OverCapHits() int64 {
	return kl.overCapHits.Load()
}

// Evictions 返回空闲回收累计条目数（#142 可观测面）：后台清扫与表满
// sweep-on-pressure 两条路径都计数。窗口语义实现配错 ttl（≤ 窗口）时，
// 该计数持续增长而「限流命中为零」正是静默失效的特征形态——见 WithIdleTTL。
func (kl *KeyedLimiterOf[K]) Evictions() int64 {
	return kl.evictions.Load()
}

// Close 关闭限流器管理器，停止清理 goroutine。可安全重复调用。
//
// 幂等双层：清扫循环与 done 通道的 Once 守卫收编进 registry（#363），本方法
// 再套组件自身 sync.Once——仓规「Close(ctx) error + sync.Once」要求守卫落在
// 组件方法体（对齐 KeyedLimiterOf 同族 LockoutOf / nns 单入口先例）。ctx 暂
// 不参与有界化：停机即关 done，清扫循环经 select 立即退出，无排空窗口；
// 错误透传 registry 关停结果（恒 nil，registry 关闭 done 无失败口径）。
func (kl *KeyedLimiterOf[K]) Close(ctx context.Context) error {
	var err error
	kl.closeOnce.Do(func() { err = kl.reg.Close(ctx) })
	return err
}

// retryProber 支持「预留→读延迟→归还」的限流器可实现此接口，
// 供 AllowWithRetryAfter 做不消耗令牌的探测。
type retryProber interface {
	// RetryAfter 探测下一个可用令牌的等待时长，不消耗令牌。
	RetryAfter() (time.Duration, bool)
}

// peekRetryAfter 不消耗配额地探测等待时长（#246）：支持探测的实现返回
// (真实等待, true)；不支持探测的 Limiter（自定义实现未提供 RetryAfter）返回
// (0, false)——由调用方回退保守建议值，绝不静默回 0（429 + Retry-After: 0
// 会让客户端立即重试再被打回，重试风暴）。探测报 ok=false（限流器本身不可用，
// 如 TokenBucket burst=0 且 rps=0——该请求永远等不到，无诚实的有限等待）同样
// 交调用方回退保守建议。
//
// 此前的实现有两个缺陷（#246）：对 *TokenBucket 的「Reserve+Cancel 等价探测」
// 分支是死代码（TokenBucket 本就实现 retryProber，上一分支必然先拦）；对无
// RetryAfter 的实现（SlidingWindow）恒回 0——探测承诺对最常见形态静默失效。
func peekRetryAfter(l Limiter) (time.Duration, bool) {
	if p, ok := l.(retryProber); ok {
		d, probeOK := p.RetryAfter()
		return d, probeOK
	}
	return 0, false
}
