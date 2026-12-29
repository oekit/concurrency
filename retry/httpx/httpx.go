// Package httpx 提供 HTTP 场景的可重试性判定与退避建议提取（#15/#14 同一现场），
// 收编消费方各自手写的同一段分类逻辑（429/5xx 重试、其余 4xx 拒收不重试、
// ctx 取消不重试）。
//
// 第三方依赖为零——本包自身不 import net/http：状态码以 int 传入，调用方用
// 自己的 HTTP 客户端类型；URL 形态原语（#208 的 query 凭据剥离）只依赖 net/url。
// 同模块依赖：breaker（仅为把 ErrCircuitOpen 默认判为不可重试，#377）与
// pkg/contextx（取消判定）；不引入任何外部三方包。Retry-After 头值解析的
// 唯一规范实现是 github.com/oekit/pkg/httpjson.ParseRetryAfter（本包不再
// 重复导出兼容薄转发）。
//
// 接入形态（两问一体：「该不该重试」+「隔多久再试」）：
//
//	cfg := retry.Config{
//	    Attempts:  3,
//	    Retryable: httpx.Classifier(),
//	    DelayHint: httpx.RetryAfterHint(),
//	    Exponential: true,
//	}
//
// Classifier 默认把 breaker.ErrCircuitOpen 判为不可重试（开闸是「现在别发」而非
// 「发失败了」，重试只会空烧退避预算直到开闸窗口结束）。需要排除更多业务哨兵时用
// ClassifierWithNotRetryable(sentinel...)。
//
// 拿得到响应头的调用方（平台限流语义平台化，如 GitHub 403 次级限流）用
// RetryableWithHeaders(status, header) 做头感知判定，平台特化逻辑只留
// 方法门控/body rewind 等传输层关注点。手动跟随重定向的调用方用
// CrossHostRedirect + StripSensitiveHeaders（#200，头部凭据面）+
// StripSensitiveQueryParams（#208，token-in-query 面）做逐跳凭据剥离。
package httpx

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/oekit/concurrency/breaker"
	"github.com/oekit/pkg/contextx"
)

// ErrNoRetryAfter 是 RetryAfterHint 在错误未携带建议时返回的包装哨兵
// （经 errors.Is 可探测）。
var ErrNoRetryAfter = errors.New("httpx: no retry-after hint")

// retryAfterKey 是错误携带 Retry-After 建议的标记接口（实现方见
// NewRetryAfter/NewRetryAfterError）。
type retryAfterCarrier interface {
	RetryAfter() (time.Duration, bool)
}

// Retryable 判定 HTTP 状态码是否值得重试：429（限流）与 5xx（服务端故障）
// 重试；其余（2xx 非 error、3xx、4xx 接收端明确拒收）不重试。
//
// 注意 403 恒不重试——需要区分「限流耗尽的 403」（GitHub 次级限流/主限流耗尽，
// 带响应头可重试）的场景改用 RetryableWithHeaders。
func Retryable(status int) bool {
	return status == 429 || (status >= 500 && status <= 599)
}

// HeaderSource 是响应头的最小抽象（#22）：判定只需 Get 读取单个键。
// http.Header 天然满足（Get 做 MIME 规范键查找）；自研客户端的 header 类型
// 实现同名方法即可接入，包保持零依赖（不 import net/http）。
type HeaderSource interface {
	// Get 返回键对应的第一个值；无该键返回空串。键为规范 MIME 形式
	// （"Retry-After"、"X-RateLimit-Remaining"）。
	Get(key string) string
}

// RetryableWithHeaders 按「状态码 + 响应头」联合判定可重试性，是 Retryable
// 的头感知超集（#22——GitHub 次级限流/滥用检测走 403 而非 429，裸状态码判定
// 会把「等恢复窗口即可成功」的限流耗尽误判为永久失败）：
//   - 429 → true；
//   - 403 + Retry-After 头 → true（次级限流/滥用检测，按建议退避后重试）；
//   - 403 + X-RateLimit-Remaining: "0" → true（主限流耗尽，等 reset 窗口）；
//   - 403（两头部皆无，如权限拒绝）→ false——重试永远失败；
//   - 其余 → 同 Retryable（5xx true，其余 false）。
//
// h 为 nil（含 typed-nil，concurrency#588）时等价 Retryable(status)。头键用规范 MIME 形式——传 http.Header
// 时经其 Get 规范化，大小写不敏感；值先做 OWS 修剪（#26——net/textproto 解析
// 路径已按 RFC 剥离空白，自造 Header/配置还原等来源的值可能带前导/尾随空白，
// trim 后统一语义，宁可多判一次可重试也不误判为永久失败）。
func RetryableWithHeaders(status int, h HeaderSource) bool {
	if status == 403 && !isNilInterface(h) {
		remaining := strings.TrimSpace(h.Get("X-RateLimit-Remaining"))
		if strings.TrimSpace(h.Get("Retry-After")) != "" || remaining == "0" {
			return true
		}
	}
	return Retryable(status)
}

// HTTPError 携带 HTTP 状态码的错误（Unwrap 保留底层错误链）。
type HTTPError struct {
	// Status 是 HTTP 状态码；0 表示传输层失败（未收到响应）。
	Status int
	// Err 是底层错误（响应体摘要、传输错误等）；可为 nil。
	Err error
	// hint 是服务端退避建议（Retry-After 建议时长）；是否携带由 hasHint 承载。
	hint time.Duration
	// hasHint 标记 hint 是否显式携带（#228）：Retry-After: 0 是服务端合法建议
	// （0 = 立即重试），与「未携带」必须可区分——布尔是语义承载，与
	// httpjson.ParseRetryAfter / hintOnly 的 (d, ok) 口径一致。零值 false = 未携带，
	// RetryAfter 回落向 Err 链查找。
	hasHint bool
}

func (e *HTTPError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("http %d: %v", e.Status, e.Err)
	}
	return fmt.Sprintf("http %d", e.Status)
}

// Unwrap 保留错误链——上层 errors.Is(err, context.Canceled) 等判断不受包装影响。
func (e *HTTPError) Unwrap() error { return e.Err }

// RetryAfter 实现 retryAfterCarrier：显式构造过建议（hasHint）时原样返回——
// 哪怕是 0 秒（Retry-After: 0 = 立即重试，不得降级成「未携带」走计算退避，
// #228）；未携带则向 Err 链回退查找（fmt.Errorf("%w", httpx.NewRetryAfter(d))
// 注入的内层建议可被发现）。
func (e *HTTPError) RetryAfter() (time.Duration, bool) {
	if e.hasHint {
		return e.hint, true
	}
	var c retryAfterCarrier
	if e.Err != nil && errors.As(e.Err, &c) {
		return c.RetryAfter()
	}
	return 0, false
}

// NewRetryAfterError 构造携带 Retry-After 建议的 HTTPError（status 应为 429/503）。
// d 可为 0（Retry-After: 0 合法，语义是立即重试）：显式构造即视为携带，
// RetryAfter 返回 (d, true)，与 httpjson.ParseRetryAfter("0") → (0, true) 口径一致。
func NewRetryAfterError(status int, d time.Duration, err error) *HTTPError {
	return &HTTPError{Status: status, Err: err, hint: d, hasHint: true}
}

// NewRetryAfter 构造仅携带建议的错误包装（用于把既有错误补上建议，
// 经 fmt.Errorf("%w", httpx.NewRetryAfter(2*time.Second)) 注入链）。
func NewRetryAfter(d time.Duration) error { return &hintOnly{d: d} }

type hintOnly struct{ d time.Duration }

func (h *hintOnly) Error() string                     { return fmt.Sprintf("retry-after %s", h.d) }
func (h *hintOnly) RetryAfter() (time.Duration, bool) { return h.d, true }

// hint 读取错误链中第一个携带建议的载体。
func hint(err error) (time.Duration, bool) {
	var c retryAfterCarrier
	if errors.As(err, &c) {
		return c.RetryAfter()
	}
	return 0, false
}

// IsTransportRetryable 判定传输层错误可否重试：
//   - context.Canceled / context.DeadlineExceeded（含包装链）→ false——
//     那是调用方自己在收手，重试无意义（否则关停时退避循环会重试到预算耗尽）；
//   - 其余（连接失败、超时等）→ true。
func IsTransportRetryable(err error) bool {
	return !contextx.IsCancellation(err)
}

// Classifier 返回可直接塞进 retry.Config.Retryable 的判定函数：
//   - breaker.ErrCircuitOpen（含包装链）→ false（#377：开闸是「现在别发」而非
//     「发失败了」，退避重试只会再次撞闸、把整段开闸窗口的重试预算空烧掉）；
//   - ctx 取消/超时（含包装链）→ false；
//   - *HTTPError → Status==0 视为传输层失败（未收到响应，:86 的字段契约）
//     重试；其余按 Retryable(status)（429/5xx true，4xx false）（#325：
//     此前 Status==0 落进 Retryable(0)=false，连接错误被静默放弃重试）；
//   - 其他错误 → true（视为传输层失败）。
//
// 需要排除额外业务哨兵时用 ClassifierWithNotRetryable；默认形态已覆盖
// breaker.ErrCircuitOpen 这一同模块组合陷阱，不需要消费方手工拼接分类器。
func Classifier() func(error) bool {
	return ClassifierWithNotRetryable()
}

// ClassifierWithNotRetryable 返回在 Classifier 判定之上**额外**排除指定哨兵
// （errors.Is 语义，含包装链）的分类器；nil 哨兵忽略。#377 的组合口：
//
//	cfg.Retryable = httpx.ClassifierWithNotRetryable(breaker.ErrCircuitOpen, ErrPermanent)
//
// breaker.ErrCircuitOpen 已由 Classifier 默认排除（重复传入无副作用），本口用于
// 消费方自己的「业务性终止哨兵」（鉴权失败、参数非法等——重试永远不会成功）。
// 哨兵判定先于 HTTP 状态码判定：即使 ErrCircuitOpen 被包进 *HTTPError（如
// 429 响应体里再撞闸），也按不可重试处理。
func ClassifierWithNotRetryable(sentinels ...error) func(error) bool {
	return func(err error) bool {
		if errors.Is(err, breaker.ErrCircuitOpen) {
			return false
		}
		for _, sentinel := range sentinels {
			if sentinel != nil && errors.Is(err, sentinel) {
				return false
			}
		}
		if !IsTransportRetryable(err) {
			return false
		}
		var he *HTTPError
		if errors.As(err, &he) {
			if he.Status == 0 {
				return true // 传输层失败：与其他错误同口径（#325）
			}
			return Retryable(he.Status)
		}
		return true
	}
}

// RetryAfterHint 返回可直接塞进 retry.Config.DelayHint 的建议提取函数：
// 从错误链读取 Retry-After 建议（HTTPError 的 hint 字段或 retryAfterCarrier），
// 未携带返回 ok=false 走计算退避。建议值仍受 Config.MaxDelay 封顶。
func RetryAfterHint() func(err error) (time.Duration, bool) {
	return func(err error) (time.Duration, bool) {
		d, ok := hint(err)
		if !ok {
			return 0, false
		}
		return d, true
	}
}
