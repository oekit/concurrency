package retry

import "strings"

// idempotentMethods 是换实例重放安全门的方法集：RFC 9110 幂等方法
// （GET/HEAD/OPTIONS/PUT/DELETE）+ TRACE。
//
// # 矩阵契约（2026-12-01 弹性族审计条目 4 收编单源）
//
// httpx 的 idempotentForRetry 与 nns-endpoint 的 methodIdempotent 各持一份
// 同集判定、靠注释互指维持一致——这是安全语义（#129 的教训：POST 空 body
// 的「无 body 即幂等」兜底被删，因为副作用在方法+路径上，5xx 或「请求已
// 到达、响应超时」下跨实例重放会重复扣款/重复下单），任何一侧增删方法
// （如 RFC 9110 后续的 QUERY 语义）都必须两侧同步，否则出现「httpx 不重放
// 而 nns-endpoint 换实例重放」的分叉。收编后集合只有一份，两仓薄委托。
func IdempotentMethod(method string) bool {
	switch strings.ToUpper(method) {
	case "GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE":
		return true
	default:
		return false
	}
}
