package httpx

import (
	"time"

	"github.com/oekit/pkg/httpjson"
)

// ParseRetryAfter 解析 Retry-After 头值（#198）：delay-seconds 与 HTTP-date
// 双形态。规范实现单源在 pkg/httpjson.ParseRetryAfter（R7 双解析器收编：
// pkg 侧另有历史实现，曾与本包独立实现语义分叉），本入口保留既有导出名与
// 签名，只做薄委托——跨仓调用方零改动。
//
// 语义裁决（与 pkg 侧逐条一致，完整说明见 httpjson.ParseRetryAfter）：
//
//   - delay-seconds：非负整数，**含 "0"**，合法 → (0, true)，0 秒即立即重试
//     （RFC 7231 §7.1.1.1），与「未携带」必须可区分；
//   - HTTP-date：IMF-fixdate（必须）+ 废弃 RFC 850 / asctime（兼容），
//     延迟 = date - now；过去或恰为 now 的时刻钳 0 但 ok=true；
//   - 非法/缺失（空串、纯空白）→ (0, false)，调用方走计算退避；
//   - 负数秒数与折算 time.Duration 会溢出的超长秒数拒绝 → (0, false)
//     （不钳 0：负值/荒谬值属于坏值，不是「立即重试」建议）。
//
// 值先做 OWS 修剪（#26 口径）。钳制（MaxDelay 上限、可信上界取舍）仍由
// 调用方执行——本原语只负责「头值→时长 + presence」的忠实解析。now 供
// date 形态求差，常规调用传 time.Now()。
func ParseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	return httpjson.ParseRetryAfter(v, now)
}
