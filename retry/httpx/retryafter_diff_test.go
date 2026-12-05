package httpx_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/oekit/concurrency/retry/httpx"
	"github.com/oekit/pkg/httpjson"
)

// TestParseRetryAfterDelegationParity 差分测试（R7 双解析器收编）：本包
// ParseRetryAfter 已是 pkg/httpjson.ParseRetryAfter 的薄委托，同一输入集合
// 两入口必须逐项一致——时长与 presence 都相同。输入覆盖语义裁决的全部面：
// 0 / 负数 / 溢出上界 / 三种 HTTP-date 形态 / 过去与未来时刻 / 非法 / 缺失 /
// OWS 修剪。任一项分叉即说明委托断链或 pkg 规范实现被改坏。
func TestParseRetryAfterDelegationParity(t *testing.T) {
	now := time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)
	imf := func(d time.Duration) string {
		return now.Add(d).UTC().Format(http.TimeFormat)
	}
	rfc850 := func(d time.Duration) string {
		return now.Add(d).Format(time.RFC850)
	}
	asctime := func(d time.Duration) string {
		return now.Add(d).Format(time.ANSIC)
	}

	inputs := []string{
		// delay-seconds：合法面（0 含在内）与坏值面。
		"0", "+0", "-0", "1", "120", "+45", "007", "  30  ",
		"-1", "-10", "1.5", "120s", "0x10", "1_000",
		"9223372036", "9223372037", "18446744074",
		"9999999999", "99999999999999999999999",

		// HTTP-date：IMF-fixdate / RFC 850 / asctime，未来、过去、恰为 now。
		imf(2 * time.Minute), imf(-time.Hour), imf(0),
		rfc850(30 * time.Second), rfc850(-30 * time.Second),
		asctime(90 * time.Second), asctime(-90 * time.Second),
		"Sunday, 08-Nov-26 08:01:00 CST",
		"Wed, 21 Oct 2026 07:28:00 GMT",

		// 非法 / 缺失 / OWS。
		"", " ", "   ", "soon", "GMT",
		"Wed, 32 Oct 2026 07:28:00 GMT",
		"Mon, 02 Jan 2006 15:04:05 UTC",
		"  " + imf(time.Minute) + "  ",
		"\t60\n",
	}

	for _, in := range inputs {
		wantD, wantOK := httpjson.ParseRetryAfter(in, now)
		gotD, gotOK := httpx.ParseRetryAfter(in, now)
		if gotD != wantD || gotOK != wantOK {
			t.Errorf("ParseRetryAfter(%q) = (%v, %v), pkg 单源 = (%v, %v)",
				in, gotD, gotOK, wantD, wantOK)
		}
	}
}

// TestParseRetryAfterDelegationParityAcrossNows 同一批 date 输入在不同 now
// 下两入口仍逐项一致（委托不缓存 now、不改写求差口径）。
func TestParseRetryAfterDelegationParityAcrossNows(t *testing.T) {
	date := "Wed, 21 Oct 2026 07:28:00 GMT"
	nows := []time.Time{
		time.Date(2026, 10, 21, 7, 28, 0, 0, time.UTC),
		time.Date(2026, 10, 21, 7, 27, 30, 0, time.UTC),
		time.Date(2026, 10, 21, 7, 30, 0, 0, time.UTC),
		time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)),
	}
	for _, now := range nows {
		wantD, wantOK := httpjson.ParseRetryAfter(date, now)
		gotD, gotOK := httpx.ParseRetryAfter(date, now)
		if gotD != wantD || gotOK != wantOK {
			t.Errorf("now=%v: httpx = (%v, %v), pkg = (%v, %v)",
				now, gotD, gotOK, wantD, wantOK)
		}
	}
}
