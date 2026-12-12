package async_test

import (
	"strings"
	"testing"

	"github.com/oekit/concurrency/async"
	pkgerrors "github.com/oekit/pkg/errors"
)

// TestPanicError_ErrorIncludesTypeSegment 钉 v0.49.0 的文案变更（#470 文案面）：
// Error() 文本**类型段恒在场**，且与 org 单源 pkg/errors.PanicError 逐字一致。
//
// 为什么单列：共享契约套件只要求「panic: 标记 + 值文本」（兼容载体的最小
// 承诺），类型段是本轮追加的更强承诺——必须有本仓专属用例钉住，否则把
// 类型段改回 %v 时套件仍全绿，破坏性变更会被静默回退。
func TestPanicError_ErrorIncludesTypeSegment(t *testing.T) {
	pe := &async.PanicError{Value: "boom"}
	if got, want := pe.Error(), "panic: string: boom"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	// 与 org 单源载体逐字一致（两族文案不再分叉——#470 指出的漂移形态）
	if got, want := pe.Error(), (&pkgerrors.PanicError{Value: "boom"}).Error(); got != want {
		t.Fatalf("async 文案 %q 与 pkg 单源文案 %q 不一致", got, want)
	}
	// 类型段取自 ValueType()（%T 口径单源），不是第二份规则
	if !strings.Contains(pe.Error(), pe.ValueType()) {
		t.Fatalf("Error() = %q 不含 ValueType() = %q", pe.Error(), pe.ValueType())
	}
	labeled := &async.PanicError{Value: 42, Task: "janitor"}
	if got, want := labeled.Error(), "task=janitor: panic: int: 42"; got != want {
		t.Fatalf("labeled Error() = %q, want %q", got, want)
	}
}

// TestPanicError_ErrorLegacy_KeepsOldText 钉兼容期出口：旧文案形态在 v0.50.0
// 前仍可达（一个 minor 的兼容期），且与 v0.49.0 之前的历史实现逐字一致。
func TestPanicError_ErrorLegacy_KeepsOldText(t *testing.T) {
	pe := &async.PanicError{Value: "boom"}
	if got, want := pe.ErrorLegacy(), "panic: boom"; got != want {
		t.Fatalf("ErrorLegacy() = %q, want %q", got, want)
	}
	labeled := &async.PanicError{Value: "boom", Task: "janitor"}
	if got, want := labeled.ErrorLegacy(), "task=janitor: panic: boom"; got != want {
		t.Fatalf("labeled ErrorLegacy() = %q, want %q", got, want)
	}
	// 旧形态**不得**含类型段——兼容期出口是旧文案的精确复刻，不是新文案的别名
	if strings.Contains(pe.ErrorLegacy(), pe.ValueType()) {
		t.Fatalf("ErrorLegacy() = %q 含类型段 %q——旧形态必须逐字复刻", pe.ErrorLegacy(), pe.ValueType())
	}
}
