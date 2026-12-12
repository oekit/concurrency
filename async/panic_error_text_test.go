package async_test

import (
	"reflect"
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

// TestPanicError_ErrorLegacy_Removed 钉 v0.51.0 的兼容期出口删除（concurrency#504）：
// ErrorLegacy() 的退役登记 remove 期限是 v0.50.0，v0.51.0 已按门禁契约
// 「删符号 + 删登记」完成退出 ⇒ 符号不得复活。
//
// 为什么用反射而不是直接调用：直接调用在符号还在时编译通过、符号删掉后
// **用例也一起编译失败** ⇒ 钉不住任何东西（符号一删，用例就消失，回归时
// 没人提醒）。反射断言「方法集里没有它」才在符号被复活时转红。
func TestPanicError_ErrorLegacy_Removed(t *testing.T) {
	if _, ok := reflect.TypeOf(&async.PanicError{}).MethodByName("ErrorLegacy"); ok {
		t.Fatal("*async.PanicError 仍有 ErrorLegacy 方法——兼容期出口已于 v0.51.0 按 remove 期限删除")
	}
}
