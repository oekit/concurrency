package async_test

import (
	"errors"
	"testing"

	pkgerrors "github.com/oekit/pkg/errors"

	"github.com/oekit/concurrency/async"
)

// TestPanicError_AsPkgPanicError 验证两个 panic 收编载体的单向互认：
// errors.As 能把 *async.PanicError 判成 *pkgerrors.PanicError。
func TestPanicError_AsPkgPanicError(t *testing.T) {
	pe := async.NewPanicError("boom")
	var target *pkgerrors.PanicError
	if !errors.As(pe, &target) {
		t.Fatal("errors.As 未能把 *async.PanicError 判成 *pkgerrors.PanicError")
	}
	if target.Value != "boom" {
		t.Fatalf("转换后 panic 值丢失：%v", target.Value)
	}
	if len(target.Stack) == 0 {
		t.Fatal("转换后栈丢失")
	}
}

// otherErr 与 panic 收编载体无关的错误类型（errors.As 的「不命中」用例）。
type otherErr struct{ error }

// TestPanicError_AsUnrelatedTargetNotMatched 未命中时必须返回 false
// （errors.As 契约：As 不得把 target 改成不匹配的值）。
func TestPanicError_AsUnrelatedTargetNotMatched(t *testing.T) {
	pe := async.NewPanicError("boom")
	var target *otherErr
	if errors.As(pe, &target) {
		t.Fatal("不应命中")
	}
	if target != nil {
		t.Fatalf("未命中时 target 被改写：%v", target)
	}
}

// TestPanicError_AsKeepsErrorIdentity 互认不得破坏错误身份链：
// panic 值本身是 error 时，errors.Is 仍能穿透到原始错误。
func TestPanicError_AsKeepsErrorIdentity(t *testing.T) {
	sentinel := errors.New("business")
	pe := async.NewPanicError(sentinel)
	if !errors.Is(pe, sentinel) {
		t.Fatal("panic 收编后错误身份丢了")
	}
	var target *pkgerrors.PanicError
	if !errors.As(pe, &target) {
		t.Fatal("errors.As 未能互认")
	}
	if !errors.Is(target, sentinel) {
		t.Fatal("互认后错误身份丢了")
	}
}
