package async_test

// #470 的跨载体对拍：async.PanicError 与 org 收编单源 pkg/errors.PanicError
// 两族载体必须给出**逐字一致**的类型名——调用方拿到任一载体（或经 errors.As
// 互认后的另一族）读到的都是同一个类型名，不必为两种载体各写一次判定。

import (
	"errors"
	"fmt"
	"testing"

	"github.com/oekit/concurrency/async"
	pkgerrors "github.com/oekit/pkg/errors"
)

// valueTypeProbe 是类型名用例的探针（自定义 struct 类型）。
type valueTypeProbe struct{ Code string }

func TestPanicError_ValueType_CrossCarrierParity(t *testing.T) {
	cases := []struct {
		name  string
		value any
	}{
		{"string", "boom"},
		{"int", 42},
		{"struct", valueTypeProbe{Code: "x"}},
		{"error", errors.New("disk on fire")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			asyncCarrier := &async.PanicError{Value: tc.value}
			pkgCarrier := &pkgerrors.PanicError{Value: tc.value}
			want := fmt.Sprintf("%T", tc.value)
			if got := asyncCarrier.ValueType(); got != want {
				t.Fatalf("async 载体 ValueType() = %q, want %q", got, want)
			}
			if got := pkgCarrier.ValueType(); got != want {
				t.Fatalf("pkg 载体 ValueType() = %q, want %q", got, want)
			}
			if asyncCarrier.ValueType() != pkgCarrier.ValueType() {
				t.Fatalf("两族载体类型名不一致: async=%q pkg=%q",
					asyncCarrier.ValueType(), pkgCarrier.ValueType())
			}
		})
	}
}

func TestPanicError_ValueType_MatchesAsInteropCarrier(t *testing.T) {
	// 经 As 互认换成 pkg 载体后，类型名仍逐字一致——调用方拿到任一族载体
	// 读到的都是同一个类型名。
	asyncCarrier := &async.PanicError{Value: "boom"}
	var pkgCarrier *pkgerrors.PanicError
	if !errors.As(asyncCarrier, &pkgCarrier) {
		t.Fatal("errors.As 应能把 async 载体判成 pkg 载体")
	}
	if got, want := asyncCarrier.ValueType(), pkgCarrier.ValueType(); got != want {
		t.Fatalf("互认后两族类型名不一致: async=%q pkg=%q", got, want)
	}
}

func TestPanicError_ValueType_LabeledVariant(t *testing.T) {
	// Labeled 变体（带 Task 标签）同样给出类型名——标签不得影响类型面。
	labeled := &async.PanicError{Value: 42, Task: "worker-1"}
	if got, want := labeled.ValueType(), fmt.Sprintf("%T", 42); got != want {
		t.Fatalf("Labeled 载体 ValueType() = %q, want %q", got, want)
	}
}

func TestPanicError_ValueType_NilValue(t *testing.T) {
	// nil panic 值：类型名按 fmt 的 %T 口径为 "<nil>"（不 panic、不返回空串）。
	c := &async.PanicError{}
	if got, want := c.ValueType(), "<nil>"; got != want {
		t.Fatalf("ValueType() = %q, want %q", got, want)
	}
}
