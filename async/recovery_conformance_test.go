package async_test

import (
	"context"
	"errors"
	"testing"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors/panictest"
)

// TestPanicErrorConformance 用 pkg 的共享契约套件钉住 concurrency/async.PanicError
// 对调用方的可观测语义。async 载体额外携带 Task 标签，但契约按调用方视角
// 验证：RunSafeErr（无标签）与 RunSafeRetLabeled（有标签）两条捕获路径都必须
// 满足与 pkg 规范载体相同的 error 身份/值身份/栈/As 判定契约。
func TestPanicErrorConformance(t *testing.T) {
	// 捕获路径会向 PanicHandler 汇报；静音默认 logger，避免契约测试刷屏。
	async.SetPanicHandler(func(context.Context, any, []byte) {})
	t.Cleanup(func() { async.SetPanicHandler(nil) })

	panictest.Run(t, panictest.Checks{
		Name: "concurrency/async.PanicError",
		Captures: []panictest.Capture{
			{
				Name: "RunSafeErr",
				Do: func(value any) error {
					return async.RunSafeErr(func() error {
						panic(value)
					})
				},
			},
			{
				// Labeled 变体的文案带 "task=<Task>: " 前缀，但 panic 值文本
				// 与 "panic:" 标记必须仍在——字符串匹配消费方零破坏。
				Name: "RunSafeRetLabeled",
				Do: func(value any) error {
					_, err := async.RunSafeRetLabeled("conformance", func() (struct{}, error) {
						panic(value)
					})
					return err
				},
			},
		},
		// NewPanicError(nil) 是「nil-Value 载体」历史语义；套件接受 nil
		// 返回与 nil-Value 载体两种既定处置。
		New: func(value any) error {
			return async.NewPanicError(value)
		},
		Value: func(err error) any {
			var pe *async.PanicError
			if errors.As(err, &pe) {
				return pe.Value
			}
			return nil
		},
		Stack: func(err error) string {
			var pe *async.PanicError
			if errors.As(err, &pe) {
				return string(pe.Stack)
			}
			return ""
		},
		As: func(err error) bool {
			var pe *async.PanicError
			return errors.As(err, &pe)
		},
	})
}
