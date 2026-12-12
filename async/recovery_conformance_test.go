package async_test

// #450 的钉子：panic → 调用方可观测的**交付面共 8 个**，本套件必须全钉。
//
// 此前只注册了两条捕获（RunSafeErr / RunSafeRetLabeled），套件自称「任一侧
// 漂移立即单仓红」却只覆盖 2/8 的面；且 Labeled 路径的前缀存在性零断言
// （丢标签回归全绿）、汇报侧（PanicHandler 收到的 task 与原始值）零断言。
//
// 本文件补齐：
//   - Captures 补 6 面：RunSafeRet / Runner.RunSafeErr / RunSafeRetWith /
//     Spawn / Supervise / GoSafeWithErrChannel ⇒ 8/8；
//   - 套件外补两条子测试：Labeled 路径的 pe.Task 与 task= 前缀断言、汇报侧的
//     TaskFromContext(ctx) 与原始 panic 值断言。

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/pkg/errors/panictest"
)

// TestPanicErrorConformance 用 pkg 的共享契约套件钉住 concurrency/async.PanicError
// 对调用方的可观测语义。async 载体额外携带 Task 标签，但契约按调用方视角
// 验证：全部 **8 个**捕获路径（RunSafeErr / RunSafeRet / RunSafeRetLabeled /
// Runner.RunSafeErr / RunSafeRetWith / Spawn / Supervise / GoSafeWithErrChannel）
// 都必须满足与 pkg 规范载体相同的 error 身份/值身份/栈/As 判定契约。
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
				// 同步返回型（值 + error）交付面：panic 收编进 error 返回值。
				Name: "RunSafeRet",
				Do: func(value any) error {
					_, err := async.RunSafeRet(func() (struct{}, error) {
						panic(value)
					})
					return err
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
			{
				// Runner 实例面：与包级函数同契约，只是汇报走实例 handler。
				Name: "Runner.RunSafeErr",
				Do: func(value any) error {
					return async.Runner{}.RunSafeErr(func() error {
						panic(value)
					})
				},
			},
			{
				// Runner + 返回值面（RunSafeRetWith）。
				Name: "RunSafeRetWith",
				Do: func(value any) error {
					_, err := async.RunSafeRetWith(async.Runner{}, func() (struct{}, error) {
						panic(value)
					})
					return err
				},
			},
			{
				// 旁路任务面：panic 经 Handle.Wait 的 err 交付。
				Name: "Spawn",
				Do: func(value any) error {
					h := async.Spawn(context.Background(), "conformance",
						func(ctx context.Context) (struct{}, error) {
							panic(value)
						})
					_, err := h.Wait(context.Background())
					return err
				},
			},
			{
				// 监督面：整轮 panic 被收编成错误，放弃重启时的 cause 即交付面。
				Name: "Supervise",
				Do: func(value any) error {
					var cause error
					sup := async.Supervise(context.Background(),
						func(ctx context.Context) error {
							panic(value)
						},
						async.WithTask("conformance"),
						async.WithMaxConsecutiveFailures(1),
						async.WithOnGiveUp(func(c error) { cause = c }),
					)
					_ = sup.Wait()
					if cause == nil {
						// give-up 未触发时退回监督的结束原因（两者都必须是收编载体）
						return sup.Err()
					}
					return cause
				},
			},
			{
				// channel 载体面：panic 经 GoSafeWithErrChannel 的错误通道交付
				// （#268 起是收编载体，不是 fmt.Errorf 拍平的纯文本）。
				Name: "GoSafeWithErrChannel",
				Do: func(value any) error {
					ch := make(chan error, 1)
					async.GoSafeWithErrChannel(ch, func() error {
						panic(value)
					})
					select {
					case err := <-ch:
						return err
					case <-time.After(2 * time.Second):
						return errors.New("GoSafeWithErrChannel 未在 2s 内交付 panic")
					}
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
		// 类型段承诺（v0.49.0 起，#470 文案面）：本仓载体的 Error() 文本恒含
		// panic 值类型（%T），与 org 单源 pkg/errors.PanicError 逐字一致——
		// 声明后由共享契约套件逐条捕获路径断言，类型段被改回 %v 即套件转红。
		TextIncludesType: true,
		// 类型信息读取面（#470）：本仓载体提供 ValueType()，口径与 org 收编
		// 单源同源（%T），且穿透 %w 包装保持一致——由共享契约套件断言。
		ValueType: func(err error) string {
			var pe *async.PanicError
			if errors.As(err, &pe) {
				return pe.ValueType()
			}
			return ""
		},
	})
}

// TestPanicErrorLabeled_TaskAndPrefix 钉 #450 的第二项：Labeled 路径的
// **任务标签必须真的落在载体上**（pe.Task）且 Error() 带 task= 前缀。
//
// 为什么单列：套件的通用断言只看「panic: 标记 + 值文本」——把
// RunSafeRetLabeled 回归成 globalReport(ctx, "")（丢标签）后 Error() 退化为
// 无前缀文案，通用断言仍全绿，而 #184 的结构化聚合面（TaskFromContext /
// pe.Task）静默失效——按 task 聚合告警的接线无声断掉。
func TestPanicErrorLabeled_TaskAndPrefix(t *testing.T) {
	async.SetPanicHandler(func(context.Context, any, []byte) {})
	t.Cleanup(func() { async.SetPanicHandler(nil) })

	_, err := async.RunSafeRetLabeled("conformance", func() (struct{}, error) {
		panic("boom")
	})
	if err == nil {
		t.Fatal("panic 必须被收编成 error")
	}
	var pe *async.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("err = %v, want *async.PanicError", err)
	}
	if pe.Task != "conformance" {
		t.Fatalf("pe.Task = %q, want conformance（标签丢失 ⇒ 按 task 聚合的面静默失效）", pe.Task)
	}
	if !strings.Contains(err.Error(), "task=conformance") {
		t.Fatalf("Error() = %q, want 含 task=conformance 前缀", err.Error())
	}
}

// TestPanicError_ReportSide_TaskAndValue 钉 #450 的第三项：**汇报侧**（PanicHandler
// 收到的 ctx 与原始 panic 值）必须可观测——此前测试里的静音 handler 把这一面
// 完全屏蔽，零断言。
//
// 断言：handler 收到的 ctx 里 TaskFromContext(ctx) == 任务标签；收到的原始值
// 与 panic 进去的值同一（不是被拍平的文本）。
func TestPanicError_ReportSide_TaskAndValue(t *testing.T) {
	type report struct {
		task  string
		value any
	}
	got := make(chan report, 1)
	async.SetPanicHandler(func(ctx context.Context, r any, stack []byte) {
		got <- report{task: async.TaskFromContext(ctx), value: r}
	})
	t.Cleanup(func() { async.SetPanicHandler(nil) })

	async.RunSafeLabeled("conformance-report", func() {
		panic("boom-value")
	})

	select {
	case r := <-got:
		if r.task != "conformance-report" {
			t.Fatalf("汇报 ctx 的 task = %q, want conformance-report", r.task)
		}
		if s, ok := r.value.(string); !ok || s != "boom-value" {
			t.Fatalf("汇报的原始值 = %#v, want string boom-value", r.value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("2s 内未收到 panic 汇报")
	}
}
