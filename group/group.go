package group

import (
	"github.com/oekit/concurrency/async"
)

// Group 收集多个 Actor（函数对）并并发执行。
// 当任意一个 Actor 返回时，所有其他 Actor 通过 interrupt 函数被中断。
// 零值可用。
//
// 典型用法：用于管理多个长期运行的 goroutine（HTTP server、gRPC server、信号监听等），
// 确保其中一个退出时，其他全部被通知停止。
//
//	g := &group.Group{}
//	g.Add(func() error { return httpServer.ListenAndServe() }, func(error) { httpServer.Close() })
//	g.Add(func() error { return grpcServer.Serve() }, func(error) { grpcServer.GracefulStop() })
//	g.Add(func() error { <-ctx.Done(); return nil }, func(error) {})
//	err := g.Run()
type Group struct {
	actors []actor
	// errs 是最近一次 Run 收齐的全部 Actor 错误（首个在前）——排空丢弃的
	// 那批错误的读面（#468）。Run 返回后由 All 读出。
	errs []error
}

// Add 注册一个 Actor（execute + interrupt 函数对）。
//
// execute: 实际执行的函数，应在 interrupt 被调用时返回。
// interrupt: 通知 execute 停止的函数，即使 execute 已返回也必须安全可调用。
func (g *Group) Add(execute func() error, interrupt func(error)) {
	g.actors = append(g.actors, actor{execute, interrupt})
}

// Run 并发执行所有 Actor。
// 当第一个 Actor 返回时，其 error 传递给所有其他 Actor 的 interrupt 函数。
// Run 阻塞直到所有 Actor 退出，返回第一个退出的 Actor 的 error。
//
// interrupt 是消费方提供的回调，逐个经 async.RunSafeLabeled 收编（#194）：
// 一个 interrupt 自身 panic 不得弃掉其余 Actor 的停机通知与排空等待
// （panic 只上报 PanicHandler，Run 继续走完停机流程）。
func (g *Group) Run() error {
	if len(g.actors) == 0 {
		return nil
	}

	errors := make(chan error, len(g.actors))
	for _, a := range g.actors {
		async.GoSafeWithErrChannel(errors, a.execute)
	}

	err := <-errors

	for _, a := range g.actors {
		async.RunSafeLabeled("group.interrupt", func() { a.interrupt(err) })
	}

	// 排空等待放 defer：即使 interrupt 环节未来引入意外 panic 路径，
	// Run 也保证等齐所有 Actor 再返回（不泄漏未通知、未等待的 goroutine）。
	//
	// 排空不再「读后即弃」（#468）：其余 Actor 的错误被聚合进 g.errs，
	// 由 All 读出——两台 server 同时 listen 失败（端口冲突 + 配置坏）
	// 时第二个错误此前永久消失，排障只能看到第一个。Run 的返回值仍是
	// 首个错误（逐字不变），排空语义（等齐不泄漏）也不变。
	defer func() {
		rest := make([]error, 0, cap(errors)-1)
		for i := 1; i < cap(errors); i++ {
			if e := <-errors; e != nil {
				rest = append(rest, e)
			}
		}
		all := make([]error, 0, len(rest)+1)
		if err != nil {
			all = append(all, err)
		}
		all = append(all, rest...)
		g.errs = all
	}()

	return err
}

// All 返回本次 Run 收齐的全部 Actor 错误（#468）：首个错误在前，其余是
// 排空路径上聚合回来的错误。
//
// Run 仍只返回**第一个**退出的 Actor 的 error（返回值逐字不变），其余
// 错误此前在排空路径里被读走即弃（无任何观测口）——两台 server 同时
// listen 失败时第二个错误永久消失，排障只能看到第一个。All 是那批错误
// 的读面：Run 返回后调用即可拿到全部错误，按需判别/上报。
//
// 语义边界：
//
//   - Run 尚未调用或正在调用中：All 返回 nil（数据未就绪）；
//   - Run 返回后：All 返回本次 Run 收齐的错误列表；
//   - Actor 正常返回（error == nil）不计入（nil 不是错误）；
//   - All 不改变 Run 的行为，也不需要额外调用；Group 零值可用。
//
// 并发：All 应在 Run 返回后调用（与 Run 同 goroutine 或在 Run 返回后
// 才开始的读面）——同一 Group 上并发 Run/All 没有意义。
func (g *Group) All() []error {
	return g.errs
}

type actor struct {
	execute   func() error
	interrupt func(error)
}
