package async

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitSignal 等一个「被触发」的信号（事件驱动）。
//
// 为什么不用轮询：panic handler 是在 **recover 之后**才被调用的，而被测 fn 的
// defer（close(done)）**先于** recover 执行 ⇒ 主协程从 <-done 醒来时，handler
// 很可能还没把消息写进 atomic.Value ⇒ 后面只能靠轮询兜底。
//
// 轮询兜底的代价是**硬超时窗口**：原先只给 1 秒，在 CI runner 负载高时（并发跑
// 多个 job、容器被抢占）就偶发红——2026-10-29 实测把一个**只改 README** 的 PR
// 无端挂起（重跑即绿）。
//
// ⇒ 改成事件驱动：handler 触发时 close 一个 channel ⇒ 用例等那个 channel
// ⇒ 没有「值还没写进去」的窗口，也不依赖调度快慢。
func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("等待 %s 超时（5s）", what)
	}
}

func TestGoSafe_NoPanic(t *testing.T) {
	ran := make(chan struct{})
	GoSafe(func() {
		close(ran)
	})
	waitSignal(t, ran, "fn 执行")
}

func TestGoSafe_PanicRecovered(t *testing.T) {
	// panic 必须被 recover，否则整个测试进程崩溃退出。
	// 事件驱动：recover 之后才会调 PanicHandler ⇒ 等 handler 触发即证明
	// 「goroutine 已跑 + panic 已被收编」（旧 50ms sleep 只是赌 goroutine 已调度）
	orig := panicHandler.Load()
	recovered := make(chan struct{})
	SetPanicHandler(PanicHandler(func(context.Context, any, []byte) { close(recovered) }))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	GoSafe(func() {
		panic("boom")
	})
	waitSignal(t, recovered, "recover 后的 panic handler")
	// 到达此行即说明进程未崩溃（recover 生效）
}

// TestGoSafeWithErrChannel_ClosedChannel 回归测试：调用方提前关闭 channel
// 且 fn panic 时，旧实现会在 defer 内二次 panic（send on closed channel）
// 直接崩溃进程；修复后必须吞掉并经 PanicHandler 记录。
func TestGoSafeWithErrChannel_ClosedChannel(t *testing.T) {
	orig := panicHandler.Load()
	// 命中 send-on-closed-channel 时发信号（buffered 1：handler 侧不阻塞不泄漏；
	// 首个 "boom" panic 也走 handler，条件不命中不发，故不能直接 close）
	logged := make(chan struct{}, 1)
	h := PanicHandler(func(ctx context.Context, r any, stack []byte) {
		// send-on-closed-channel 的 recover 值是 runtime error（#184 起
		// handler 收原始 r，不再是 "send to error channel: ..." 拼接消息）
		if err, ok := r.(error); ok && strings.Contains(err.Error(), "send on closed channel") {
			select {
			case logged <- struct{}{}:
			default:
			}
		}
	})
	SetPanicHandler(h)
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	ch := make(chan error, 1)
	close(ch)
	done := make(chan struct{})
	GoSafeWithErrChannel(ch, func() error {
		defer close(done)
		panic("boom")
	})
	<-done

	// send 的 recover 在 fn 返回后才跑：事件驱动等 handler 命中信号，
	// 超时只在失败路径
	select {
	case <-logged:
	case <-time.After(2 * time.Second):
		t.Error("expected send-on-closed-channel panic to be logged via PanicHandler")
	}
}

// TestGoSafeWithErrChannel_NormalPath 验证正常路径 err 与 panic 都进 channel。
func TestGoSafeWithErrChannel_NormalPath(t *testing.T) {
	ch := make(chan error, 2)

	GoSafeWithErrChannel(ch, func() error { return errors.New("task failed") })
	GoSafeWithErrChannel(ch, func() error { panic("task panic") })

	got := 0
	deadline := time.After(2 * time.Second)
	for got < 2 {
		select {
		case err := <-ch:
			if err == nil {
				t.Error("expected non-nil error")
			}
			got++
		case <-deadline:
			t.Fatalf("expected 2 errors, got %d", got)
		}
	}
}

// TestSetPanicHandler_NilHandler 回归：SetPanicHandler(nil) 后 GoSafe 的
// recover 闭包对 nil func 解引用产生二次 panic——defer 内的新 panic 不会
// 被同一个 defer 恢复，直接打死进程。
func TestSetPanicHandler_NilHandler(t *testing.T) {
	SetPanicHandler(nil)
	done := make(chan struct{})
	GoSafe(func() {
		defer close(done)
		panic("should be absorbed")
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("nil panic handler turned recoverable panic into process crash")
	}
}

// TestSetPanicHandler_HandlerPanics 回归：注入的 handler 自身 panic 时
// 同样必须被收编，不能击穿 GoSafe 的 recover 语义。
func TestSetPanicHandler_HandlerPanics(t *testing.T) {
	SetPanicHandler(func(ctx context.Context, r any, stack []byte) { panic("handler boom") })
	defer SetPanicHandler(nil)
	done := make(chan struct{})
	GoSafe(func() {
		defer close(done)
		panic("should be absorbed")
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("panicking handler crashed the process")
	}
}

func TestRunSafeLabeled_PanicMessage(t *testing.T) {
	orig := panicHandler.Load()
	var got atomic.Value
	SetPanicHandler(PanicHandler(func(ctx context.Context, r any, stack []byte) {
		got.Store(handlerEvent{task: TaskFromContext(ctx), r: r})
	}))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	RunSafeLabeled("batch-flush", func() {
		panic("boom")
	})
	ev, _ := got.Load().(handlerEvent)
	if ev.task != "batch-flush" || ev.r != "boom" {
		t.Fatalf("期望 task 标签经 ctx 携带 + 原始 r，得到 %+v", ev)
	}
}

func TestGoSafeLabeled_PanicMessage(t *testing.T) {
	orig := panicHandler.Load()
	var got atomic.Value
	stored := make(chan struct{})
	var once sync.Once
	SetPanicHandler(PanicHandler(func(ctx context.Context, r any, stack []byte) {
		got.Store(handlerEvent{task: TaskFromContext(ctx), r: r})
		once.Do(func() { close(stored) })
	}))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	GoSafeLabeled("janitor", func() {
		panic("kaboom")
	})
	// handler 在 recover 之后才被调用 ⇒ 等 handler 真的触发（事件驱动），
	// 而不是「等一个可能还没写进去的原子值」。
	waitSignal(t, stored, "panic handler 被调用")
	ev, ok := got.Load().(handlerEvent)
	if !ok || ev.task != "janitor" || ev.r != "kaboom" {
		t.Fatalf("panic handler 收到 %+v，期望 task=janitor 且 r=kaboom", ev)
	}
}

func TestRunSafeLabeled_EmptyTaskFallsBack(t *testing.T) {
	orig := panicHandler.Load()
	var got atomic.Value
	SetPanicHandler(PanicHandler(func(ctx context.Context, r any, stack []byte) {
		got.Store(handlerEvent{task: TaskFromContext(ctx), r: r})
	}))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	RunSafeLabeled("", func() { panic("plain") })
	ev, _ := got.Load().(handlerEvent)
	if ev.task != "" || ev.r != "plain" {
		t.Fatalf("空 task 应无标签，r 为原始值，得到 %+v", ev)
	}
}

// traceKey 用于断言 handler 收到的就是调用方的 ctx（值可取回，#184）。
type traceKey struct{}

func TestGoSafeWithContextLabeled(t *testing.T) {
	orig := panicHandler.Load()
	var got atomic.Value
	stored := make(chan struct{})
	var once sync.Once
	SetPanicHandler(PanicHandler(func(ctx context.Context, r any, stack []byte) {
		got.Store(handlerEvent{task: TaskFromContext(ctx), r: r, trace: ctx.Value(traceKey{})})
		once.Do(func() { close(stored) })
	}))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	parent := context.WithValue(context.Background(), traceKey{}, "req-42")
	GoSafeWithContextLabeled(parent, "heartbeat", func(ctx context.Context) {
		panic("hb-fail")
	})
	// handler 在 recover 之后才被调用 ⇒ 事件驱动等它触发（不再靠 1 秒轮询兜底）。
	waitSignal(t, stored, "panic handler 被调用")
	ev, ok := got.Load().(handlerEvent)
	if !ok || ev.task != "heartbeat" || ev.r != "hb-fail" {
		t.Fatalf("panic handler 收到 %+v，期望 task=heartbeat 且 r=hb-fail", ev)
	}
	if ev.trace != "req-42" {
		t.Fatalf("handler 的 ctx 应携带调用方 ctx 的值（trace=%v）", ev.trace)
	}
}

// handlerEvent 是 handler 侧捕获的一次汇报事件（#184 断言用）。
type handlerEvent struct {
	task  string
	r     any
	trace any
}

// TestPanicHandler_ReceivesCtx #184 主断言：带 ctx 的 spawn 家族，panic 汇报
// 必须把**调用方 ctx** 交给 handler（日志按请求聚合的依据），r 为 recover 原始值。
func TestPanicHandler_ReceivesCtx(t *testing.T) {
	orig := panicHandler.Load()
	var got atomic.Value
	stored := make(chan struct{})
	SetPanicHandler(PanicHandler(func(ctx context.Context, r any, stack []byte) {
		got.Store(handlerEvent{task: TaskFromContext(ctx), r: r, trace: ctx.Value(traceKey{})})
		close(stored)
	}))
	defer func() {
		if orig != nil {
			SetPanicHandler(*orig)
		}
	}()

	parent := context.WithValue(context.Background(), traceKey{}, "req-7")
	GoSafeWithContext(parent, func(ctx context.Context) error { panic("boom") })
	waitSignal(t, stored, "panic handler 被调用")
	ev, _ := got.Load().(handlerEvent)
	if ev.trace != "req-7" || ev.r != "boom" || ev.task != "" {
		t.Fatalf("handler 收到 %+v，期望 ctx 值透传、r=boom、无 task 标签", ev)
	}
}

// TestTaskFromContext withTask/TaskFromContext 的纯函数口径：nil ctx、空 task
// 原样、带标签可取回。
//
// nilCtx 故意经变量传 nil（而非字面量）：这里测的就是两个函数对 nil ctx 的
// 容错（handler 作者可能拿到 nil），staticcheck SA1012 只拦字面量传参。
func TestTaskFromContext(t *testing.T) {
	var nilCtx context.Context
	if TaskFromContext(nilCtx) != "" {
		t.Fatal("nil ctx 应返回空标签")
	}
	if got := TaskFromContext(context.Background()); got != "" {
		t.Fatalf("无标签 ctx 返回 %q，期望空", got)
	}
	ctx := withTask(context.Background(), "janitor")
	if got := TaskFromContext(ctx); got != "janitor" {
		t.Fatalf("带标签 ctx 返回 %q，期望 janitor", got)
	}
	if got := TaskFromContext(withTask(nilCtx, "")); got != "" {
		t.Fatalf("空 task 不应注入标签，得到 %q", got)
	}
}

// TestGoSafeWithErrChannel_PanicSendsPanicError #268 回归：panic 分支发送
// 统一收编载体 *PanicError（携带栈、errors.As 可辨），消费方
// （group.WaitGroupWrapper 的错误通道）能 errors.As 辨「panic 失败」——
// 此前裸 fmt.Errorf("panic: %v") 把 error 身份拍平成纯文本，与同文件其余
// 收编点口径分裂。
func TestGoSafeWithErrChannel_PanicSendsPanicError(t *testing.T) {
	sentinel := errors.New("boom-identity")
	ch := make(chan error, 1)
	GoSafeWithErrChannel(ch, func() error { panic(sentinel) })
	select {
	case err := <-ch:
		var pe *PanicError
		if !errors.As(err, &pe) {
			t.Fatalf("panic 分支应发送 *PanicError，得到 %T: %v", err, err)
		}
		if !errors.Is(err, sentinel) { // #267 起 error 身份经 Unwrap 全链透传
			t.Fatalf("error 身份应经 Unwrap 透传: %v", err)
		}
		if len(pe.Stack) == 0 {
			t.Fatal("PanicError 应携带栈")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("panic 结果未送达 channel")
	}
}
