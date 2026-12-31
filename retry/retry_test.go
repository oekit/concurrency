package retry

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestDoRetriesWithLinearBackoff(t *testing.T) {
	calls := 0
	start := time.Now()
	err := Do(context.Background(), Config{Attempts: 3, Delay: 10 * time.Millisecond, Linear: true}, func(attempt int) error {
		calls++
		if attempt < 3 {
			return errors.New("busy")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("期望成功，得到 %v", err)
	}
	if calls != 3 {
		t.Fatalf("期望调用 3 次，实际 %d", calls)
	}
	// 线性退避：第 1 次失败后 10ms + 第 2 次失败后 20ms
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Fatalf("退避未生效，耗时 %v", elapsed)
	}
}

func TestDoStopsOnNonRetryable(t *testing.T) {
	calls := 0
	sentinel := errors.New("fatal")
	err := Do(context.Background(), Config{Attempts: 5, Delay: time.Millisecond, Retryable: func(err error) bool {
		return !errors.Is(err, sentinel)
	}}, func(attempt int) error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("期望透传原错误，得到 %v", err)
	}
	if calls != 1 {
		t.Fatalf("不可重试错误应立即返回，实际调用 %d 次", calls)
	}
}

func TestDoReturnsLastErrorAfterExhausted(t *testing.T) {
	sentinel := errors.New("still busy")
	calls := 0
	err := Do(context.Background(), Config{Attempts: 3, Delay: time.Millisecond}, func(attempt int) error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) || calls != 3 {
		t.Fatalf("期望耗尽后返回最后错误（3 次调用），得到 %v / %d 次", err, calls)
	}
}

// TestDoContextCanceledDuringBackoff 取消感知确定性化：fn 首次调用即发信号，
// 取消方收到信号后才落 cancel——取消必然落在 1s 退避窗口内，不靠 sleep 猜时序。
func TestDoContextCanceledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	go func() {
		<-entered // fn 已进入第 1 次调用 ⇒ Do 随即进入 1s 退避等待
		cancel()
	}()
	start := time.Now()
	err := Do(ctx, Config{Attempts: 3, Delay: time.Second}, func(attempt int) error {
		if attempt == 1 {
			close(entered) // 仅首次关闭：取消必然早于任何退避定时器到期
		}
		return errors.New("busy")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 ctx 取消透传，得到 %v", err)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("退避未感知取消")
	}
}

func TestDoZeroConfigRunsOnce(t *testing.T) {
	calls := 0
	if err := Do(context.Background(), Config{}, func(attempt int) error { calls++; return nil }); err != nil {
		t.Fatalf("零值配置应执行一次成功：%v", err)
	}
	if calls != 1 {
		t.Fatalf("期望 1 次，实际 %d", calls)
	}
}

func TestPollConditionMetImmediately(t *testing.T) {
	err := Poll(context.Background(), 10*time.Millisecond, time.Second, func() (bool, error) {
		return true, nil
	})
	if err != nil {
		t.Fatalf("条件立即可达应成功：%v", err)
	}
}

func TestPollTimeout(t *testing.T) {
	err := Poll(context.Background(), 5*time.Millisecond, 30*time.Millisecond, func() (bool, error) {
		return false, nil
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("期望 ErrTimeout，得到 %v", err)
	}
}

func TestPollCondErrorAborts(t *testing.T) {
	sentinel := errors.New("db down")
	calls := 0
	err := Poll(context.Background(), 5*time.Millisecond, time.Second, func() (bool, error) {
		calls++
		return false, sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("cond 错误应立即透传，得到 %v", err)
	}
	if calls != 1 {
		t.Fatalf("cond 错误不应轮询第二次，实际 %d 次", calls)
	}
}

func TestPollEventuallyDone(t *testing.T) {
	n := 0
	err := Poll(context.Background(), 2*time.Millisecond, time.Second, func() (bool, error) {
		n++
		return n >= 3, nil
	})
	if err != nil || n != 3 {
		t.Fatalf("期望第 3 次达成，得到 err=%v n=%d", err, n)
	}
}

func TestDoExponentialBackoff(t *testing.T) {
	cfg := Config{Attempts: 4, Delay: 5 * time.Millisecond, Exponential: true}
	// 退避序列由公式面确定性钉住：5ms → 10ms → 20ms（backoff 即 Do 实跑同源）。
	// 不用分段墙钟做严格递增比较——并行 race 负载下调度抖动会把 5ms 段拉长到
	// 超过 10ms 段（实测 10.9ms vs 10.2ms，#551），退避公式本身没有坏。
	for _, tc := range []struct {
		attempt int
		want    time.Duration
	}{
		{1, 5 * time.Millisecond},
		{2, 10 * time.Millisecond},
		{3, 20 * time.Millisecond},
	} {
		if got := backoff(cfg, tc.attempt, errors.New("busy")); got != tc.want {
			t.Fatalf("第 %d 次失败后的退避 = %v，期望 %v（指数 5→10→20ms）", tc.attempt, got, tc.want)
		}
	}
	// 实跑面只断言「Do 真的等过退避」：三段合计 5+10+20 = 35ms，下界留负载余量。
	start := time.Now()
	err := Do(context.Background(), cfg, func(attempt int) error {
		if attempt < 4 {
			return errors.New("busy")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("期望成功，得到 %v", err)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("指数退避未生效：总耗时 %v，期望 ≥ 30ms（三段合计 35ms）", elapsed)
	}
}

func TestDoExponentialCappedByMaxDelay(t *testing.T) {
	start := time.Now()
	err := Do(context.Background(), Config{Attempts: 5, Delay: 10 * time.Millisecond, Exponential: true, MaxDelay: 15 * time.Millisecond}, func(attempt int) error {
		return errors.New("busy")
	})
	if err == nil {
		t.Fatal("期望最终失败")
	}
	// 10 + 15 + 15 + 15 ≈ 55ms；指数 10/20/40/80 被 MaxDelay=15 封顶后应显著小于全指数
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("MaxDelay 封顶未生效，耗时 %v", elapsed)
	}
}

func TestDoJitterAddsNoise(t *testing.T) {
	// Attempts=3 只产生 2 次退避等待（第 1、2 次失败后）；Delay=1ms + 向上抖动
	// [0,20ms) ⇒ 总耗时下界 2×1ms。原断言按 3 次等待取 3ms，定时器粒度下实测
	// 2.96ms 直接判红（#551）；下界按等待次数改正（≥ 2ms）。
	start := time.Now()
	_ = Do(context.Background(), Config{Attempts: 3, Delay: time.Millisecond, Jitter: 20 * time.Millisecond}, func(attempt int) error {
		return errors.New("busy")
	})
	if elapsed := time.Since(start); elapsed < 2*time.Millisecond {
		t.Fatalf("固定基线异常：%v（期望 ≥ 2ms = 2 次等待 × 1ms）", elapsed)
	}
}

func TestBackoffUnit(t *testing.T) {
	// 纯函数级验证，避免测试抖动
	cfg := Config{Delay: 10 * time.Millisecond, Exponential: true}
	if d := backoff(cfg, 1, nil); d != 10*time.Millisecond {
		t.Fatalf("attempt=1 期望 10ms，得到 %v", d)
	}
	if d := backoff(cfg, 3, nil); d != 40*time.Millisecond {
		t.Fatalf("attempt=3 期望 40ms，得到 %v", d)
	}
	cfg.MaxDelay = 25 * time.Millisecond
	if d := backoff(cfg, 3, nil); d != 25*time.Millisecond {
		t.Fatalf("MaxDelay 封顶期望 25ms，得到 %v", d)
	}
	cfg = Config{Delay: 10 * time.Millisecond, Linear: true}
	if d := backoff(cfg, 2, nil); d != 20*time.Millisecond {
		t.Fatalf("线性 attempt=2 期望 20ms，得到 %v", d)
	}
	cfg = Config{Delay: 10 * time.Millisecond, Jitter: 5 * time.Millisecond}
	for range 20 {
		d := backoff(cfg, 1, nil)
		if d < 10*time.Millisecond || d >= 15*time.Millisecond {
			t.Fatalf("抖动越界：%v", d)
		}
	}
}

// TestDo_DelayHintClampedByMaxDelay 钉住 #14：服务端退避建议优先于计算退避，
// 但仍受 MaxDelay 封顶。
func TestDo_DelayHintClampedByMaxDelay(t *testing.T) {
	cfg := Config{
		Attempts:    2,
		Exponential: true,
		Delay:       10 * time.Millisecond,
		MaxDelay:    20 * time.Millisecond,
		DelayHint: func(err error) (time.Duration, bool) {
			return 10 * time.Second, true // 服务端给小时级建议 → 钳到 MaxDelay
		},
	}
	start := time.Now()
	var lastErr error
	_ = Do(context.Background(), cfg, func(attempt int) error {
		lastErr = errors.New("hint-me")
		return lastErr
	})
	elapsed := time.Since(start)
	if elapsed > 200*time.Millisecond {
		t.Fatalf("hint should be clamped by MaxDelay, elapsed %v", elapsed)
	}
	if elapsed < 15*time.Millisecond {
		t.Fatalf("hint should win over computed backoff, elapsed %v", elapsed)
	}
}

// TestDo_DelayHintNotProvided_FallsBackToBackoff 钉住 ok=false 走计算退避。
func TestDo_DelayHintNotProvided_FallsBackToBackoff(t *testing.T) {
	cfg := Config{
		Attempts: 2,
		Delay:    30 * time.Millisecond,
		DelayHint: func(err error) (time.Duration, bool) {
			return 0, false
		},
	}
	start := time.Now()
	_ = Do(context.Background(), cfg, func(int) error { return errors.New("x") })
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Fatalf("fallback backoff not applied, elapsed %v", elapsed)
	}
}

// TestDo_JitterRatioBounded 钉住 JitterRatio：单边向上按当次 delay 比例抖动，
// 上界 delay*(1+ratio)；ratio 生效时固定 Jitter 不叠加。
func TestDo_JitterRatioBounded(t *testing.T) {
	cfg := Config{
		Attempts:    50, // 采样足量，全部落在固定 delay 上界内
		Delay:       5 * time.Millisecond,
		JitterRatio: 0.5,         // [5ms, 7.5ms)
		Jitter:      time.Second, // 若错误叠加会远超上界 → 用上界检出
	}
	start := time.Now()
	_ = Do(context.Background(), cfg, func(int) error { return errors.New("x") })
	elapsed := time.Since(start)
	// 50 次平均应落在 ~6.25ms/次 → 总 250-375ms；若固定 Jitter 叠加则为 50s+
	if elapsed > 2*time.Second {
		t.Fatalf("ratio jitter should replace fixed jitter, elapsed %v", elapsed)
	}
	if elapsed < 200*time.Millisecond {
		t.Fatalf("jitter floor too low, elapsed %v", elapsed)
	}
}

// TestDo_JitterRatioStaysAboveBase 钉住单边向上：不含向下抖动。
func TestDo_JitterRatioStaysAboveBase(t *testing.T) {
	cfg := Config{
		Attempts:    3,
		Delay:       20 * time.Millisecond,
		JitterRatio: 0.5,
	}
	start := time.Now()
	_ = Do(context.Background(), cfg, func(int) error { return errors.New("x") })
	// Attempts=3 → 2 次退避等待；单边向上 ⇒ ≥ 40ms（无向下抖动）
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("2 waits with 20ms base should be >= 40ms, got %v", elapsed)
	}
}

// ---- DoValue：#48「带返回值的重试」 ----

func TestDoValueReturnsValueOnFirstSuccess(t *testing.T) {
	calls := 0
	got, err := DoValue(context.Background(), Config{Attempts: 3, Delay: time.Millisecond},
		func(attempt int) (string, error) {
			calls++
			return "ok", nil
		})
	if err != nil {
		t.Fatalf("期望成功，得到 %v", err)
	}
	if got != "ok" {
		t.Fatalf("期望值 ok，实际 %q", got)
	}
	if calls != 1 {
		t.Fatalf("期望调用 1 次，实际 %d", calls)
	}
}

func TestDoValueRetriesAndReturnsSuccessfulValue(t *testing.T) {
	calls := 0
	got, err := DoValue(context.Background(), Config{Attempts: 3, Delay: time.Millisecond, Linear: true},
		func(attempt int) (int, error) {
			calls++
			if attempt < 3 {
				return 0, errors.New("busy")
			}
			return 42, nil
		})
	if err != nil {
		t.Fatalf("期望成功，得到 %v", err)
	}
	if got != 42 {
		t.Fatalf("期望值 42，实际 %d", got)
	}
	if calls != 3 {
		t.Fatalf("期望调用 3 次，实际 %d", calls)
	}
}

func TestDoValueReturnsZeroValueAfterExhausted(t *testing.T) {
	sentinel := errors.New("boom")
	got, err := DoValue(context.Background(), Config{Attempts: 2, Delay: time.Millisecond},
		func(attempt int) (string, error) {
			return "partial", sentinel
		})
	if !errors.Is(err, sentinel) {
		t.Fatalf("期望错误 %v，实际 %v", sentinel, err)
	}
	// 失败时必须返回**零值**——失败那次的中间结果不可用，返回它会诱导调用方误用
	if got != "" {
		t.Fatalf("失败时应返回零值，实际 %q", got)
	}
}

func TestDoValueStopsOnNonRetryable(t *testing.T) {
	calls := 0
	sentinel := errors.New("fatal")
	got, err := DoValue(context.Background(), Config{Attempts: 5, Delay: time.Millisecond,
		Retryable: func(err error) bool { return !errors.Is(err, sentinel) }},
		func(attempt int) (int, error) {
			calls++
			return 7, sentinel
		})
	if !errors.Is(err, sentinel) {
		t.Fatalf("期望错误 %v，实际 %v", sentinel, err)
	}
	if calls != 1 {
		t.Fatalf("不可重试错误应只调用 1 次，实际 %d", calls)
	}
	if got != 0 {
		t.Fatalf("失败时应返回零值，实际 %d", got)
	}
}

func TestDoValueDelayHintTakesPrecedence(t *testing.T) {
	// DelayHint 建议值应取代计算退避——这是 #48 点名的「自造那份往往只实现了
	// 指数退避+抖动」而丢掉的语义。DoValue 必须与 Do 一致地采信它。
	var hintUsed bool
	start := time.Now()
	_, err := DoValue(context.Background(), Config{
		Attempts:  2,
		Delay:     time.Hour, // 计算退避极长，若采信建议则应很快返回
		MaxDelay:  time.Second,
		DelayHint: func(error) (time.Duration, bool) { hintUsed = true; return 10 * time.Millisecond, true },
		Retryable: func(error) bool { return true },
	}, func(attempt int) (int, error) {
		if attempt == 1 {
			return 0, errors.New("rate limited")
		}
		return 1, nil
	})
	if err != nil {
		t.Fatalf("期望成功，得到 %v", err)
	}
	if !hintUsed {
		t.Fatalf("DelayHint 未被采信")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("未按 DelayHint 退避，耗时 %v", elapsed)
	}
}

// TestDoValueContextCanceledDuringBackoff 取消感知确定性化（同 TestDoContextCanceledDuringBackoff）：
// fn 首次调用发信号，取消方收到信号后落 cancel——取消必然落在 200ms 退避窗口内。
func TestDoValueContextCanceledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	go func() {
		<-entered // fn 已进入第 1 次调用 ⇒ DoValue 随即进入 200ms 退避等待
		cancel()
	}()
	got, err := DoValue(ctx, Config{Attempts: 5, Delay: 200 * time.Millisecond},
		func(attempt int) (string, error) {
			if attempt == 1 {
				close(entered) // 仅首次关闭：取消必然早于任何退避定时器到期
			}
			return "", errors.New("busy")
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 context.Canceled，实际 %v", err)
	}
	if got != "" {
		t.Fatalf("取消时应返回零值，实际 %q", got)
	}
}

func TestDoValueZeroConfigRunsOnce(t *testing.T) {
	calls := 0
	_, err := DoValue(context.Background(), Config{}, func(attempt int) (int, error) {
		calls++
		return 0, errors.New("x")
	})
	if err == nil {
		t.Fatalf("期望错误")
	}
	if calls != 1 {
		t.Fatalf("零值配置应只调用 1 次，实际 %d", calls)
	}
}

// TestDoAndDoValueParity 是「同一份实现」的关键证据：Do 委托给 DoValue，
// 因此两者的尝试次数、退避节奏、错误返回必须完全一致。
func TestDoAndDoValueParity(t *testing.T) {
	run := func(do func() error) (int, time.Duration, error) {
		calls := 0
		start := time.Now()
		err := do()
		return calls, time.Since(start), err
	}
	doCalls, doElapsed, doErr := run(func() error {
		return Do(context.Background(), Config{Attempts: 3, Delay: 10 * time.Millisecond, Linear: true},
			func(attempt int) error {
				return errors.New("busy")
			})
	})
	dvCalls, dvElapsed, dvErr := run(func() error {
		_, err := DoValue(context.Background(), Config{Attempts: 3, Delay: 10 * time.Millisecond, Linear: true},
			func(attempt int) (int, error) {
				return 0, errors.New("busy")
			})
		return err
	})
	if doCalls != dvCalls {
		t.Fatalf("尝试次数不一致：Do=%d DoValue=%d", doCalls, dvCalls)
	}
	if (doErr == nil) != (dvErr == nil) {
		t.Fatalf("错误返回不一致：Do=%v DoValue=%v", doErr, dvErr)
	}
	// 退避节奏：线性退避 10ms + 20ms = 30ms，两侧都应 ≥ 25ms
	if doElapsed < 25*time.Millisecond || dvElapsed < 25*time.Millisecond {
		t.Fatalf("退避未生效：Do=%v DoValue=%v", doElapsed, dvElapsed)
	}
}

// ---- #55：比例抖动在退避幅度为 0 时 panic ----

// TestBackoff_ZeroAmplitudeJitterDoesNotPanic 回归 #55：抖动幅度算成 0 时
// rand.Int63n(0) 直接 panic（库内 panic 逃逸到调用方，HTTP handler 被打断）。
// 覆盖 issue 列出的全部生产可达路径 + 一条溢出路径。
func TestBackoff_ZeroAmplitudeJitterDoesNotPanic(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"Delay 零值（未设）+ 比例抖动", Config{Attempts: 2, JitterRatio: 0.2}},
		{"Delay=0 + 比例抖动", Config{Attempts: 2, Delay: 0, JitterRatio: 0.2}},
		{"Delay=0 + 比例抖动 + 指数", Config{Attempts: 2, Delay: 0, JitterRatio: 0.2, Exponential: true}},
		{"Delay=0 + 比例抖动 + 线性", Config{Attempts: 2, Delay: 0, JitterRatio: 0.2, Linear: true}},
		{"Delay=1ns + 比例抖动（乘积截断为 0）", Config{Attempts: 2, Delay: time.Nanosecond, JitterRatio: 0.5}},
		{"Delay=0 + 固定抖动", Config{Attempts: 2, Delay: 0, Jitter: time.Millisecond}},
		{"DelayHint 返回 0 + 比例抖动", Config{Attempts: 2, Delay: time.Second, JitterRatio: 0.5,
			DelayHint: func(error) (time.Duration, bool) { return 0, true }}},
		{"幅度溢出 int64 + 比例抖动", Config{Attempts: 2, Delay: time.Duration(math.MaxInt64), JitterRatio: 1.0}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := backoff(c.cfg, 1, errors.New("busy"))
			if d < 0 {
				t.Fatalf("退避不应为负：%v", d)
			}
		})
	}
}

// TestDo_ZeroAmplitudeJitterDoesNotPanic 从公开 API 走一遍：panic 必须被
// 彻底消除（retry.Do 自身不做 recover，panic 会逃逸到调用方）。
func TestDo_ZeroAmplitudeJitterDoesNotPanic(t *testing.T) {
	cfg := Config{Attempts: 3, JitterRatio: 0.2} // 注意：Delay 未设 = 0
	err := Do(context.Background(), cfg, func(int) error { return errors.New("x") })
	if err == nil {
		t.Fatal("应返回最后一次错误")
	}
}

// TestBackoff_JitterStillAddsNoise 钉住「钳制不能把抖动整体掐掉」：
// 幅度正常的比例抖动必须真的加噪声，且仍在 [d, d*(1+ratio)] 内。
func TestBackoff_JitterStillAddsNoise(t *testing.T) {
	cfg := Config{Delay: 100 * time.Millisecond, JitterRatio: 0.5}
	seen := false
	for range 50 {
		d := backoff(cfg, 1, errors.New("busy"))
		if d < cfg.Delay || d > cfg.Delay*3/2 {
			t.Fatalf("退避越界：%v 不在 [%v, %v]", d, cfg.Delay, cfg.Delay*3/2)
		}
		if d != cfg.Delay {
			seen = true
		}
	}
	if !seen {
		t.Fatal("抖动未生效：50 次采样全部等于基准退避")
	}
}

// TestBackoff_FixedJitterStaysInRange 固定抖动的幅度口径不变：仍在 [d, d+Jitter)。
func TestBackoff_FixedJitterStaysInRange(t *testing.T) {
	cfg := Config{Delay: 100 * time.Millisecond, Jitter: 20 * time.Millisecond}
	for range 50 {
		d := backoff(cfg, 1, errors.New("busy"))
		if d < cfg.Delay || d > cfg.Delay+cfg.Jitter {
			t.Fatalf("退避越界：%v 不在 [%v, %v]", d, cfg.Delay, cfg.Delay+cfg.Jitter)
		}
	}
}

// TestBackoff_SaturatesInsteadOfOverflowing 退避 + 抖动不得回绕成负数：
// 负 duration 传给 time.After 会立刻返回，退避形同虚设。
func TestBackoff_SaturatesInsteadOfOverflowing(t *testing.T) {
	cfg := Config{Delay: time.Duration(math.MaxInt64), Jitter: time.Duration(math.MaxInt64)}
	d := backoff(cfg, 1, errors.New("busy"))
	if d < 0 {
		t.Fatalf("退避不应为负：%v", d)
	}
	if d != time.Duration(math.MaxInt64) {
		t.Fatalf("退避应饱和到 MaxInt64：%v", d)
	}
}

// ---- #128：导出计算面 Backoff / TotalBackoff（总退避预算 = 锁 TTL 覆盖重试窗口）----

// handBackoff / handTotalBackoff 是消费方手抄公式的独立复刻（zeus task
// executor 的 retryBackoff / totalBackoffSec 形态：指数退避 Delay*2^(attempt-1)、
// MaxDelay 封顶、Jitter=0）。刻意与库内实现不同构——库内公式一旦漂移（改基数、
// 改封顶语义、引入抖动），下面的表驱动等价性测试立即破裂：
// 漂移从「不可测」变「必测出」。
func handBackoff(delay, max time.Duration, attempt int) time.Duration {
	d := delay
	for i := 1; i < attempt; i++ {
		if max > 0 && d >= max {
			return max
		}
		d *= 2
	}
	if max > 0 && d > max {
		return max
	}
	return d
}

func handTotalBackoff(delay, max time.Duration, attempts int) time.Duration {
	var total time.Duration
	for i := 1; i < attempts; i++ {
		total += handBackoff(delay, max, i)
	}
	return total
}

// TestTotalBackoff_MatchesHandFormula 钉住「与手抄公式一致」：Jitter=0 的配置下
// 导出计算面与消费方手抄公式逐项等价、总和一致；want 手算绝对值再独立钉一层，
// 防止库内与手抄两侧一起漂。
func TestTotalBackoff_MatchesHandFormula(t *testing.T) {
	cases := []struct {
		name     string
		delay    time.Duration
		max      time.Duration
		attempts int
		want     time.Duration
	}{
		{"指数+封顶（下游 zeus 锚定形态）", 100 * time.Millisecond, 5 * time.Second, 6, 3100 * time.Millisecond},
		{"指数不封顶", 50 * time.Millisecond, 0, 8, 6350 * time.Millisecond},
		{"封顶极早触发", time.Second, 2 * time.Second, 10, 17 * time.Second},
		{"attempts<=1 无退避窗口", 100 * time.Millisecond, 5 * time.Second, 1, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := Config{Attempts: c.attempts, Delay: c.delay, MaxDelay: c.max, Exponential: true}
			for i := 1; i < c.attempts; i++ {
				if got, want := Backoff(cfg, i), handBackoff(c.delay, c.max, i); got != want {
					t.Fatalf("Backoff(attempt=%d) = %v，手抄公式 = %v", i, got, want)
				}
			}
			if got := TotalBackoff(cfg, c.attempts); got != c.want {
				t.Fatalf("TotalBackoff = %v，手算 = %v", got, c.want)
			}
			if got, want := TotalBackoff(cfg, c.attempts), handTotalBackoff(c.delay, c.max, c.attempts); got != want {
				t.Fatalf("TotalBackoff = %v，手抄公式总和 = %v", got, want)
			}
		})
	}

	// 线性/固定口径同样可预计算（手算独立钉住）
	if got := TotalBackoff(Config{Delay: 100 * time.Millisecond, Linear: true}, 4); got != 600*time.Millisecond {
		t.Fatalf("线性 TotalBackoff = %v，手算 600ms", got)
	}
	if got := TotalBackoff(Config{Delay: 300 * time.Millisecond}, 4); got != 900*time.Millisecond {
		t.Fatalf("固定 TotalBackoff = %v，手算 900ms", got)
	}
}

// TestBackoff_JitterCeilingIsUpperBound 钉住抖动口径 = 上限：返回值是实跑等待的
// 保守上界，Jitter=0 时即精确等待值。
func TestBackoff_JitterCeilingIsUpperBound(t *testing.T) {
	// 固定抖动：上界 = 计算值 + Jitter
	cfg := Config{Delay: 100 * time.Millisecond, Jitter: 20 * time.Millisecond}
	if got := Backoff(cfg, 1); got != 120*time.Millisecond {
		t.Fatalf("固定抖动上界 = %v，期望 120ms", got)
	}
	// 比例抖动：上界 = 计算值*(1+ratio)，且比例抖动优先于固定 Jitter
	cfg = Config{Delay: 100 * time.Millisecond, JitterRatio: 0.5, Jitter: time.Second}
	if got := Backoff(cfg, 1); got != 150*time.Millisecond {
		t.Fatalf("比例抖动上界 = %v，期望 150ms", got)
	}
	// 上界必须是真上界：实跑退避落在 [计算值, Backoff) 内
	cfg = Config{Attempts: 10, Delay: 5 * time.Millisecond, JitterRatio: 0.5}
	_ = Do(context.Background(), cfg, func(attempt int) error {
		d := backoff(cfg, attempt, errors.New("busy"))
		if d < 5*time.Millisecond || d >= Backoff(cfg, attempt) {
			t.Fatalf("实跑退避 %v 越出 [%v, %v)", d, 5*time.Millisecond, Backoff(cfg, attempt))
		}
		return errors.New("busy")
	})
}

// TestBackoffCeiling_SaturatesInsteadOfOverflowing 上界计算同样饱和不回绕：
// 负上界会把锁 TTL 预算算成负数。
func TestBackoffCeiling_SaturatesInsteadOfOverflowing(t *testing.T) {
	cfg := Config{Delay: time.Duration(math.MaxInt64), Jitter: time.Duration(math.MaxInt64)}
	if got := Backoff(cfg, 1); got != time.Duration(math.MaxInt64) {
		t.Fatalf("抖动上界应饱和到 MaxInt64，实际 %v", got)
	}
}

// TestTotalBackoff_SaturatesInsteadOfOverflowing 总窗口求和溢出与无界重试
// 均饱和返回 MaxInt64（无界窗口没有有限预算），不回绕为负。
func TestTotalBackoff_SaturatesInsteadOfOverflowing(t *testing.T) {
	if got := TotalBackoff(Config{Delay: time.Hour, Exponential: true}, 200); got != time.Duration(math.MaxInt64) {
		t.Fatalf("求和应饱和到 MaxInt64，实际 %v", got)
	}
	if got := TotalBackoff(Config{Delay: time.Hour, Exponential: true}, UnboundedAttempts); got != time.Duration(math.MaxInt64) {
		t.Fatalf("无界窗口应饱和到 MaxInt64，实际 %v", got)
	}
}

// TestDo_WaitsAlignWithBackoff 钉住「预计算与实跑同源」：实跑每段等待与
// Backoff 逐项对齐（不早于预计算、不显著超出），毫秒级实测防止两侧各活各的。
func TestDo_WaitsAlignWithBackoff(t *testing.T) {
	cfg := Config{Attempts: 5, Delay: 5 * time.Millisecond, MaxDelay: 20 * time.Millisecond, Exponential: true}
	var waits []time.Duration
	last := time.Now()
	_ = Do(context.Background(), cfg, func(attempt int) error {
		if attempt > 1 {
			waits = append(waits, time.Since(last))
		}
		last = time.Now()
		return errors.New("busy")
	})
	if len(waits) != 4 {
		t.Fatalf("期望 4 段退避，实际 %d", len(waits))
	}
	for i, w := range waits {
		want := Backoff(cfg, i+1) // 第 i+1 次失败后的退避
		if w < want-time.Millisecond {
			t.Fatalf("第 %d 段实测 %v 早于预计算 %v", i+1, w, want)
		}
		if w > want+300*time.Millisecond {
			t.Fatalf("第 %d 段实测 %v 远超预计算 %v（预计算与实跑不同源）", i+1, w, want)
		}
	}
}

// ---- #129：无界重试（Attempts < 0，直到 ctx 取消）----

// TestDoValue_UnboundedStopsOnContextCancel 钉住「ctx 取消即停」：无界重试
// 在退避等待中感知取消，立即返回 ctx.Err()，不再继续调用 fn。
// 取消确定性化：fn 第 3 次调用内落 cancel（单 goroutine，无需 atomic）——
// 其后的退避等待必须感知取消，调用次数恰好钉在 3。
func TestDoValue_UnboundedStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	start := time.Now()
	_, err := DoValue(ctx, Config{Attempts: UnboundedAttempts, Delay: 20 * time.Millisecond,
		MaxDelay: 50 * time.Millisecond, Exponential: true},
		func(attempt int) (string, error) {
			calls++
			if calls == 3 {
				cancel() // 第 3 次失败后落取消：其后的退避等待必须感知并停止
			}
			return "", errors.New("busy")
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 context.Canceled，实际 %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("取消后未及时返回：%v", elapsed)
	}
	if calls != 3 {
		t.Fatalf("无界重试应持续到取消为止且取消后不得再调用 fn，calls=%d, want 3", calls)
	}
}

// TestDoValue_UnboundedZeroDelayStopsOnContextCancel 钉住 Delay=0 忙等路径：
// 无退避等待也必须感知取消，否则无界重试在 ctx 取消后永远空转。
// 取消确定性化：fn 第 2 次调用内落 cancel——循环的下一轮 ctx 检查必须收口，
// 调用次数恰好钉在 2（主 goroutine 直跑，无 goroutine/超时兜底需求）。
func TestDoValue_UnboundedZeroDelayStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	_, err := DoValue(ctx, Config{Attempts: UnboundedAttempts}, // Delay=0：无退避忙等
		func(attempt int) (int, error) {
			calls++
			if calls == 2 {
				cancel() // 忙等路径必须逐轮感知取消，不得空转
			}
			return 0, errors.New("busy")
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("期望 context.Canceled，实际 %v", err)
	}
	if calls != 2 {
		t.Fatalf("取消后应立即停止忙等，calls=%d, want 2", calls)
	}
}

// TestDo_UnboundedRetriesUntilSuccess 钉住无界语义：不限次数，直到 fn 成功。
func TestDo_UnboundedRetriesUntilSuccess(t *testing.T) {
	calls := 0
	err := Do(context.Background(), Config{Attempts: UnboundedAttempts, Delay: time.Millisecond},
		func(attempt int) error {
			calls++
			if attempt < 6 {
				return errors.New("busy")
			}
			return nil
		})
	if err != nil || calls != 6 {
		t.Fatalf("期望第 6 次成功，得到 err=%v calls=%d", err, calls)
	}
}

// TestAttemptsBoundedSemanticsUnchanged 钉住边界：0/1 仍是只跑一次（零值配置
// 绝不变无界），无界只有负值一档（不限于常量本身）。
func TestAttemptsBoundedSemanticsUnchanged(t *testing.T) {
	for _, attempts := range []int{0, 1} {
		calls := 0
		_ = Do(context.Background(), Config{Attempts: attempts}, func(int) error {
			calls++
			return errors.New("x")
		})
		if calls != 1 {
			t.Fatalf("Attempts=%d 应只跑一次，实际 %d", attempts, calls)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	calls := 0
	err := Do(ctx, Config{Attempts: -7, Delay: time.Millisecond}, func(int) error {
		calls++
		return errors.New("x")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("负值 Attempts 应为无界直到 ctx 结束，实际 %v", err)
	}
	if calls < 2 {
		t.Fatalf("负值 Attempts 应多次重试，实际 %d", calls)
	}
}

// TestWait_CancelPrompt #272 回归：等待原语 NewTimer+Stop——取消即时返回
// ctx.Err()，且 timer 立即 Stop 释放；正常路径等满 d 返回 nil。
// 确定性化：Wait 跑在独立 goroutine，主 goroutine 同步落 cancel——无论取消
// 落在 Wait 进入 select 之前还是等待之中，都必须即时回 Canceled；
// 「即时」由 select 超时兜底（只允许出现在失败路径），不靠 sleep 猜时序。
func TestWait_CancelPrompt(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- Wait(ctx, 10*time.Second) }()
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("取消路径应返回 context.Canceled，got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("取消应即时返回（NewTimer+Stop 原语失效）")
	}
	if err := Wait(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("正常路径不应有错，got %v", err)
	}
}

// TestWait_NilContextNormalized #595 回归：Wait(nil, d) 按 Background 归一，
// 等满 d 返回 nil——同包 Do/DoValue/Poll 均已归一为 Background，唯 Wait 漏掉
// 归一，select 求值 ctx.Done() 时 nil 解引用 panic。
func TestWait_NilContextNormalized(t *testing.T) {
	if err := Wait(nil, time.Millisecond); err != nil { //nolint:staticcheck // SA1012 契约：nil ctx 按 Background 处理（#595 测试目标）
		t.Fatalf("Wait(nil, d) 应归一为 Background 并返回 nil，got %v", err)
	}
}

// TestSaturatedBackoff 饱和指数退避（#362 导出，原 async/supervise.go
// restartBackoff 的公式面用例随单源迁移至此）：指数翻倍封顶 / 固定档 /
// 立即档 / 直接封顶 / 溢出饱和。
func TestSaturatedBackoff(t *testing.T) {
	cases := []struct {
		name         string
		attempt      int
		initial, max time.Duration
		want         time.Duration
	}{
		{"第1次失败等初值", 1, time.Second, 30 * time.Second, time.Second},
		{"第2次翻倍", 2, time.Second, 30 * time.Second, 2 * time.Second},
		{"封顶", 10, time.Second, 30 * time.Second, 30 * time.Second},
		{"max<=0 固定档", 5, 500 * time.Millisecond, 0, 500 * time.Millisecond},
		{"initial<=0 立即档", 3, 0, time.Second, 0},
		{"initial<0 视为无退避", 3, -time.Second, time.Second, 0},
		{"initial>=max 直接封顶", 1, time.Minute, time.Second, time.Second},
		{"attempt<1 视为 1", 0, time.Second, 30 * time.Second, time.Second},
		{"attempt<1 负值同口径", -3, time.Second, 30 * time.Second, time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := SaturatedBackoff(tc.initial, tc.max, tc.attempt); got != tc.want {
				t.Fatalf("SaturatedBackoff(%v, %v, %d)=%v，want %v", tc.initial, tc.max, tc.attempt, got, tc.want)
			}
		})
	}
	// 溢出防护：再翻倍必溢出时取封顶值（真实等待只会更大），不回绕为负
	// （负等待 = 零等待，静默绕过退避；#283 护栏口径与 computedDelay 单源）
	if got := SaturatedBackoff(time.Hour, time.Duration(1<<62), 100); got != time.Duration(1<<62) {
		t.Fatalf("指数溢出应封顶为 max，got %v", got)
	}
	// 与 Config{Exponential: true} 实跑公式同源：maxDelay>0 时逐点等价于
	// Backoff（无抖动配置）的指数分支
	for _, tc := range []struct {
		initial, max time.Duration
		attempt      int
	}{
		{time.Second, 30 * time.Second, 1},
		{time.Second, 30 * time.Second, 2},
		{time.Second, 30 * time.Second, 10},
		{3 * time.Millisecond, 7 * time.Millisecond, 5},
	} {
		cfg := Config{Delay: tc.initial, Exponential: true, MaxDelay: tc.max}
		if got, want := SaturatedBackoff(tc.initial, tc.max, tc.attempt), Backoff(cfg, tc.attempt); got != want {
			t.Fatalf("SaturatedBackoff(%v, %v, %d)=%v 与 Backoff 同配置=%v 不等价",
				tc.initial, tc.max, tc.attempt, got, want)
		}
	}
}

// TestDoValue_CancelDuringBackoffReleasesTimer #272 行为面回归：退避等待期间
// 取消立即返回（此前 time.After 写法下 timer 挂到 delay 才释放、每轮新分配）。
// 连续多轮短退避 + 中途取消，验证语义与及时性；-race 下同时压 timer 生命周期。
func TestDoValue_CancelDuringBackoffReleasesTimer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	start := time.Now()
	_, err := DoValue(ctx, Config{
		Attempts: UnboundedAttempts,
		Delay:    20 * time.Millisecond,
	}, func(int) (struct{}, error) {
		attempts++
		if attempts == 3 {
			cancel()
		}
		return struct{}{}, errors.New("always fail")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("取消后应返回 context.Canceled，got %v", err)
	}
	if attempts != 3 {
		t.Fatalf("取消后不应再启动新一轮（attempts=%d）", attempts)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("取消应即时打断退避等待（耗时 %v）", elapsed)
	}
}

// TestPoll_NonPositiveIntervalPanics 非正间隔护栏（#292）：Wait 对非正
// 时长立即返回，Poll 会退化成对 cond 的忙轮询（实测 interval=0 时 200ms 约
// 113 万次调用）——与同包 Delay<0 的 #136 同口径，非法间隔当场暴露。
// 修复前 retry_test.go 的 Poll 用例全部是正值，零覆盖。
func TestPoll_NonPositiveIntervalPanics(t *testing.T) {
	for name, interval := range map[string]time.Duration{
		"zero":     0,
		"negative": -time.Second,
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("interval=%v 应 panic", interval)
				}
				msg, ok := r.(string)
				if !ok || !strings.Contains(msg, "interval") {
					t.Fatalf("panic 消息应点名 interval，got %v", r)
				}
			}()
			var calls int
			_ = Poll(context.Background(), interval, 50*time.Millisecond, func() (bool, error) {
				calls++
				return false, nil
			})
		})
	}
}

// TestPoll_PositiveIntervalBoundedCalls 正值间隔行为不变（护栏不误伤）：cond
// 调用次数与 interval/timeout 匹配的量级有界（本用例 ≤ 20 次）。
func TestPoll_PositiveIntervalBoundedCalls(t *testing.T) {
	var calls int
	err := Poll(context.Background(), 10*time.Millisecond, 100*time.Millisecond, func() (bool, error) {
		calls++
		return false, nil
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("err = %v，want ErrTimeout", err)
	}
	if calls > 20 {
		t.Fatalf("cond 被调用 %d 次（100ms/10ms 量级应 ≤ 20）——间隔被吞，忙轮询回归", calls)
	}
}
