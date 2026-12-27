package budget

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/oekit/pkg/timex/clocktest"
)

func newTestLedger() (*Ledger, *clocktest.FakeClock) {
	clk := clocktest.NewFakeClock(clocktest.TestEpoch())
	l := NewLedger(map[Dimension]int64{
		"bytes": 100,
		"calls": 5,
	}, WithClock(clk.Now))
	return l, clk
}

func TestConsume_WithinBudget(t *testing.T) {
	l, _ := newTestLedger()
	ref, err := l.Consume("bytes", 60, []byte("half"))
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if ref != 0 {
		t.Fatalf("successful consume should return zero Ref, got %d", ref)
	}
	if _, err = l.Consume("bytes", 40, []byte("rest")); err != nil {
		t.Fatalf("consume to cap: %v", err)
	}
	if _, err = l.Consume("bytes", 1, nil); !errors.Is(err, ErrOverBudget) {
		t.Fatalf("over-cap consume should return ErrOverBudget, got %v", err)
	}
}

func TestConsume_OverBudgetArchives(t *testing.T) {
	l, _ := newTestLedger()
	_, _ = l.Consume("bytes", 100, nil)

	content := []byte("full-original-output")
	ref, err := l.Consume("bytes", 250, content)
	if !errors.Is(err, ErrOverBudget) {
		t.Fatalf("err = %v, want ErrOverBudget", err)
	}
	if ref == 0 {
		t.Fatal("over-budget consume should return archive Ref")
	}
	got, ok := l.Get(ref)
	if !ok {
		t.Fatal("archived content not retrievable")
	}
	if string(got) != string(content) {
		t.Fatalf("archive content mismatch: %q", got)
	}
	// 超限不计入消耗（内容未通过预算框）
	ref2, err := l.Consume("bytes", 1, []byte("small"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatalf("budget should remain full, got %v", err)
	}
	_ = ref2
}

// TestConsume_ArchiveContentCopied 存档与调用方缓冲区不共享（#192）：
// 消费方复用同一缓冲区是常态（每请求一个 bytes.Buffer），入库即拷贝——
// Consume 返回后继续写这块内存不得污染存档（Get 侧本就拷贝，两侧口径对称）。
func TestConsume_ArchiveContentCopied(t *testing.T) {
	l, _ := newTestLedger()
	_, _ = l.Consume("bytes", 100, nil)

	buf := []byte("original-full-content")
	ref, err := l.Consume("bytes", 250, buf)
	if !errors.Is(err, ErrOverBudget) {
		t.Fatalf("err = %v, want ErrOverBudget", err)
	}

	// 调用方复用缓冲区继续写
	copy(buf, "OVERWRITTEN-XXXXX")

	got, ok := l.Get(ref)
	if !ok {
		t.Fatal("archived content not retrievable")
	}
	if string(got) != "original-full-content" {
		t.Fatalf("存档被调用方缓冲区篡改：got %q, want %q", got, "original-full-content")
	}
}

func TestConsume_UnknownDimensionUnlimited(t *testing.T) {
	l, _ := newTestLedger()
	for range 100 {
		if _, err := l.Consume("untracked", 1000, nil); err != nil {
			t.Fatalf("untracked dimension should be unlimited: %v", err)
		}
	}
}

func TestGet_UnknownRef(t *testing.T) {
	l, _ := newTestLedger()
	if _, ok := l.Get(Ref(999)); ok {
		t.Fatal("unknown ref should miss")
	}
}

func TestSweep_ByAge(t *testing.T) {
	l, clk := newTestLedger()
	_, _ = l.Consume("bytes", 100, nil) // 占满

	oldRef, err := l.Consume("bytes", 200, []byte("old"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatal("expected over budget")
	}
	clk.Advance(2 * time.Hour)
	newRef, err := l.Consume("bytes", 200, []byte("new"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatal("expected over budget")
	}

	if n := l.Sweep(time.Hour); n != 1 {
		t.Fatalf("swept %d entries, want 1", n)
	}
	if _, ok := l.Get(oldRef); ok {
		t.Fatal("old archive should be swept")
	}
	if got, ok := l.Get(newRef); !ok || string(got) != "new" {
		t.Fatal("fresh archive should survive sweep")
	}
}

func TestSweep_ZeroAge_SweepsAll(t *testing.T) {
	l, _ := newTestLedger()
	_, _ = l.Consume("bytes", 100, nil)
	ref, err := l.Consume("bytes", 50, []byte("x"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatal("expected over budget")
	}
	if n := l.Sweep(0); n != 1 {
		t.Fatalf("swept %d, want 1", n)
	}
	if _, ok := l.Get(ref); ok {
		t.Fatal("swept ref should miss")
	}
}

func TestConsume_NegativeAmount(t *testing.T) {
	l, _ := newTestLedger()
	if _, err := l.Consume("bytes", -1, nil); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("err = %v, want ErrInvalidAmount", err)
	}
}

func TestZeroCapDimension_AlwaysOver(t *testing.T) {
	l := NewLedger(map[Dimension]int64{"off": 0})
	if _, err := l.Consume("off", 1, []byte("x")); !errors.Is(err, ErrOverBudget) {
		t.Fatalf("zero cap should always over, got %v", err)
	}
}

// TestConsume_HugeAmountDoesNotOverflow 回归测试（#104）：判据曾是 int64 上的
// 先加后比 `used+n > cap` ⇒ n 接近 math.MaxInt64 时加法回绕成负数 ⇒ 判据恒为
// 「未超限」⇒ 该笔被**直接放行**且计数器被写成负数 ⇒ 此后该维度**永久**变成
// 「无限制」（连普通消耗都拦不住）。
func TestConsume_HugeAmountDoesNotOverflow(t *testing.T) {
	l, _ := newTestLedger()
	if _, err := l.Consume("bytes", 1, nil); err != nil {
		t.Fatalf("consume: %v", err)
	}

	ref, err := l.Consume("bytes", math.MaxInt64, []byte("huge"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatalf("huge amount should be rejected, got err=%v ref=%d", err, ref)
	}
	if ref == 0 {
		t.Fatal("over-budget consume should return archive Ref")
	}
	if got, ok := l.Get(ref); !ok || string(got) != "huge" {
		t.Fatal("archived content not retrievable")
	}

	// 计数器必须保持正值——变负即该维度永久失效。
	if used := l.Used("bytes"); used != 1 {
		t.Fatalf("used = %d, want 1（计数器被写成负数 ⇒ 该维度永久失效）", used)
	}
	// 预算仍然有效：后续任何消耗都应被拦下。
	if _, err := l.Consume("bytes", 1000, nil); !errors.Is(err, ErrOverBudget) {
		t.Fatalf("budget should still be enforced after overflow attempt, got %v", err)
	}
}

// TestConsume_UsedNeverExceedsCap 钉住「used 永不超过 cap」这条不变量：
// 判据改成不溢出的形式后，累加不可能越过 cap；而饱和钳制是第二道保险。
func TestConsume_UsedNeverExceedsCap(t *testing.T) {
	l, _ := newTestLedger()
	if _, err := l.Consume("bytes", 60, nil); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if _, err := l.Consume("bytes", 40, nil); err != nil {
		t.Fatalf("consume to cap: %v", err)
	}
	if got := l.Used("bytes"); got != 100 {
		t.Fatalf("used = %d, want 100", got)
	}
	// 超限的那笔不计入消耗。
	if _, err := l.Consume("bytes", 1, nil); !errors.Is(err, ErrOverBudget) {
		t.Fatalf("err = %v, want ErrOverBudget", err)
	}
	if got := l.Used("bytes"); got != 100 {
		t.Fatalf("used = %d, want 100（超限不计入消耗）", got)
	}
}

// TestUsed_ReflectsConsumption 钉住观测口：没有 Used，计数器异常只能靠
// 「突然所有请求都不再被拦」反推（#104）。
func TestUsed_ReflectsConsumption(t *testing.T) {
	l, _ := newTestLedger()
	if got := l.Used("bytes"); got != 0 {
		t.Fatalf("used = %d, want 0", got)
	}
	if _, err := l.Consume("bytes", 60, nil); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if got := l.Used("bytes"); got != 60 {
		t.Fatalf("used = %d, want 60", got)
	}
	if got := l.Used("unknown"); got != 0 {
		t.Fatalf("unknown dimension used = %d, want 0", got)
	}
}

// TestWithClock_NilKeepsDefaultClock 回归测试（#227）：WithClock(nil) 曾直接把
// nil 赋给 l.now，构造时静默通过，panic 延迟到两条最远的路径上——「预算首次被
// 打穿」的存档记账（Consume 超限分支取时钟盖入档时间）与任意一次 Sweep（无条件
// 先取时钟，空账也崩）。修复后 nil 等价不传，保留缺省 time.Now（与
// WithThrottleClock/WithBatchClock/WithShedderClock 三个兄弟选项同口径）。
func TestWithClock_NilKeepsDefaultClock(t *testing.T) {
	l := NewLedger(map[Dimension]int64{"bytes": 10}, WithClock(nil))

	// 超限记账路径：修复前在此 panic（nil 指针解引用）。
	ref, err := l.Consume("bytes", 100, []byte("over"))
	if !errors.Is(err, ErrOverBudget) {
		t.Fatalf("err = %v, want ErrOverBudget", err)
	}
	if ref == 0 {
		t.Fatal("over-budget consume should return archive Ref")
	}
	if got, ok := l.Get(ref); !ok || string(got) != "over" {
		t.Fatal("archived content not retrievable")
	}

	// Sweep 路径：修复前空账也先取时钟即崩。
	if n := l.Sweep(0); n != 1 {
		t.Fatalf("swept %d entries, want 1", n)
	}
}

// bareOptionRe 匹配裸 `Option` 类型声明（`type Option func(...)` / `type Option = ...`），
// 不误伤 XxxOption（词边界）与注释/字符串中的单词。
var bareOptionRe = regexp.MustCompile(`^type Option\s*(func|=|\[)`)

// TestNoBareOptionType 仓级命名门禁（#282）：AGENTS.md 硬规则「函数选项模式
// XxxOption（禁止裸 Option，多包 co-import 冲突）」——budget 曾是仓内 10 个
// Option 类型里唯一的裸名漏项（其余 9 包全用 XxxOption）。改名收口后本用例
// 扫全仓非测试 .go 源码钉住口径：再出现裸 `Option` 类型声明即失败。
// 与 pkg 仓 cache/pack/urlguard 三个裸 Option 的收尾门禁（pkg#355）同一手法。
func TestNoBareOptionType(t *testing.T) {
	root := "../.." // go test 的工作目录是包目录，仓库根在上两级
	var offenders []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", ".github", "testdata":
				return filepath.SkipAll
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(data), "\n") {
			if bareOptionRe.MatchString(line) {
				offenders = append(offenders, fmt.Sprintf("%s:%d: %s", path, i+1, line))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("扫描仓库失败: %v", err)
	}
	if len(offenders) > 0 {
		t.Fatalf("发现裸 `Option` 类型声明（违反 AGENTS.md「禁止裸 Option」，#282）：\n%s",
			strings.Join(offenders, "\n"))
	}
}

// TestNewLedger_NegativeCapPanics 回归测试（#560）：NewLedger 曾对负上限零校验——
// 超限判据 n > cap-used 在 cap<0 时对 n=0 也成立 ⇒ 零消耗被判 ErrOverBudget、
// 内容入档、占用 Ref 名额，而 Used 恒 0（账实分离）。对齐家族 fail-fast 口径：
// 构造期对 cap<0 panic；cap==0 是合法的「零配额」语义，保留。
func TestNewLedger_NegativeCapPanics(t *testing.T) {
	cases := []struct {
		name string
		caps map[Dimension]int64
	}{
		{"single-negative", map[Dimension]int64{"bytes": -5}},
		{"mixed-sign", map[Dimension]int64{"bytes": 10, "calls": -1}},
		{"negative-with-zero", map[Dimension]int64{"off": 0, "bad": -1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("NewLedger 对负上限必须 panic（配置错误启动即暴露）")
				}
			}()
			NewLedger(c.caps)
		})
	}
}

// TestConsume_ZeroCapZeroAmountNotOver 钉住 cap==0 的合法语义（#560 边界）：
// 零配额维度上 n=0 的零消耗仍不超限（不应入档），n>0 一律超限。
func TestConsume_ZeroCapZeroAmountNotOver(t *testing.T) {
	l := NewLedger(map[Dimension]int64{"off": 0})

	ref, err := l.Consume("off", 0, []byte("zero-cost-payload"))
	if err != nil || ref != 0 {
		t.Fatalf("零配额维度上 n=0 的零消耗不应超限：ref=%d err=%v", ref, err)
	}
	if used := l.Used("off"); used != 0 {
		t.Fatalf("used = %d, want 0", used)
	}
	if _, ok := l.Get(1); ok {
		t.Fatal("零消耗不应产生存档")
	}

	ref, err = l.Consume("off", 1, []byte("payload"))
	if !errors.Is(err, ErrOverBudget) || ref == 0 {
		t.Fatalf("零配额维度上的正消耗必须超限并入档：ref=%d err=%v", ref, err)
	}
}
