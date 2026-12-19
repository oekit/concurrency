// picker_test.go —— 判据本体用例（自 goagent-kernel scheduling 随迁，concurrency#496）。
//
// 两类缺一不可：
//  1. 「好实现能过」的口径钉子——等权轮转、加权份额、确定性、重建不漂移；
//  2. 「坏实现会红」的牙齿——公平偏差上界判据必须打红饿死变异
//     （「开着绿」的用例不算钉住，teeth 由饿死变异提供）。
package fairness

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestPickerEqualWeightsRoundRobin(t *testing.T) {
	p, err := NewPicker(map[string]int{"node-a": 1, "node-b": 1, "node-c": 1})
	if err != nil {
		t.Fatal(err)
	}
	// 等权重：连续 3 轮必须严格轮转（公平判据最硬的形态）。
	want := []string{"node-a", "node-b", "node-c", "node-a", "node-b", "node-c"}
	got := make([]string, 0, len(want))
	for range len(want) {
		k := p.Pick()
		got = append(got, k)
		p.Record(k)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("等权重必须严格轮转：want %v got %v", want, got)
	}
	if p.MaxDebt() != 0 {
		t.Fatalf("轮转完成时落差必须为 0（实得 %v）", p.MaxDebt())
	}
}

func TestPickerWeightedShares(t *testing.T) {
	// 3:1 权重：9 次服务后应得 6.75/2.25 → 允许 ±1 的整数量化误差，
	// 但必须明显成比例（公平判据不是绝对等分）。
	p, err := NewPicker(map[string]int{"heavy": 3, "light": 1})
	if err != nil {
		t.Fatal(err)
	}
	for range 9 {
		k := p.Pick()
		p.Record(k)
	}
	s := p.Served()
	if s["heavy"] != 7 || s["light"] != 2 {
		t.Fatalf("3:1 权重 9 次服务应得 7/2（实得 %v）", s)
	}
	// 确定性：同一起点（零计数）两次构造，选择序列逐字相同。
	seq1, seq2 := make([]string, 0, 4), make([]string, 0, 4)
	pA, _ := NewPicker(map[string]int{"heavy": 3, "light": 1})
	pB, _ := NewPicker(map[string]int{"heavy": 3, "light": 1})
	for range 4 {
		k := pA.Pick()
		seq1 = append(seq1, k)
		pA.Record(k)
		k = pB.Pick()
		seq2 = append(seq2, k)
		pB.Record(k)
	}
	if !slices.Equal(seq1, seq2) {
		t.Fatalf("同状态两次构造的选择序列必须一致：%v vs %v", seq1, seq2)
	}
	// 换整份重建（带历史计数）：从 p 的落点继续，下一步与 p 自己的下一步一致。
	p2, err := NewPickerWithServed(map[string]int{"heavy": 3, "light": 1}, p.Served())
	if err != nil {
		t.Fatal(err)
	}
	if got, want := p2.Pick(), p.Pick(); got != want {
		t.Fatalf("带历史重建后选择漂移：want %s got %s", want, got)
	}
}

func TestPickerRejectsBadWeights(t *testing.T) {
	if _, err := NewPicker(nil); !errors.Is(err, ErrInvalidWeights) {
		t.Fatalf("空集必须报 ErrInvalidWeights（实得 %v）", err)
	}
	if _, err := NewPicker(map[string]int{"node-a": 0}); !errors.Is(err, ErrInvalidWeights) {
		t.Fatalf("零权重必须报 ErrInvalidWeights（实得 %v）", err)
	}
	if _, err := NewPicker(map[string]int{"node-a": 1, "node-b": -2}); !errors.Is(err, ErrInvalidWeights) {
		t.Fatalf("负权重必须报 ErrInvalidWeights（实得 %v）", err)
	}
	// 文案带具体键值（errors.Is 身份不走丢的前提下可诊断）。
	_, err := NewPicker(map[string]int{"node-a": 1, "node-b": -2})
	if !strings.Contains(err.Error(), "node-b") {
		t.Fatalf("错误文案必须点名违规键（实得 %v）", err)
	}
}

func TestPickerIgnoresUnknownRecord(t *testing.T) {
	p, _ := NewPicker(map[string]int{"node-a": 1, "node-b": 1})
	p.Record("ghost") // 未登记：忽略，不进计数、不 panic
	if got := p.Served(); got["ghost"] != 0 {
		t.Fatalf("未登记键不得进入计数（实得 %v）", got)
	}
}

// shareDeviationViolation 公平上界的判定口径（判据只有一份）：
// max(served/w) − min(served/w) ≤ 1，否则点名最高者与最低者。
// 参与者集合以**权重表**为准（账目里缺席 = 0 份——只遍历账目会让「从未
// 被服务」的参与者隐身，饿死变异正是靠这个洞漏判的）。返回违规描述
// （空串 = 通过）。
//
// 权重 ≥1 的整数权下，任何「Pick 即 Record」的完整轮转里，任一参与者的
// served/weight 与最高者的差恒 ≤ 1（贪心最欠者优先的常规界定；归纳：
// 每轮把 argmin 抬高 1/w_i ≤ 1，差值不会被放大）。
func shareDeviationViolation(served map[string]uint64, weights map[string]int) string {
	if len(weights) == 0 {
		return "权重表为空——判定失去前提"
	}
	bestRatio, worstRatio := -1.0, -1.0
	var bestKey, worstKey string
	for key, w := range weights {
		if w <= 0 {
			return fmt.Sprintf("参与者 %s 权重 %d ≤ 0——权重表不合法", key, w)
		}
		ratio := float64(served[key]) / float64(w)
		if bestRatio < 0 || ratio > bestRatio {
			bestRatio, bestKey = ratio, key
		}
		if worstRatio < 0 || ratio < worstRatio {
			worstRatio, worstKey = ratio, key
		}
	}
	if bestRatio-worstRatio > 1 {
		return fmt.Sprintf("公平偏差超上界：%s 每权重份已得 %.3f，%s 仅 %.3f（差 %.3f > 1）——后者被饿死",
			bestKey, bestRatio, worstKey, worstRatio, bestRatio-worstRatio)
	}
	return ""
}

// runFairRotation 跑 rounds 轮「Pick 即 Record」，返回 served 快照。
func runFairRotation(p *Picker, rounds int) map[string]uint64 {
	for range rounds {
		p.Record(p.Pick())
	}
	return p.Served()
}

// TestPickerShareDeviationBounded 混合权重下偏差上界恒成立，
// 且权重变更重建（携带 served）后公平性延续、序列确定。
func TestPickerShareDeviationBounded(t *testing.T) {
	weights := map[string]int{"alpha": 1, "beta": 2, "gamma": 5, "delta": 1}
	p, err := NewPicker(weights)
	if err != nil {
		t.Fatal(err)
	}
	served := runFairRotation(p, 500)
	if v := shareDeviationViolation(served, weights); v != "" {
		t.Fatalf("500 轮后 %s", v)
	}

	// 权重变更重建：携带 served，不重置账目——公平从原处继续。
	carried := p.Served()
	p2, err := NewPickerWithServed(weights, carried)
	if err != nil {
		t.Fatalf("带 served 重建失败: %v", err)
	}
	if got := p2.Served(); len(got) != len(carried) {
		t.Fatalf("重建后 served 快照不得丢失（%d → %d）", len(carried), len(got))
	}
	// 重建是确定性的：同权重同账目，序列从同一处继续。
	q, _ := NewPickerWithServed(weights, carried)
	for range 50 {
		a, b := p2.Pick(), q.Pick()
		if a != b {
			t.Fatalf("重建后选择不再确定：%s ≠ %s（同权重同账目）", a, b)
		}
		p2.Record(a)
		q.Record(b)
	}
	if v := shareDeviationViolation(p2.Served(), weights); v != "" {
		t.Fatalf("重建后 %s", v)
	}

	// 零轮次边界：初始全 0 账目也必须通过（差 0 ≤ 1）。
	fresh, _ := NewPicker(weights)
	if v := shareDeviationViolation(fresh.Served(), weights); v != "" {
		t.Fatalf("初始账目 %s", v)
	}
}

// starvationPicker 坏选择器：永远选第一个参与者——持续饿死其余各档。
type starvationPicker struct {
	keys   []string
	served map[string]uint64
}

func (s *starvationPicker) Pick() string { return s.keys[0] }

func (s *starvationPicker) Record(key string) { s.served[key]++ }

// TestFairShareJudgmentCatchesStarvation 套件牙齿：饿死变异必须被打红。
// 「开着绿」不算钉住——判据对最该拦的坏实现一声不吭就等于没有。
func TestFairShareJudgmentCatchesStarvation(t *testing.T) {
	keys := []string{"alpha", "beta"}
	bad := &starvationPicker{keys: keys, served: map[string]uint64{}}
	for range 100 {
		bad.Record(bad.Pick())
	}
	v := shareDeviationViolation(bad.served, map[string]int{"alpha": 1, "beta": 1})
	if v == "" {
		t.Fatal("饿死变异（alpha 独占 100 轮、beta 零服务）未被判定打红——判据没有牙齿")
	}
	t.Logf("饿死变异命中判据：%s", v)
}

// TestPickerWeightsCopyIsolatedFromCaller 构造期权重表拷贝：调用方事后改写
// 自己的 map 不得影响已建成的选择器——否则构造期的 0/负权重校验可被
// 事后绕过（Pick 除法失真），违反「构造后权重不可变」的包级不变量。
func TestPickerWeightsCopyIsolatedFromCaller(t *testing.T) {
	weights := map[string]int{"alpha": 1, "beta": 1}
	p, err := NewPicker(weights)
	if err != nil {
		t.Fatal(err)
	}
	weights["alpha"] = 0  // 事后改出 0 权
	weights["gamma"] = -3 // 事后加入负权新键
	for range 4 {
		k := p.Pick()
		if k == "gamma" {
			t.Fatalf("事后塞入的负权键 %q 不得被选中", k)
		}
		p.Record(k)
	}
	// alpha/beta 等权轮转不得被改写打断（若 weights 被共享，alpha 份额
	// 口径失真，4 轮后 alpha 会落后或领先 beta 超过 1 份）。
	snap := p.Served()
	if snap["alpha"] != 2 || snap["beta"] != 2 {
		t.Fatalf("等权轮转被调用方事后改写打断：%v", snap)
	}
}
