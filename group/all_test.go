package group

import (
	"errors"
	"testing"
)

func TestGroup_AllCollectsEveryError(t *testing.T) {
	errA := errors.New("port in use")
	errB := errors.New("bad config")
	g := &Group{}
	g.Add(func() error { return errA }, func(error) {})
	g.Add(func() error { return errB }, func(error) {})

	first := g.Run()
	if first == nil {
		t.Fatal("Run 应返回首个错误")
	}
	all := g.All()
	if len(all) != 2 {
		t.Fatalf("All() 长度 = %d，期望 2（%+v）", len(all), all)
	}
	seen := map[error]bool{}
	for _, e := range all {
		seen[e] = true
	}
	if !seen[errA] || !seen[errB] {
		t.Fatalf("All() 未收齐两个错误：%+v", all)
	}
	if !errors.Is(first, errA) && !errors.Is(first, errB) {
		t.Fatalf("Run 返回值应是首个错误之一，实际 %v", first)
	}
}

func TestGroup_AllNilBeforeRun(t *testing.T) {
	g := &Group{}
	if got := g.All(); got != nil {
		t.Fatalf("Run 之前 All() 应为 nil，实际 %+v", got)
	}
}

func TestGroup_AllIgnoresNilActorErrors(t *testing.T) {
	errA := errors.New("boom")
	g := &Group{}
	g.Add(func() error { return nil }, func(error) {})
	g.Add(func() error { return errA }, func(error) {})

	_ = g.Run()
	all := g.All()
	if len(all) != 1 {
		t.Fatalf("All() 长度 = %d，期望 1（nil 不算错误）：%+v", len(all), all)
	}
	if !errors.Is(all[0], errA) {
		t.Fatalf("All() 内容不符：%+v", all)
	}
}
