package syncx

import (
	"context"
	"testing"
)

func TestKeyedGate_LenCountsSlots(t *testing.T) {
	g := NewKeyedGate(2)
	if g.Len() != 0 {
		t.Fatalf("初始 Len() = %d，期望 0", g.Len())
	}
	release, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatalf("Acquire 报错：%v", err)
	}
	if g.Len() != 1 {
		t.Fatalf("Acquire 后 Len() = %d，期望 1", g.Len())
	}
	release()
	_ = release
}

func TestKeyedGate_DeleteOnlyWhenIdle(t *testing.T) {
	g := NewKeyedGate(2)
	release, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatalf("Acquire 报错：%v", err)
	}
	if g.Delete("a") {
		t.Fatal("持有者未归还时 Delete 应返回 false")
	}
	release()
	if !g.Delete("a") {
		t.Fatal("空闲档位应可删除")
	}
	if g.Len() != 0 {
		t.Fatalf("删除后 Len() = %d，期望 0", g.Len())
	}
	// 删除后同键可重建
	release2, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatalf("重建 Acquire 报错：%v", err)
	}
	if g.Len() != 1 {
		t.Fatalf("重建后 Len() = %d，期望 1", g.Len())
	}
	release2()
}

func TestKeyedGate_DeleteUnknownKey(t *testing.T) {
	g := NewKeyedGate(2)
	if g.Delete("nope") {
		t.Fatal("不存在的键 Delete 应返回 false")
	}
}

func TestKeyedGate_UnlimitedHasNoSlots(t *testing.T) {
	g := NewKeyedGate(0)
	release, err := g.Acquire(context.Background(), "a")
	if err != nil {
		t.Fatalf("Acquire 报错：%v", err)
	}
	if g.Len() != 0 {
		t.Fatalf("不限额档位不建槽位，Len() = %d，期望 0", g.Len())
	}
	if g.Delete("a") {
		t.Fatal("不限额档位没有可删的槽位")
	}
	release()
}
