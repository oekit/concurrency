package ratelimit

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestRealert_AlertConcurrentSameKey_NoRace 并发对同一 key 调 Alert：
// 每次调用返回的 count 必须是本次自增时的锁内快照（并发下严格单调递增，
// 不会混入别 goroutine 之后的自增），且最终 Count 等于全部事件数。
//
// 旧实现解锁后才 return st.count，与并发 Alert 的 st.count++ 构成 data race
// （-race 下必红），返回值也可能被其他 goroutine 污染。
func TestRealert_AlertConcurrentSameKey_NoRace(t *testing.T) {
	r := NewRealert[string](time.Hour) // 窗口内只放行首报，放大同 key 竞争
	const (
		workers = 16
		iters   = 5000
	)

	var wg sync.WaitGroup
	errs := make(chan string, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			prev := 0
			for i := 0; i < iters; i++ {
				count, _ := r.Alert("k")
				if count <= prev {
					errs <- "同 goroutine 的 Alert 返回值应严格递增: got " + strconv.Itoa(count) + " after " + strconv.Itoa(prev)
					return
				}
				prev = count
			}
		}()
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Error(msg)
	}
	if got, want := r.Count("k"), workers*iters; got != want {
		t.Fatalf("Count 应为全部事件数: got %d want %d", got, want)
	}
}
