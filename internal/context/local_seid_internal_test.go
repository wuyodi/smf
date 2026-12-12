package context

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestReserveLocalSEIDDoesNotReusePersistedOrConcurrentIDs(t *testing.T) {
	before := atomic.LoadUint64(&smfContext.LocalSEIDCount)
	t.Cleanup(func() { atomic.StoreUint64(&smfContext.LocalSEIDCount, before) })
	atomic.StoreUint64(&smfContext.LocalSEIDCount, 0)
	ReserveLocalSEID(64)
	var wg sync.WaitGroup
	ids := make(chan uint64, 64)
	for range 64 {
		wg.Go(func() { ReserveLocalSEID(32); ids <- AllocateLocalSEID() })
	}
	wg.Wait()
	close(ids)
	seen := make(map[uint64]bool)
	for id := range ids {
		if id <= 64 || seen[id] {
			t.Fatalf("reused SEID %d", id)
		}
		seen[id] = true
	}
	if got := AllocateLocalSEID(); got != 129 {
		t.Fatalf("next SEID = %d, want 129", got)
	}
}
