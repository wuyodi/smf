//go:build ha_fault_injection

package sbi

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func TestCachedReleaseRetryCompletesWhileOriginalReplyIsWithheld(t *testing.T) {
	t.Setenv("SMF_HA_TEST_LOSE_FIRST_RELEASE_REPLY", "1")
	releaseReplyTestHeld.Store(false)
	defer releaseReplyTestHeld.Store(false)
	cache := newReleaseReplayCache()
	key := uuid.NewString()
	var effects atomic.Int32
	originalCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	invoke := func(ctx context.Context) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/modify", nil).WithContext(ctx)
		cache.handle(c, key, "original-session", "release", func() {
			effects.Add(1)
			c.Data(200, "application/octet-stream", []byte{0x2e, 1, 1, 0xd3})
		})
		return w
	}
	original := make(chan *httptest.ResponseRecorder, 1)
	go func() { original <- invoke(originalCtx) }()
	deadline := time.Now().Add(2 * time.Second)
	for !releaseReplyTestHeld.Load() {
		if time.Now().After(deadline) {
			t.Fatal("reply gate not reached")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-original:
		t.Fatal("original response escaped the fault gate")
	default:
	}
	retry := make(chan *httptest.ResponseRecorder, 1)
	go func() { retry <- invoke(context.Background()) }()
	select {
	case response := <-retry:
		if response.Code != 200 || response.Body.String() != string([]byte{0x2e, 1, 1, 0xd3}) || effects.Load() != 1 {
			t.Fatal("retry repeated side effects or changed cached response")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("retry incorrectly blocked behind lost reply")
	}
	cancel()
	select {
	case <-original:
	case <-time.After(2 * time.Second):
		t.Fatal("gate ignored disconnected original caller")
	}
}
