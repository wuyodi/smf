package sbi

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestReleaseReplayConcurrentAndLostResponse(t *testing.T) {
	cache := newReleaseReplayCache()
	key := uuid.NewString()
	entered, finish := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	invoke := func(target, request string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/modify", nil)
		cache.handle(c, key, target, request, func() {
			calls.Add(1)
			close(entered)
			<-finish
			c.Data(200, "application/octet-stream", []byte{0x2e, 1, 2, 0xd3})
		})
		return w
	}
	first := make(chan *httptest.ResponseRecorder, 1)
	go func() { first <- invoke("session1", "release1") }()
	<-entered
	duplicate := make(chan *httptest.ResponseRecorder, 1)
	go func() { duplicate <- invoke("session1", "release1") }()
	if got := invoke("session2", "release1"); got.Code != 409 {
		t.Fatal("accepted different target")
	}
	if got := invoke("session1", "release2"); got.Code != 409 {
		t.Fatal("accepted changed request")
	}
	close(finish)
	original, retry := <-first, <-duplicate
	if calls.Load() != 1 || retry.Code != 200 || retry.Body.String() != original.Body.String() {
		t.Fatal("duplicate side effect or changed response")
	}
	// Simulate losing the original HTTP reply: the next request must still get the saved result.
	if got := invoke("session1", "release1"); got.Body.String() != original.Body.String() || calls.Load() != 1 {
		t.Fatal("lost-response retry reran operation")
	}
}
func TestReleaseReplayKeepsUncertainOutcomeAndBoundsMemory(t *testing.T) {
	cache := newReleaseReplayCache()
	key := uuid.NewString()
	call := func(key string, action func()) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/", nil)
		cache.handle(c, key, "s", "r", action)
		return w.Code
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("expected panic")
			}
		}()
		call(key, func() { panic("side effect may have completed") })
	}()
	if call(key, func() { t.Fatal("repeated uncertain effect") }) != 500 {
		t.Fatal("uncertain result not retained")
	}
	for i := 1; i < 256; i++ {
		call(uuid.NewString(), func() {})
	}
	if call(uuid.NewString(), func() { t.Fatal("cache evicted uncertain result") }) != 503 {
		t.Fatal("unbounded cache")
	}
}
