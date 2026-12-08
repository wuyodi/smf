package sbi

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"github.com/free5gc/smf/internal/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const releaseOperationHeader = "X-Free5gc-HA-Release-ID"

// shortcut: entries live with this SMF process; SMF failover needs this ledger in its own durable context.
type releaseReplayCache struct {
	mu      sync.Mutex
	entries map[string]*releaseReplayEntry
}
type releaseReplayEntry struct {
	target, digest string
	done           chan struct{}
	status         int
	header         http.Header
	body           []byte
}
type releaseResponseBuffer struct {
	gin.ResponseWriter
	header   http.Header
	status   int
	body     bytes.Buffer
	overflow bool
}

func (w *releaseResponseBuffer) Header() http.Header { return w.header }
func (w *releaseResponseBuffer) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}
func (w *releaseResponseBuffer) WriteHeaderNow() {
	if w.status == 0 {
		w.status = http.StatusOK
	}
}
func (w *releaseResponseBuffer) Write(b []byte) (int, error) {
	w.WriteHeaderNow()
	if w.body.Len()+len(b) > 65536 {
		w.overflow = true
		return 0, fmt.Errorf("release replay response exceeds limit")
	}
	return w.body.Write(b)
}
func (w *releaseResponseBuffer) WriteString(s string) (int, error) { return w.Write([]byte(s)) }
func (w *releaseResponseBuffer) Status() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}
func (w *releaseResponseBuffer) Size() int     { return w.body.Len() }
func (w *releaseResponseBuffer) Written() bool { return w.status != 0 }
func (w *releaseResponseBuffer) Flush()        { w.WriteHeaderNow() }

func newReleaseReplayCache() *releaseReplayCache {
	return &releaseReplayCache{entries: make(map[string]*releaseReplayEntry)}
}
func (cache *releaseReplayCache) handle(c *gin.Context, key, target string, request any, action func()) {
	if _, err := uuid.Parse(key); err != nil {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	data, err := json.Marshal(request)
	if err != nil {
		c.AbortWithStatus(400)
		return
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	cache.mu.Lock()
	if entry, found := cache.entries[key]; found {
		cache.mu.Unlock()
		if entry.target != target || entry.digest != digest {
			c.AbortWithStatus(http.StatusConflict)
			return
		}
		select {
		case <-entry.done:
			logger.PduSessLog.Info("HA release replay cache hit")
			c.Header("X-Free5gc-HA-Replayed", "true")
			writeReleaseResult(c, entry)
		case <-c.Request.Context().Done():
			c.AbortWithStatus(http.StatusRequestTimeout)
		}
		return
	}
	// Never evict an operation and accidentally execute it twice.
	if len(cache.entries) >= 256 {
		cache.mu.Unlock()
		c.AbortWithStatus(http.StatusServiceUnavailable)
		return
	}
	entry := &releaseReplayEntry{target: target, digest: digest, done: make(chan struct{})}
	cache.entries[key] = entry
	cache.mu.Unlock()
	original := c.Writer
	buffer := &releaseResponseBuffer{ResponseWriter: original, header: make(http.Header)}
	c.Writer = buffer
	completed := false
	defer func() {
		c.Writer = original
		if !completed {
			// A panic has an uncertain outcome; keep a terminal error rather than rerun the side effects.
			entry.status = http.StatusInternalServerError
			entry.header = make(http.Header)
			entry.body = []byte("release operation outcome uncertain")
			close(entry.done)
		}
	}()
	action()
	entry.status = buffer.Status()
	entry.header = buffer.header.Clone()
	entry.body = bytes.Clone(buffer.body.Bytes())
	if buffer.overflow {
		entry.status = http.StatusInternalServerError
		entry.header = make(http.Header)
		entry.body = []byte("release operation response exceeds limit")
	}
	completed = true
	close(entry.done)
	if entry.status >= 200 && entry.status < 300 {
		holdHAReleaseReplyForTest(c.Request.Context())
	}
	c.Writer = original
	writeReleaseResult(c, entry)
}
func writeReleaseResult(c *gin.Context, e *releaseReplayEntry) {
	for key, values := range e.header {
		c.Writer.Header()[key] = append([]string(nil), values...)
	}
	c.Writer.WriteHeader(e.status)
	if len(e.body) > 0 {
		_, _ = c.Writer.Write(e.body)
	}
}
