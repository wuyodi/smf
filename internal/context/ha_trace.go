package context

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Optional lab telemetry. Serialized by haStore.mu (or single-threaded startup).
// Never use this log for recovery. SIGKILL may interrupt the last record.
type haTrace struct {
	out        io.Writer
	run        string
	seq        uint64
	marker     string
	lastCommit string
}

type haTraceEvent struct {
	Run        string `json:"run"`
	Seq        uint64 `json:"seq"`
	UTC        string `json:"utc"`
	Event      string `json:"event"`
	Active     int    `json:"active"`
	Activity   uint64 `json:"activity,omitempty"`
	Site       string `json:"site,omitempty"`
	Marker     string `json:"marker_sha256,omitempty"`
	LastCommit string `json:"last_commit_utc,omitempty"`
}

func newHATrace() *haTrace {
	if os.Getenv("SMF_HA_TRACE") != "1" {
		return nil
	}
	return &haTrace{out: os.Stderr, run: uuid.NewString()}
}

func (s *haStore) traceMarker(token string) {
	if s.trace != nil {
		s.trace.marker = fmt.Sprintf("%x", sha256.Sum256([]byte(strings.TrimSpace(token))))
	}
}

func (s *haStore) traceEvent(event string, id uint64, site string) {
	t := s.trace
	if t == nil {
		return
	}
	t.seq++
	now := time.Now().UTC().Format(time.RFC3339Nano)
	if event == "commit" {
		t.lastCommit = now
	}
	row := haTraceEvent{Run: t.run, Seq: t.seq, UTC: now, Event: event, Active: s.active, Activity: id,
		Site: site, Marker: t.marker, LastCommit: t.lastCommit}
	data, _ := json.Marshal(row)
	_, _ = fmt.Fprintf(t.out, "SMF_HA_TRACE %s\n", data)
}

func (s *haStore) traceBegin() uint64 {
	if s.trace == nil {
		return 0
	}
	_, file, line, _ := runtime.Caller(2)
	// For SessionMutex.Lock and TryLock, report the actual caller.
	if filepath.Base(file) == "ha_store.go" {
		_, file, line, _ = runtime.Caller(3)
	}
	id := s.trace.seq + 1
	s.traceEvent("begin", id, fmt.Sprintf("%s:%d", filepath.Base(file), line))
	return id
}
