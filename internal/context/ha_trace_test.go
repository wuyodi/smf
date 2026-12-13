package context

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestHATraceOptIn(t *testing.T) {
	t.Setenv("SMF_HA_TRACE", "")
	require.Nil(t, newHATrace())
	t.Setenv("SMF_HA_TRACE", "1")
	require.NotNil(t, newHATrace())
}

func TestHATraceOverlappingActivityAndBlockedSnapshot(t *testing.T) {
	self := GetSelf()
	oldHA, oldConfig := smfHA, factory.SmfConfig
	oldTopology, oldUEs, oldULCL := self.UserPlaneInformation, self.Ues, self.ULCLSupport
	t.Cleanup(func() {
		smfHA, factory.SmfConfig = oldHA, oldConfig
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = oldTopology, oldUEs, oldULCL
	})
	sm, topology := haSessionFixture(t)
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	var buf bytes.Buffer
	s := &haStore{dir: t.TempDir(), recovery: time.Now(), trace: &haTrace{out: &buf, run: "test"}}
	smfHA = s
	first := SMFHAActivity()
	var m SessionMutex
	m.Lock()
	first()
	require.Equal(t, 1, s.active)
	require.NoFileExists(t, filepath.Join(s.dir, "checkpoint.json"))
	m.Unlock()
	require.NoFileExists(t, filepath.Join(s.dir, "dirty"))
	last := s.trace.lastCommit
	require.NotEmpty(t, last)
	sm.PDUAddress = nil
	smContextPool.Store(sm.Ref, sm)
	t.Cleanup(func() { smContextPool.Delete(sm.Ref) })
	SMFHAActivity()()
	require.Error(t, SMFHARequireCleanCheckpoint())
	dirty, err := os.ReadFile(filepath.Join(s.dir, "dirty"))
	require.NoError(t, err)
	require.NotContains(t, buf.String(), strings.TrimSpace(string(dirty)))
	require.NotContains(t, buf.String(), sm.Identifier)
	var got []haTraceEvent
	var names []string
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var e haTraceEvent
		require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(line, "SMF_HA_TRACE ")), &e))
		require.Equal(t, uint64(len(got)+1), e.Seq)
		got = append(got, e)
		names = append(names, e.Event)
	}
	require.Equal(t, []string{"marking", "begin", "begin", "end", "end", "saving", "commit", "marking", "begin", "end", "unstable_session"}, names)
	require.Equal(t, got[1].Activity, got[3].Activity)
	require.Equal(t, got[2].Activity, got[4].Activity)
	require.Contains(t, got[2].Site, "ha_trace_test.go:")
	require.Equal(t, 2, got[2].Active)
	require.Equal(t, last, got[10].LastCommit)
	require.NotEqual(t, got[6].Marker, got[10].Marker)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256(bytes.TrimSpace(dirty))), got[10].Marker)
	require.Zero(t, got[10].Active)
}

func TestHATraceFailedWriteDoesNotReportCommit(t *testing.T) {
	var buf bytes.Buffer
	s := haStore{dir: t.TempDir(), trace: &haTrace{out: &buf, run: "test"}}
	require.NoError(t, os.Mkdir(filepath.Join(s.dir, "checkpoint.json"), 0700))
	require.Error(t, s.save([]byte(`{"Version":1}`)))
	require.Empty(t, buf.String())
	require.Empty(t, s.trace.lastCommit)
}
