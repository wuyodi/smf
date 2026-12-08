package context

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func TestCompletedPFCPReportReplaySurvivesCheckpoint(t *testing.T) {
	sm, topology := haSessionFixture(t)
	upf := sm.SelectedUPF.UPF
	now := time.Unix(1000, 0)
	upf.SetRecoveryTimeStamp(now.Add(-time.Hour))
	request := message.NewSessionReportRequest(0, 0, 20, 9, 0, ie.NewReportType(0, 0, 1, 0))
	entry, hit, err := sm.LookupPFCPReportReply(request, upf, now, 12*time.Second)
	require.NoError(t, err)
	require.False(t, hit)
	entry.RemoteSEID = 30
	sm.PFCPReportReplies = append(sm.PFCPReportReplies, *entry)
	saved, err := snapshotHASession(sm)
	require.NoError(t, err)
	raw, err := json.Marshal(saved)
	require.NoError(t, err)
	var decoded haSession
	require.NoError(t, json.Unmarshal(raw, &decoded))
	restored, err := restoreHASession(&decoded, topology)
	require.NoError(t, err)
	reply, hit, err := restored.LookupPFCPReportReply(request, upf, now.Add(time.Second), 12*time.Second)
	require.NoError(t, err)
	require.True(t, hit)
	require.Equal(t, uint64(30), reply.RemoteSEID)
	altered := message.NewSessionReportRequest(0, 0, 20, 9, 0, ie.NewReportType(0, 0, 0, 1))
	_, _, err = restored.LookupPFCPReportReply(altered, upf, now.Add(time.Second), 12*time.Second)
	require.ErrorContains(t, err, "different content")
	upf.SetRecoveryTimeStamp(now)
	_, hit, err = restored.LookupPFCPReportReply(request, upf, now.Add(time.Second), 12*time.Second)
	require.NoError(t, err)
	require.False(t, hit, "new UPF recovery epoch must not replay an old response")
	upf.SetRecoveryTimeStamp(now.Add(-time.Hour))
	_, hit, err = restored.LookupPFCPReportReply(request, upf, now.Add(12*time.Second), 12*time.Second)
	require.NoError(t, err)
	require.False(t, hit)
	require.Empty(t, restored.PFCPReportReplies)
}

func TestPFCPReportReplayCapacityRejectsWithoutEvictingLiveEntries(t *testing.T) {
	sm, _ := haSessionFixture(t)
	now := time.Unix(1000, 0)
	sm.SelectedUPF.UPF.SetRecoveryTimeStamp(now.Add(-time.Hour))
	request := message.NewSessionReportRequest(0, 0, 20, 9, 0)
	entry, _, err := sm.LookupPFCPReportReply(request, sm.SelectedUPF.UPF, now, time.Minute)
	require.NoError(t, err)
	entry.RemoteSEID = 30
	for i := 0; i < maxPFCPReportReplies; i++ {
		copy := *entry
		copy.Sequence = uint32(i + 100)
		sm.PFCPReportReplies = append(sm.PFCPReportReplies, copy)
	}
	_, _, err = sm.LookupPFCPReportReply(request, sm.SelectedUPF.UPF, now, time.Minute)
	require.ErrorContains(t, err, "full")
	require.Len(t, sm.PFCPReportReplies, maxPFCPReportReplies)
	sm.PFCPReportReplies[0].Digest = "bad"
	require.Error(t, sm.validatePFCPReportReplies())
}

func TestHALegacyPFCPReportReplayMigration(t *testing.T) {
	for _, version := range []int{1, 2, 3, 4} {
		sm, topology := haSessionFixture(t)
		saved, err := snapshotHASession(sm)
		require.NoError(t, err)
		delete(saved.Fields, "PFCPReportReplies")
		cp := haCheckpoint{Version: version, Sessions: []*haSession{saved}}
		err = normalizeHAReportFields(&cp)
		if version == 4 {
			require.ErrorContains(t, err, "PFCPReportReplies")
			continue
		}
		require.NoError(t, err)
		restored, err := restoreHASession(saved, topology)
		require.NoError(t, err)
		require.Empty(t, restored.PFCPReportReplies)
	}
}
