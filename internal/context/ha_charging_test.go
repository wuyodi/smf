package context

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/free5gc/openapi/models"
	"github.com/stretchr/testify/require"
)

func chargingJournalFixture(t *testing.T) *SMContext {
	t.Helper()
	old := smfHA
	t.Cleanup(func() { smfHA = old })
	smfHA = &haStore{dir: t.TempDir()}
	return &SMContext{Ref: "session-ref", PendingCharging: &PendingChargingRequest{Kind: CHARGING_UPDATE, URI: "http://chf.example", DataRef: "ref", Body: &models.Chf_ConvCharging_ChargingDataRequest{InvocationSequenceNumber: 7}}}
}

func TestChargingIntentAndOutcomeSurviveStoreRecreation(t *testing.T) {
	sm := chargingJournalFixture(t)
	result, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.Nil(t, result)
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	record, err := readChargingJournal(dir, name)
	require.NoError(t, err)
	require.Equal(t, sm.PendingCharging, record.Request)
	require.Nil(t, record.Outcome)
	// A new store/process can observe the same unresolved intent; no SMContext pool entry is required.
	smfHA = &haStore{dir: smfHA.dir}
	result, err = SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.Nil(t, result)
	response := &models.Chf_ConvCharging_ChargingDataResponse{}
	require.NoError(t, SMFHAChargingAccept(sm, "ref", response))
	smfHA = &haStore{dir: smfHA.dir}
	result, err = SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.Equal(t, &ChargingOutcome{DataRef: "ref", Response: response}, result)
	require.NoError(t, SMFHAChargingAccept(sm, "ref", response))
	require.ErrorContains(t, SMFHAChargingAccept(sm, "different", response), "conflicts")
	sm.PendingCharging.Body.InvocationSequenceNumber = 8
	result, err = SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.Nil(t, result)
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 2, "later invocation must not overwrite earlier durable evidence")
}

func TestChargingJournalRejectsConflictsAndCorruption(t *testing.T) {
	sm := chargingJournalFixture(t)
	require.Error(t, SMFHAChargingAccept(sm, "ref", nil), "cannot acknowledge a request never prepared")
	_, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	sm.PendingCharging.URI = "http://other.example"
	_, err = SMFHAChargingPrepare(sm)
	require.ErrorContains(t, err, "conflicts")
	sm.PendingCharging.URI = "http://chf.example"
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	var envelope haEnvelope
	require.NoError(t, json.Unmarshal(data, &envelope))
	envelope.SHA256 = "wrong"
	damaged, err := json.Marshal(envelope)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), damaged, 0600))
	_, err = SMFHAChargingPrepare(sm)
	require.ErrorContains(t, err, "checksum")
	require.ErrorContains(t, SMFHAChargingAccept(sm, "ref", nil), "checksum")
}

func TestChargingJournalRejectsUnsafeOrUnavailableStorage(t *testing.T) {
	for _, kind := range []string{"file", "symlink", "public-directory"} {
		t.Run(kind, func(t *testing.T) {
			sm := chargingJournalFixture(t)
			path := filepath.Join(smfHA.dir, "charging")
			switch kind {
			case "file":
				require.NoError(t, os.WriteFile(path, []byte("blocked"), 0600))
			case "symlink":
				require.NoError(t, os.Symlink(t.TempDir(), path))
			default:
				require.NoError(t, os.Mkdir(path, 0755))
			}
			_, err := SMFHAChargingPrepare(sm)
			require.Error(t, err)
		})
	}
}

func chargingCheckpointPayload(t *testing.T, sm *SMContext, pending bool) []byte {
	t.Helper()
	cp := haCheckpoint{}
	if sm != nil {
		fields := map[string]json.RawMessage{}
		for k, v := range map[string]any{"Ref": sm.Ref, "ChargingSequence": sm.ChargingSequence} {
			raw, err := json.Marshal(v)
			require.NoError(t, err)
			fields[k] = raw
		}
		if pending {
			raw, err := json.Marshal(sm.PendingCharging)
			require.NoError(t, err)
			fields["PendingCharging"] = raw
		}
		cp.Sessions = []*haSession{{Fields: fields}}
	}
	raw, err := json.Marshal(cp)
	require.NoError(t, err)
	return raw
}

func TestStartupChargingJournalConsistency(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.ChargingSequence = 8
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, false)), "legacy checkpoint without journal is supported")
	require.Error(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, true)), "pending intent must exist")
	_, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, true)))
	require.ErrorContains(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, false)), "absent from checkpoint")
	require.ErrorContains(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, nil, false)), "no checkpoint Session")
	sm.ChargingSequence = 7
	require.ErrorContains(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, true)), "ahead")
	sm.ChargingSequence = 8
	sm.PendingCharging.URI = "http://different.example"
	require.ErrorContains(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, true)), "conflicts")
	sm.PendingCharging.URI = "http://chf.example"
	require.NoError(t, SMFHAChargingAccept(sm, "ref", nil))
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, true)), "accepted result may still await local application")
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, false)), "committed invocation is behind checkpoint watermark")
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, nil, false)), "accepted historical record survives Session removal")
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".ha-unpublished"), []byte("interrupted temp write"), 0600))
	require.NoError(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, false)))
	require.NoError(t, os.Rename(filepath.Join(dir, name), filepath.Join(dir, "wrong.json")))
	require.ErrorContains(t, smfHA.validateChargingJournal(chargingCheckpointPayload(t, sm, false)), "filename")
}

func TestChargingStartupRequiresCommittedGraph(t *testing.T) {
	chargingJournalFixture(t)
	require.NoError(t, SMFHARequireCleanCheckpoint())
	smfHA.active = 1
	require.ErrorIs(t, SMFHARequireCleanCheckpoint(), ErrSMFHACheckpointBusy)
	smfHA.active = 0
	smfHA.blockedReason = "pending PFCP rule"
	require.Error(t, SMFHARequireCleanCheckpoint())
	require.NotErrorIs(t, SMFHARequireCleanCheckpoint(), ErrSMFHACheckpointBusy)
	smfHA.blockedReason = ""
	require.NoError(t, haWrite(smfHA.dir, "dirty", []byte("unfinished")))
	require.ErrorContains(t, SMFHARequireCleanCheckpoint(), "dirty")
}

func TestChargingJournalCleanupFollowsDurableCheckpoint(t *testing.T) {
	for _, orphan := range []bool{false, true} {
		t.Run(fmt.Sprint("orphan=", orphan), func(t *testing.T) {
			sm := chargingJournalFixture(t)
			sm.ChargingSequence = 8
			_, err := SMFHAChargingPrepare(sm)
			require.NoError(t, err)
			dir, name, err := smfHA.chargingJournalPath(sm)
			require.NoError(t, err)
			path := filepath.Join(dir, name)
			// Prepared intents survive a committed pending checkpoint.
			require.NoError(t, smfHA.save(chargingCheckpointPayload(t, sm, true)))
			require.FileExists(t, path)
			require.NoError(t, SMFHAChargingAccept(sm, "ref", nil))
			// Accepted does not mean its result has been applied locally.
			require.NoError(t, smfHA.save(chargingCheckpointPayload(t, sm, true)))
			require.FileExists(t, path)
			if orphan {
				sm = nil
			}
			payload := chargingCheckpointPayload(t, sm, false)
			cp := filepath.Join(smfHA.dir, "checkpoint.json")
			require.NoError(t, os.Remove(cp))
			require.NoError(t, os.Mkdir(cp, 0700))
			require.Error(t, smfHA.save(payload))
			require.FileExists(t, path, "failed commit cannot discard replay evidence")
			require.NoError(t, os.Remove(cp))
			require.NoError(t, smfHA.save(payload))
			require.NoFileExists(t, path)
			data, err := os.ReadFile(cp)
			require.NoError(t, err)
			var envelope haEnvelope
			require.NoError(t, json.Unmarshal(data, &envelope))
			require.JSONEq(t, string(payload), string(envelope.Payload))
			require.NoError(t, smfHA.validateChargingJournal(envelope.Payload))
		})
	}
}

func TestChargingJournalInvalidStatePreventsCommitAndCleanup(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.ChargingSequence = 8
	_, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	require.Error(t, smfHA.save(chargingCheckpointPayload(t, sm, false)))
	require.FileExists(t, filepath.Join(dir, name))
	require.NoFileExists(t, filepath.Join(smfHA.dir, "checkpoint.json"))
}

func TestChargingJournalRepeatedCommitsDoNotAccumulateCompletedRecords(t *testing.T) {
	sm := chargingJournalFixture(t)
	for sequence := int32(0); sequence < 100; sequence++ {
		sm.PendingCharging.Body.InvocationSequenceNumber = sequence
		sm.ChargingSequence = int64(sequence) + 1
		_, err := SMFHAChargingPrepare(sm)
		require.NoError(t, err)
		require.NoError(t, SMFHAChargingAccept(sm, "ref", nil))
		require.NoError(t, smfHA.save(chargingCheckpointPayload(t, sm, false)))
		files, err := os.ReadDir(filepath.Join(smfHA.dir, "charging"))
		require.NoError(t, err)
		require.Empty(t, files)
	}
}

func TestChargingJournalCorruptionRetainsAllCleanupCandidates(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.ChargingSequence = 8
	_, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.NoError(t, SMFHAChargingAccept(sm, "ref", nil))
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	// Sort after the valid candidate to catch deletion during partial validation.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "zzz-invalid.json"), []byte("invalid"), 0600))
	require.Error(t, smfHA.save(chargingCheckpointPayload(t, sm, false)))
	require.FileExists(t, filepath.Join(dir, name))
	require.NoFileExists(t, filepath.Join(smfHA.dir, "checkpoint.json"))
}
