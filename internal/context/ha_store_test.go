package context

import (
	stdctx "context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestHAStoreCommitsBeforeClearingDirty(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, haWrite(dir, "dirty", []byte("unfinished")))
	s := haStore{dir: dir}
	payload := []byte(`{"Version":1}`)
	require.NoError(t, s.save(payload))
	data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	require.NoError(t, err)
	var envelope haEnvelope
	require.NoError(t, json.Unmarshal(data, &envelope))
	require.JSONEq(t, string(payload), string(envelope.Payload))
	digest := sha256.Sum256(envelope.Payload)
	require.Equal(t, hex.EncodeToString(digest[:]), envelope.SHA256)
	_, err = os.Stat(filepath.Join(dir, "dirty"))
	require.True(t, os.IsNotExist(err))
	// A failed replacement must not remove the dirty marker.
	require.NoError(t, haWrite(dir, "dirty", []byte("unfinished")))
	require.NoError(t, os.Remove(filepath.Join(dir, "checkpoint.json")))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "checkpoint.json"), 0700))
	require.Error(t, s.save(payload))
	_, err = os.Stat(filepath.Join(dir, "dirty"))
	require.NoError(t, err)
}

func TestHAOwnerWaitIsCancelableAndCheckpointFailsClosed(t *testing.T) {
	oldDir, oldFile := haOwnedDirectory, haOwnerFile
	t.Cleanup(func() { haOwnedDirectory, haOwnerFile = oldDir, oldFile })
	dir := filepath.Join(t.TempDir(), "state")
	owner, err := AcquireSMFHAOwner(stdctx.Background(), dir)
	require.NoError(t, err)
	defer owner.Close()
	ctx, cancel := stdctx.WithTimeout(stdctx.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = AcquireSMFHAOwner(ctx, dir)
	require.ErrorIs(t, err, stdctx.DeadlineExceeded)
	canceled, stop := stdctx.WithCancel(stdctx.Background())
	stop()
	_, err = AcquireSMFHAOwner(canceled, filepath.Join(t.TempDir(), "free-lock"))
	require.ErrorIs(t, err, stdctx.Canceled)
	t.Setenv("SMF_HA_STATE_DIR", dir)
	t.Setenv("SMF_NF_INSTANCE_ID", "fixture")
	t.Setenv("SMF_HA_RELEASE_REPLAY", "0")
	require.NoError(t, haWrite(dir, "dirty", []byte("unfinished")))
	require.ErrorContains(t, InitializeSMFHA(), "unfinished transaction")
	require.NoError(t, os.Remove(filepath.Join(dir, "dirty")))
	require.NoError(t, haWrite(dir, "initialized", []byte("1")))
	require.ErrorContains(t, InitializeSMFHA(), "missing")
	require.NoError(t, haWrite(dir, "checkpoint.json", []byte(`{"Payload":{},"SHA256":"wrong"}`)))
	require.ErrorContains(t, InitializeSMFHA(), "checksum")
}

func TestHARecoveryScopeDoesNotPublishNewEpochBeforeRules(t *testing.T) {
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
	upf := sm.SelectedUPF.UPF
	upf.EstablishAssociation(stdctx.Background())
	t.Cleanup(upf.CancelAssociation)
	beforeEpoch := time.Unix(1000, 0)
	upf.SetRecoveryTimeStamp(beforeEpoch)
	smContextPool.Store(sm.Ref, sm)
	t.Cleanup(func() { smContextPool.Delete(sm.Ref) })
	store := &haStore{dir: t.TempDir(), recovery: time.Unix(900, 0)}
	payload, err := snapshotHACheckpoint(store.recovery)
	require.NoError(t, err)
	require.NoError(t, store.save(payload))
	smfHA = store
	finishRecovery := SMFHAActivity()
	finishSetup := SMFHAActivity()
	upf.SetRecoveryTimeStamp(time.Unix(2000, 0))
	finishSetup()
	// An unrelated completed request must not publish a peer epoch with stale rules.
	SMFHAActivity()()
	data, err := os.ReadFile(filepath.Join(store.dir, "checkpoint.json"))
	require.NoError(t, err)
	var envelope haEnvelope
	require.NoError(t, json.Unmarshal(data, &envelope))
	var cp haCheckpoint
	require.NoError(t, json.Unmarshal(envelope.Payload, &cp))
	require.True(t, cp.UPFs["upf"].RecoveryTime.Equal(beforeEpoch))
	_, err = os.Stat(filepath.Join(store.dir, "dirty"))
	require.NoError(t, err)
	sm.PFCPContext["192.0.2.1"].RemoteSEID = 99
	finishRecovery()
	data, err = os.ReadFile(filepath.Join(store.dir, "checkpoint.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &envelope))
	require.NoError(t, json.Unmarshal(envelope.Payload, &cp))
	require.True(t, cp.UPFs["upf"].RecoveryTime.Equal(time.Unix(2000, 0)))
	_, err = os.Stat(filepath.Join(store.dir, "dirty"))
	require.True(t, os.IsNotExist(err))
}

func TestHASnapshotRejectsLeakedSubscriptionCount(t *testing.T) {
	self := GetSelf()
	oldConfig := factory.SmfConfig
	oldTopology, oldUEs, oldULCL := self.UserPlaneInformation, self.Ues, self.ULCLSupport
	t.Cleanup(func() {
		factory.SmfConfig = oldConfig
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = oldTopology, oldUEs, oldULCL
	})
	sm, topology := haSessionFixture(t)
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	upf := sm.SelectedUPF.UPF
	upf.EstablishAssociation(stdctx.Background())
	t.Cleanup(upf.CancelAssociation)
	upf.SetRecoveryTimeStamp(time.Unix(1000, 0))
	sm.SdmCounted = true
	self.Ues.SetSubscriptionId(sm.Identifier, "subscription")
	self.Ues.IncrementPduSessionCount(sm.Identifier)
	self.Ues.IncrementPduSessionCount(sm.Identifier)
	smContextPool.Store(sm.Ref, sm)
	t.Cleanup(func() { smContextPool.Delete(sm.Ref) })
	_, err := snapshotHACheckpoint(time.Unix(900, 0))
	require.ErrorContains(t, err, "subscription count mismatch")
	self.Ues.DecrementPduSessionCount(sm.Identifier)
	_, err = snapshotHACheckpoint(time.Unix(900, 0))
	require.NoError(t, err)
	self.Ues.DeleteUe(sm.Identifier)
	_, err = snapshotHACheckpoint(time.Unix(900, 0))
	require.ErrorContains(t, err, "missing UE subscription")
}
