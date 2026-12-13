package context

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func usageFixture(t *testing.T, dir string) *SMContext {
	t.Helper()
	t.Setenv("SMF_HA_USAGE_COMMIT", "1")
	self := GetSelf()
	old, config, topo, ues, ulcl := smfHA, factory.SmfConfig, self.UserPlaneInformation, self.Ues, self.ULCLSupport
	sm, up := haSessionFixture(t)
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = up, InitSmfUeData(), false
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	u := sm.SelectedUPF.UPF
	u.EstablishAssociation(context.Background())
	u.SetRecoveryTimeStamp(time.Unix(1000, 0))
	smContextPool.Store(sm.Ref, sm)
	t.Cleanup(func() {
		smContextPool.Delete(sm.Ref)
		u.CancelAssociation()
		smfHA, factory.SmfConfig, self.UserPlaneInformation, self.Ues, self.ULCLSupport = old, config, topo, ues, ulcl
	})
	smfHA = &haStore{dir: dir, recovery: time.Unix(900, 0)}
	sm.ChargingDataRef = "data"
	return sm
}

func TestUsageGuardsAndRollback(t *testing.T) {
	sm := usageFixture(t, t.TempDir())
	t.Setenv("SMF_HA_USAGE_COMMIT", "0")
	require.Nil(t, sm.BeginUsage())
	t.Setenv("SMF_HA_USAGE_COMMIT", "1")
	end := SMFHAActivity()
	require.Nil(t, sm.BeginUsage())
	end()
	sm.UrrReports = []UsageReport{{TotalVolume: 42}}
	tx := sm.BeginUsage()
	require.NotNil(t, tx)
	sm.UrrReports = nil
	sm.ChargingSequence++
	sm.PendingCharging = &PendingChargingRequest{}
	require.Error(t, tx.Commit())
	tx.Close()
	require.Nil(t, sm.PendingCharging)
	require.Zero(t, sm.ChargingSequence)
	require.Equal(t, uint64(42), sm.UrrReports[0].TotalVolume)
	require.NoError(t, haWrite(smfHA.dir, "dirty", []byte("uncertain")))
	require.Nil(t, sm.BeginUsage())
	require.FileExists(t, filepath.Join(smfHA.dir, "dirty"))
}

// Kill only the fixture writer. The parent reconstructs the Session graph and
// rechecks the actual journal, independently of the child's in-memory state.
func TestUsageProcessRecovery(t *testing.T) {
	mode := os.Getenv("SMF_TEST_USAGE_CUT")
	if mode != "" {
		dir := os.Getenv("SMF_TEST_USAGE_DIR")
		require.FileExists(t, filepath.Join(dir, "fixture"))
		sm := usageFixture(t, dir)
		payload, err := snapshotHACheckpoint(smfHA.recovery)
		require.NoError(t, err)
		require.NoError(t, smfHA.save(payload))
		tx := sm.BeginUsage()
		require.NotNil(t, tx)
		entry, _, err := sm.LookupPFCPReportReply(usageTestPacket(), sm.SelectedUPF.UPF, time.Now(), time.Minute)
		require.NoError(t, err)
		entry.RemoteSEID = 30
		sm.PFCPReportReplies = append(sm.PFCPReportReplies, *entry)
		sm.ChargingSequence = 1
		sm.PendingCharging = &PendingChargingRequest{URI: "http://chf.example", DataRef: "data", Kind: CHARGING_UPDATE, Body: &models.Chf_ConvCharging_ChargingDataRequest{ChargingId: 42}}
		folder, name, err := smfHA.chargingJournalPath(sm)
		require.NoError(t, err)
		switch mode {
		case "unpublished", "promotion", "conflict", "mismatch":
			payload, err = snapshotHACheckpoint(smfHA.recovery)
			require.NoError(t, err)
			rec := &chargingJournal{Version: 1, SessionRef: sm.Ref, Request: sm.PendingCharging, UsageCheckpoint: fmt.Sprintf("%x", sha256.Sum256(payload))}
			require.NoError(t, writeChargingJournal(folder, usageStage, rec))
			if mode != "unpublished" {

				require.NoError(t, smfHA.save(payload))
				if mode == "mismatch" {
					rec.UsageCheckpoint = "other"
					require.NoError(t, writeChargingJournal(folder, usageStage, rec))
				}
				if mode == "conflict" {
					rec.Request.URI = "http://other.example"
					require.NoError(t, writeChargingJournal(folder, usageStage, rec))
				}
			}
		case "inflight", "accepted", "missing":
			require.NoError(t, tx.Commit())
			require.FileExists(t, filepath.Join(folder, name))
			if mode == "accepted" {
				require.NoError(t, SMFHAChargingAccept(sm, "data", nil))
				tx.Finish(nil)
			}
			if mode == "missing" {
				require.NoError(t, os.Remove(filepath.Join(folder, name)))
			}
		default:
			t.Fatal("unknown cut")
		}
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
		return
	}
	for _, cut := range []string{"unpublished", "promotion", "inflight", "accepted", "conflict", "mismatch", "missing"} {
		t.Run(cut, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "fixture"), nil, 0600))
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestUsageProcessRecovery$")
			cmd.Env = append(os.Environ(), "SMF_TEST_USAGE_CUT="+cut, "SMF_TEST_USAGE_DIR="+dir)
			output, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err())
			require.Error(t, err)
			require.Equal(t, syscall.SIGKILL, cmd.ProcessState.Sys().(syscall.WaitStatus).Signal(), string(output))
			require.NoFileExists(t, filepath.Join(dir, "dirty"))
			sm := usageFixture(t, dir)
			data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
			require.NoError(t, err)
			var env haEnvelope
			require.NoError(t, json.Unmarshal(data, &env))
			err = smfHA.validateChargingJournal(env.Payload)
			if cut == "conflict" || cut == "mismatch" || cut == "missing" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			var cp haCheckpoint
			require.NoError(t, json.Unmarshal(env.Payload, &cp))
			require.Len(t, cp.Sessions, 1)
			u := sm.SelectedUPF.UPF
			oldID := u.uuid
			defer func() { u.uuid = oldID }()
			require.NoError(t, u.uuid.UnmarshalText([]byte(cp.UPFs["upf"].UUID)))
			restored, err := restoreHASession(cp.Sessions[0], GetSelf().UserPlaneInformation)
			require.NoError(t, err)
			_, hit, err := restored.LookupPFCPReportReply(usageTestPacket(), u, time.Now(), time.Minute)
			require.NoError(t, err)
			if cut == "unpublished" {
				require.False(t, hit)
				require.Nil(t, restored.PendingCharging)
				return
			}
			require.True(t, hit)
			require.Equal(t, int64(1), restored.ChargingSequence)
			require.EqualValues(t, 42, restored.PendingCharging.Body.ChargingId)
			require.Zero(t, restored.PendingCharging.Body.InvocationSequenceNumber)
			outcome, err := SMFHAChargingPrepare(restored)
			require.NoError(t, err)
			require.Equal(t, cut == "accepted", outcome != nil)
		})
	}
}

func usageTestPacket() *message.SessionReportRequest {
	return message.NewSessionReportRequest(0, 0, 20, 9, 0, ie.NewReportType(0, 0, 1, 0), ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(1), ie.NewURSEQN(2), ie.NewUsageReportTrigger(0, 0x08), ie.NewVolumeMeasurement(0x07, 42, 20, 22, 0, 0, 0)))
}
