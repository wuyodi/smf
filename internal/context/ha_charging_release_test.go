package context

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestChargingReleaseSurvivesSessionRemovalAndCheckpointRestore(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.PendingCharging.Kind = CHARGING_RELEASE
	sm.ChargingSequence, sm.ChargingDataRef, sm.Log = 8, "ref", logger.PduSessLog
	self := GetSelf()
	oldTopology, oldUEs, oldULCL := self.UserPlaneInformation, self.Ues, self.ULCLSupport
	oldTEIDs, oldIDs, oldConfig := TeidGenerator, self.ChargingIDGenerator, factory.SmfConfig
	oldReleases := snapshotChargingReleases()
	t.Cleanup(func() {
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = oldTopology, oldUEs, oldULCL
		TeidGenerator, self.ChargingIDGenerator, factory.SmfConfig = oldTEIDs, oldIDs, oldConfig
		chargingReleases.requests = oldReleases
		smContextPool.Delete(sm.Ref)
	})
	topology, err := NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{"release-test-upf": {Type: "UPF", NodeID: "192.0.2.91", Addr: "192.0.2.91"}}})
	require.NoError(t, err)
	for _, n := range topology.UPFs {
		defer upfPool.Delete(n.UPF.UUID())
	}
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
	TeidGenerator, self.ChargingIDGenerator = idgenerator.NewGenerator(1, math.MaxUint32), idgenerator.NewGenerator(1, math.MaxUint32)
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	chargingReleases.requests = map[string]*ChargingReleaseTask{}
	smfHA.recovery = time.Now().UTC().Truncate(time.Second)
	_, err = SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	smContextPool.Store(sm.Ref, sm)
	RemoveSMContext(sm.Ref)
	_, exists := smContextPool.Load(sm.Ref)
	require.False(t, exists, "termination can outlive the released Session")
	payload, err := snapshotHACheckpoint(smfHA.recovery)
	require.NoError(t, err)
	var versioned haCheckpoint
	require.NoError(t, json.Unmarshal(payload, &versioned))
	require.Equal(t, 6, versioned.Version, "multi-trigger writers must be rejected by older binaries")
	require.NoError(t, smfHA.save(payload))
	dir, name, err := smfHA.chargingJournalPath(sm)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, name), "unresolved request must not be pruned")
	chargingReleases.requests = map[string]*ChargingReleaseTask{}
	_, sessions, err := restoreHACheckpoint(payload)
	require.NoError(t, err)
	require.Zero(t, sessions)
	tasks, err := SMFHAChargingReleases()
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, sm.PendingCharging, tasks[0].PendingCharging)
	require.NotSame(t, sm.PendingCharging, tasks[0].PendingCharging)
	tasks[0].PendingCharging.URI = "http://changed.example"
	again, err := SMFHAChargingReleases()
	require.NoError(t, err)
	require.Equal(t, sm.PendingCharging, again[0].PendingCharging, "worker cannot mutate checkpoint-owned request")
	task := again[0]
	require.Error(t, SMFHACompleteChargingRelease(task), "unresolved completion must be rejected")
	_, err = SMFHAChargingPrepare(task)
	require.NoError(t, err)
	require.NoError(t, SMFHAChargingAccept(task, "ref", nil))
	result, err := SMFHAChargingPrepare(task)
	require.NoError(t, err)
	require.NotNil(t, result, "accepted result is replayed without requiring another HTTP side effect")
	task.PendingCharging = nil
	require.NoError(t, SMFHACompleteChargingRelease(task))
	payload, err = snapshotHACheckpoint(smfHA.recovery)
	require.NoError(t, err)
	require.NoError(t, smfHA.save(payload))
	_, err = os.Stat(filepath.Join(dir, name))
	require.True(t, os.IsNotExist(err), "only committed completion permits journal cleanup")
}

func TestChargingReleaseOutboxRejectsMissingConflictingOrLegacyIntent(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.PendingCharging.Kind = CHARGING_RELEASE
	cp := haCheckpoint{Version: 5, ChargingReleases: map[string]*ChargingReleaseTask{sm.Ref: {Pending: sm.PendingCharging}}}
	payload := func() []byte { data, err := json.Marshal(cp); require.NoError(t, err); return data }
	require.Error(t, smfHA.validateChargingJournal(payload()), "outbox without durable intent is invalid")
	_, err := SMFHAChargingPrepare(sm)
	require.NoError(t, err)
	require.NoError(t, smfHA.validateChargingJournal(payload()))
	copy, err := cloneChargingRelease(sm.PendingCharging)
	require.NoError(t, err)
	copy.URI = "http://other.example"
	cp.ChargingReleases[sm.Ref] = &ChargingReleaseTask{Pending: copy}
	require.ErrorContains(t, smfHA.validateChargingJournal(payload()), "conflicts")
	cp.ChargingReleases[sm.Ref] = &ChargingReleaseTask{Pending: sm.PendingCharging}
	cp.Version = 4
	require.ErrorContains(t, smfHA.validateChargingJournal(payload()), "legacy")
	cp.Version, cp.ChargingReleases = 5, nil
	require.ErrorContains(t, smfHA.validateChargingJournal(payload()), "missing charging release outbox")
	cp.Version = 4
	require.NoError(t, validateHAChargingReleases(&cp))
	require.NotNil(t, cp.ChargingReleases)
	for _, kind := range []RequestType{CHARGING_INIT, CHARGING_UPDATE} {
		sm.PendingCharging.Kind = kind
		require.Error(t, validateChargingRelease(sm.Ref, sm.PendingCharging))
	}
}

func TestChargingReleaseRemovalRetainsUnsupportedOrderedWork(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.Log = logger.PduSessLog
	sm.ChargingSequence, sm.ChargingDataRef = 8, "ref"
	smContextPool.Store(sm.Ref, sm)
	defer smContextPool.Delete(sm.Ref)
	// An update must complete before a final usage request can be constructed.
	RemoveSMContext(sm.Ref)
	value, exists := smContextPool.Load(sm.Ref)
	require.True(t, exists)
	require.Same(t, sm, value)
	sm.PendingCharging.Kind = CHARGING_RELEASE
	sm.UrrReports = []UsageReport{{TotalVolume: 1}}
	require.ErrorContains(t, retainChargingRelease(sm), "queued usage")
	sm.UrrReports = nil
	sm.ChargingSequence = 9
	require.ErrorContains(t, retainChargingRelease(sm), "identity mismatch")
	sm.PendingCharging = nil
	require.ErrorContains(t, retainChargingRelease(sm), "not completed or been queued")
	sm.BeginChargingRelease()
	require.NoError(t, retainChargingRelease(sm))
}

func TestOrderedChargingReleaseValidationAndPromotionFailure(t *testing.T) {
	sm := chargingJournalFixture(t)
	sm.ChargingSequence, sm.ChargingDataRef = 8, "ref"
	final, err := cloneChargingRelease(sm.PendingCharging)
	require.NoError(t, err)
	final.Kind = CHARGING_RELEASE
	final.Body.InvocationSequenceNumber = 8
	task := &ChargingReleaseTask{Pending: sm.PendingCharging, Final: final}
	require.NoError(t, validateChargingReleaseTask(sm.Ref, task))
	for _, change := range []func(*PendingChargingRequest){
		func(p *PendingChargingRequest) { p.Body.InvocationSequenceNumber = 9 },
		func(p *PendingChargingRequest) { p.URI = "http://other.example" },
		func(p *PendingChargingRequest) { p.DataRef = "other" },
		func(p *PendingChargingRequest) { p.Kind = CHARGING_UPDATE },
	} {
		copy, err := cloneChargingRelease(final)
		require.NoError(t, err)
		change(copy)
		require.Error(t, validateChargingReleaseTask(sm.Ref, &ChargingReleaseTask{Pending: sm.PendingCharging, Final: copy}))
	}
	require.NoError(t, sm.SetChargingReleaseNext(final))
	require.NoError(t, retainChargingRelease(sm))
	old := snapshotChargingReleases()
	t.Cleanup(func() { chargingReleases.requests = map[string]*ChargingReleaseTask{} })
	// No durable final intent can be created: the original accepted task must remain.
	sm.PendingCharging = nil
	dir := smfHA.dir
	blocked := filepath.Join(dir, "blocked")
	require.NoError(t, os.WriteFile(blocked, []byte("not a directory"), 0600))
	smfHA.dir = blocked
	require.Error(t, SMFHACompleteChargingRelease(sm))
	require.Same(t, old[sm.Ref], snapshotChargingReleases()[sm.Ref])
	smfHA.dir = dir
}
