package context

import (
	"encoding/json"
	"math"
	"net"
	"reflect"
	"testing"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestHAConfigurationDigestUsesEffectiveIdentity(t *testing.T) {
	old := factory.SmfConfig
	t.Cleanup(func() { factory.SmfConfig = old })
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{NfInstanceId: "random-first", SmfName: "same"}}
	first, err := haConfigurationDigest()
	require.NoError(t, err)
	factory.SmfConfig.Configuration.NfInstanceId = "random-backup"
	second, err := haConfigurationDigest()
	require.NoError(t, err)
	require.Equal(t, first, second)
	factory.SmfConfig.Configuration.SmfName = "changed"
	changed, err := haConfigurationDigest()
	require.NoError(t, err)
	require.NotEqual(t, first, changed)
}

func haSessionFixture(t *testing.T) (*SMContext, *UserPlaneInformation) {
	t.Helper()
	id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.1").To4()}
	u := NewUPF(&id, nil)
	t.Cleanup(func() { upfPool.Delete(u.UUID()) })
	n := &UPNode{Name: "upf", NodeID: id, UPF: u}
	topology := &UserPlaneInformation{UPFs: map[string]*UPNode{"upf": n}}
	q := &QER{QERID: 3, State: RULE_CREATE}
	r := &URR{URRID: 4}
	f := &FAR{FARID: 5, State: RULE_CREATE}
	p1 := &PDR{PDRID: 1, FAR: f, QER: []*QER{q}, URR: []*URR{r}, State: RULE_CREATE}
	p2 := &PDR{PDRID: 2, FAR: f, QER: []*QER{q}, URR: []*URR{r}, State: RULE_CREATE}
	node := NewDataPathNode()
	node.UPF = u
	node.UpLinkTunnel = &GTPTunnel{DestEndPoint: node, PDR: p1, TEID: 11}
	node.DownLinkTunnel = &GTPTunnel{DestEndPoint: node, PDR: p2, TEID: 12}
	tunnel := NewUPTunnel()
	path := &DataPath{Activated: true, IsDefaultPath: true, FirstDPNode: node}
	tunnel.AddDataPath(path)
	s := &SMContext{Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{Supi: "imsi-test", Dnn: "internet", SNssai: &models.Snssai{Sst: 1}},
		Ref: "urn:uuid:test", Identifier: "imsi-test", PDUSessionID: 1, PDUAddress: net.ParseIP("10.60.0.1"), SelectedUPF: n,
		UpCnxState: models.Smf_PDUSess_UpCnxState_ACTIVATED, state: Active, Tunnel: tunnel,
		PFCPContext: map[string]*PFCPSessionContext{"192.0.2.1": {NodeID: id, LocalSEID: 20, RemoteSEID: 30, PDRs: map[uint16]*PDR{1: p1, 2: p2}}},
		PCCRules:    map[string]*PCCRule{"rule": {Pcf_SMPolCtrl_PccRule: &models.Pcf_SMPolCtrl_PccRule{PccRuleId: "rule"}, QFI: 2, Datapath: path}},
		UrrTable:    map[string]map[uint32]*UrrEntry{u.UUID(): {4: {Rule: r, State: RULE_CREATE, RefCount: 2, PDRIDs: []uint16{1, 2}}}},
		defRuleID:   1, qosDataToQFI: map[string]uint8{"qos": 2}, QFIGenerator: idgenerator.NewGenerator(2, 63)}
	_, err := s.QFIGenerator.Allocate()
	require.NoError(t, err)
	return s, topology
}

func TestHASessionRoundTripRebuildsSharedGraph(t *testing.T) {
	s, topology := haSessionFixture(t)
	s.ChargingSequence = 9
	r, err := snapshotHASession(s)
	require.NoError(t, err)
	data, err := json.Marshal(r)
	require.NoError(t, err)
	var decoded haSession
	require.NoError(t, json.Unmarshal(data, &decoded))
	restored, err := restoreHASession(&decoded, topology)
	require.NoError(t, err)
	sequence, err := restored.NextChargingSequence()
	require.NoError(t, err)
	require.Equal(t, int32(9), sequence)
	pc := restored.PFCPContext["192.0.2.1"]
	path := restored.Tunnel.DataPathPool[1]
	require.Same(t, path, restored.PCCRules["rule"].Datapath)
	require.Same(t, pc.PDRs[1], path.FirstDPNode.UpLinkTunnel.PDR)
	require.Same(t, pc.PDRs[1].FAR, pc.PDRs[2].FAR)
	require.Same(t, pc.PDRs[1].QER[0], pc.PDRs[2].QER[0])
	require.Same(t, pc.PDRs[1].URR[0], restored.UrrTable[s.SelectedUPF.UPF.UUID()][4].Rule)
	require.Same(t, path.FirstDPNode, path.FirstDPNode.DownLinkTunnel.DestEndPoint)
	require.NotSame(t, s.Tunnel.DataPathPool[1], path)
	require.Equal(t, uint8(1), restored.defRuleID)
	require.Equal(t, s.qosDataToQFI, restored.qosDataToQFI)
	next, err := restored.QFIGenerator.Allocate()
	require.NoError(t, err)
	require.Equal(t, int64(3), next)
	path.FirstDPNode.UpLinkTunnel.PDR.FAR.State = RULE_UPDATE
	require.Equal(t, RULE_UPDATE, pc.PDRs[2].FAR.State)
	require.Equal(t, RULE_CREATE, s.PFCPContext["192.0.2.1"].PDRs[1].FAR.State)
}

func TestHARestoreCanonicalizesLegacyPFCPNodeID(t *testing.T) {
	s, topology := haSessionFixture(t)
	pc := s.PFCPContext["192.0.2.1"]
	pc.NodeID = pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeFqdn, FQDN: "192.0.2.1"}
	r, err := snapshotHASession(s)
	require.NoError(t, err)
	restored, err := restoreHASession(r, topology)
	require.NoError(t, err)
	require.True(t, restored.PFCPContext["192.0.2.1"].NodeID.EqualsTo(&s.SelectedUPF.UPF.NodeID))
	pc.NodeID = pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.99")}
	r, err = snapshotHASession(s)
	require.NoError(t, err)
	_, err = restoreHASession(r, topology)
	require.ErrorContains(t, err, "NodeID does not match")
}

func TestHAUPFLookupUsesIPValueAndExportsFQDN(t *testing.T) {
	id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.240").To4()}
	u := NewUPF(&id, nil)
	t.Cleanup(func() { RemoveUPFNodeByNodeID(id) })
	require.Same(t, u, RetrieveUPFNodeByNodeID(pfcptype.NodeID{NodeIdType: id.NodeIdType, IP: net.ParseIP("192.0.2.240")}))
	_, topology := haSessionFixture(t)
	node := topology.UPFs["UPF"]
	if node == nil {
		for _, n := range topology.UPFs {
			node = n
			break
		}
	}
	node.NodeID = pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeFqdn, FQDN: "upf.example.invalid"}
	topology.UPNodes = map[string]*UPNode{node.Name: node}
	require.Equal(t, "upf.example.invalid", topology.UpNodesToConfiguration()[node.Name].NodeID)
}

func TestChargingSequenceDoesNotWrap(t *testing.T) {
	s := &SMContext{}
	for i := int32(0); i < 3; i++ {
		sequence, err := s.NextChargingSequence()
		require.NoError(t, err)
		require.Equal(t, i, sequence)
	}
	s.ChargingSequence = math.MaxInt32
	sequence, err := s.NextChargingSequence()
	require.NoError(t, err)
	require.Equal(t, int32(math.MaxInt32), sequence)
	_, err = s.NextChargingSequence()
	require.Error(t, err)
	require.Equal(t, int64(math.MaxInt32)+1, s.ChargingSequence)
}

func TestHASessionRejectsUncommittedOrInvalidGraph(t *testing.T) {
	for _, kind := range []string{"pending", "timer", "handover", "n9", "retiring", "rule", "quota"} {
		t.Run(kind, func(t *testing.T) {
			s, _ := haSessionFixture(t)
			n := s.Tunnel.DataPathPool[1].FirstDPNode
			switch kind {
			case "pending":
				s.state = ModificationPending
			case "timer":
				s.T3591 = &Timer{}
			case "handover":
				s.IndirectForwardingTunnel = &DataPath{}
			case "n9":
				n.DownLinkTunnel.SrcEndPoint = NewDataPathNode()
			case "retiring":
				n.UpLinkTunnel.RetiringPDRs = []*PDR{n.UpLinkTunnel.PDR}
			case "rule":
				n.UpLinkTunnel.PDR.State = RULE_UPDATE
			case "quota":
				n.UpLinkTunnel.PDR.URR[0].VolumeQuota = 100
			}
			_, err := snapshotHASession(s)
			require.Error(t, err)
		})
	}
	s, topology := haSessionFixture(t)
	r, err := snapshotHASession(s)
	require.NoError(t, err)
	r.Paths[0].UpPDR = 999
	_, err = restoreHASession(r, topology)
	require.ErrorContains(t, err, "unknown path PDR")
}

func TestHASessionPrivateFieldsAreAccountedFor(t *testing.T) {
	known := map[string]bool{"defRuleID": true, "qosDataToQFI": true, "state": true, "chargingReleaseDone": true, "chargingReleaseMu": true, "chargingReleaseNext": true}
	typ := reflect.TypeOf(SMContext{})
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			require.True(t, known[f.Name], "new private field %s needs checkpoint handling", f.Name)
			delete(known, f.Name)
		}
	}
	require.Empty(t, known)
}

func TestHAIdleSessionRoundtripAndRuleRefusal(t *testing.T) {
	s, topology := haSessionFixture(t)
	s.UpCnxState = models.Smf_PDUSess_UpCnxState_DEACTIVATED
	dl := s.Tunnel.DataPathPool[1].FirstDPNode.DownLinkTunnel.PDR
	dl.FAR = &FAR{FARID: 6, State: RULE_CREATE, ApplyAction: pfcptype.ApplyAction{Buff: true, Nocp: true}}
	saved, err := snapshotHASession(s)
	require.NoError(t, err)
	restored, err := restoreHASession(saved, topology)
	require.NoError(t, err)
	require.Equal(t, models.Smf_PDUSess_UpCnxState_DEACTIVATED, restored.UpCnxState)
	require.Equal(t, s.Ref, restored.Ref)
	require.Equal(t, s.PDUAddress.String(), restored.PDUAddress.String())
	require.True(t, restored.Tunnel.DataPathPool[1].FirstDPNode.DownLinkTunnel.PDR.FAR.ApplyAction.Buff)
	dl.FAR.ApplyAction.Forw = true
	_, err = snapshotHASession(s)
	require.Error(t, err)
	dl.FAR.ApplyAction.Forw = false
	dl.FAR.State = RULE_UPDATE
	_, err = snapshotHASession(s)
	require.Error(t, err)
	dl.FAR.State = RULE_CREATE
	s.UpCnxState = models.Smf_PDUSess_UpCnxState_ACTIVATING
	_, err = snapshotHASession(s)
	require.Error(t, err)
}

func TestHAPendingChargingRoundTrip(t *testing.T) {
	s, topology := haSessionFixture(t)
	s.ChargingSequence = 8
	s.ChargingDataRef = "ref"
	s.PendingCharging = &PendingChargingRequest{Kind: CHARGING_UPDATE, URI: "http://chf.example:8000", DataRef: "ref", Body: &models.Chf_ConvCharging_ChargingDataRequest{InvocationSequenceNumber: 7, MultipleUnitUsage: []models.Chf_ConvCharging_MultipleUnitUsage{{RatingGroup: 5, UsedUnitContainer: []models.Chf_ConvCharging_UsedUnitContainer{{TotalVolume: 123}}}}}}
	cp, err := snapshotHASession(s)
	require.NoError(t, err)
	data, err := json.Marshal(cp)
	require.NoError(t, err)
	var decoded haSession
	require.NoError(t, json.Unmarshal(data, &decoded))
	restored, err := restoreHASession(&decoded, topology)
	require.NoError(t, err)
	require.Equal(t, s.PendingCharging, restored.PendingCharging)
	require.Equal(t, s.ChargingSequence, restored.ChargingSequence)
	require.NotSame(t, s.PendingCharging, restored.PendingCharging)
}

func TestHAPendingChargingRejectsInvalidInvocation(t *testing.T) {
	for _, mutate := range []func(*PendingChargingRequest){
		func(p *PendingChargingRequest) { p.Body = nil },
		func(p *PendingChargingRequest) { p.Body.InvocationSequenceNumber = 8 },
		func(p *PendingChargingRequest) { p.URI = "file:///tmp/request" },
		func(p *PendingChargingRequest) { p.DataRef = "another-resource" },
	} {
		s, _ := haSessionFixture(t)
		s.ChargingSequence = 8
		s.ChargingDataRef = "ref"
		s.PendingCharging = &PendingChargingRequest{Kind: CHARGING_UPDATE, URI: "http://chf.example", DataRef: "ref", Body: &models.Chf_ConvCharging_ChargingDataRequest{InvocationSequenceNumber: 7}}
		mutate(s.PendingCharging)
		_, err := snapshotHASession(s)
		require.ErrorContains(t, err, "pending charging")
	}
}

func TestHAQueuedUsagePreservesReportSequence(t *testing.T) {
	s, topology := haSessionFixture(t)
	zero, sequence := uint32(0), uint32(7)
	s.UrrReports = []UsageReport{{UrrId: 4, URSEQN: &zero, TotalVolume: 10}, {UrrId: 4, URSEQN: &sequence, TotalVolume: 20}, {UrrId: 4, TotalVolume: 30}}
	cp, err := snapshotHASession(s)
	require.NoError(t, err)
	data, err := json.Marshal(cp)
	require.NoError(t, err)
	var decoded haSession
	require.NoError(t, json.Unmarshal(data, &decoded))
	restored, err := restoreHASession(&decoded, topology)
	require.NoError(t, err)
	require.Equal(t, s.UrrReports, restored.UrrReports)
	require.NotSame(t, s.UrrReports[0].URSEQN, restored.UrrReports[0].URSEQN)
}

func TestHALegacyChargingFieldMigration(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		s, topology := haSessionFixture(t)
		saved, err := snapshotHASession(s)
		require.NoError(t, err)
		delete(saved.Fields, "PendingCharging")
		cp := haCheckpoint{Version: version, Sessions: []*haSession{saved}}
		err = normalizeHAChargingFields(&cp)
		if version == 3 {
			require.ErrorContains(t, err, "PendingCharging")
			continue
		}
		require.NoError(t, err)
		restored, err := restoreHASession(saved, topology)
		require.NoError(t, err)
		require.Nil(t, restored.PendingCharging)
		delete(saved.Fields, "ChargingSequence")
		_, err = restoreHASession(saved, topology)
		require.ErrorContains(t, err, "ChargingSequence", "migration cannot invent an unknown charging sequence")
	}
}

func TestHASessionRejectsTransientQueuedRelease(t *testing.T) {
	sm, _ := haSessionFixture(t)
	sm.chargingReleaseNext = &PendingChargingRequest{}
	_, err := snapshotHASession(sm)
	require.Error(t, err, "queued cleanup must be transferred into outbox, not silently omitted")
}

func TestHAQueuedUsageSurvivesSessionGraphRestore(t *testing.T) {
	sm, topology := haSessionFixture(t)
	sequence := uint32(70)
	sm.UrrReports = []UsageReport{{UrrId: 4, UpfId: sm.SelectedUPF.UPF.UUID(), URSEQN: &sequence, TotalVolume: 42, ReportTypes: []models.Chf_ConvCharging_TriggerType{models.Chf_ConvCharging_TriggerType_QUOTA_THRESHOLD, models.Chf_ConvCharging_TriggerType_QUOTA_EXHAUSTED}}}
	saved, err := snapshotHASession(sm)
	require.NoError(t, err)
	raw, err := json.Marshal(saved)
	require.NoError(t, err)
	var decoded haSession
	require.NoError(t, json.Unmarshal(raw, &decoded))
	restored, err := restoreHASession(&decoded, topology)
	require.NoError(t, err)
	require.Equal(t, sm.UrrReports, restored.UrrReports)
	require.NotSame(t, sm.UrrReports[0].URSEQN, restored.UrrReports[0].URSEQN)
}
