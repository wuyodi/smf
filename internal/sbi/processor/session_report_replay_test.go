package processor

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/free5gc/smf/internal/sbi/consumer"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func TestSessionReportReplayDoesNotCreateAnotherCHFInvocation(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}), &http2.Server{}))
	defer server.Close()
	a := &chargingPendingApp{}
	c, err := consumer.NewConsumer(a)
	require.NoError(t, err)
	a.client = c
	p := &Processor{ProcessorSmf: a}
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.194").To4()}
	upf := smf_context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { upf.CancelAssociation(); smf_context.RemoveUPFNodeByNodeID(nodeID) })
	upf.EstablishAssociation(context.Background())
	upf.SetRecoveryTimeStamp(time.Now().Add(-time.Hour))
	sm := smf_context.NewSMContext("imsi-report-replay", 1)
	t.Cleanup(func() { smf_context.RemoveSMContext(sm.Ref) })
	sm.Smf_PDUSess_SmContextCreateData = &models.Smf_PDUSess_SmContextCreateData{}
	sm.AllocateLocalSEIDForUPPath(smf_context.UPPath{&smf_context.UPNode{NodeID: nodeID, UPF: upf}})
	session := sm.PFCPContext[nodeID.IP.String()]
	session.RemoteSEID = 194
	sm.ChargingDataRef = "ref"
	sm.ChargingInfo = map[uint32]*smf_context.ChargingInfo{1: {RatingGroup: 5, UpfId: upf.UUID()}}
	sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}
	request := message.NewSessionReportRequest(0, 0, session.LocalSEID, 7, 0, ie.NewReportType(0, 0, 1, 0), ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(1), ie.NewURSEQN(2), ie.NewUsageReportTrigger(0, 0x08), ie.NewVolumeMeasurement(0x07, 42, 20, 22, 0, 0, 0)))
	cause, seid := p.HandleSessionReportRequest(request)
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Equal(t, uint64(194), seid)
	require.Equal(t, int32(1), calls.Load())
	require.Len(t, sm.PFCPReportReplies, 1)
	// Reload serialized replies; full Session checkpoint roundtrip is covered in context tests.
	raw, err := json.Marshal(sm.PFCPReportReplies)
	require.NoError(t, err)
	sm.PFCPReportReplies = nil
	require.NoError(t, json.Unmarshal(raw, &sm.PFCPReportReplies))
	cause, seid = p.HandleSessionReportRequest(request)
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Equal(t, uint64(194), seid)
	require.Equal(t, int32(1), calls.Load())
	require.Equal(t, int64(1), sm.ChargingSequence)
	request.ReportType = ie.NewReportType(0, 0, 0, 1)
	cause, _ = p.HandleSessionReportRequest(request)
	require.Equal(t, ie.CauseSystemFailure, cause)
	require.Equal(t, int32(1), calls.Load(), "conflicting retry must not perform charging")
	request.ReportType = ie.NewReportType(0, 0, 1, 0)
	request.UsageReport = []*ie.IE{ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(1), ie.NewURSEQN(3), ie.NewUsageReportTrigger(0, 0x08), ie.NewVolumeMeasurement(0x07, 43, 21, 22, 0, 0, 0))}
	request.SetSequenceNumber(8)
	cause, _ = p.HandleSessionReportRequest(request)
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Equal(t, int32(2), calls.Load())
}

func TestSessionReportsQueueDuringChargingRecovery(t *testing.T) {
	var calls atomic.Int32
	captured := make(chan models.Chf_ConvCharging_ChargingDataRequest, 4)
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body models.Chf_ConvCharging_ChargingDataRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode CHF body: %v", err)
		}
		captured <- body
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}), &http2.Server{}))
	defer server.Close()
	a := &chargingPendingApp{}
	c, err := consumer.NewConsumer(a)
	require.NoError(t, err)
	a.client = c
	p := &Processor{ProcessorSmf: a}
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.194").To4()}
	upf := smf_context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { upf.CancelAssociation(); smf_context.RemoveUPFNodeByNodeID(nodeID) })
	upf.EstablishAssociation(context.Background())
	upf.SetRecoveryTimeStamp(time.Now().Add(-time.Hour))
	sm := smf_context.NewSMContext("imsi-report-replay", 1)
	t.Cleanup(func() { smf_context.RemoveSMContext(sm.Ref) })
	sm.Smf_PDUSess_SmContextCreateData = &models.Smf_PDUSess_SmContextCreateData{}
	sm.AllocateLocalSEIDForUPPath(smf_context.UPPath{&smf_context.UPNode{NodeID: nodeID, UPF: upf}})
	session := sm.PFCPContext[nodeID.IP.String()]
	session.RemoteSEID = 194
	sm.ChargingDataRef = "ref"
	sm.ChargingInfo = map[uint32]*smf_context.ChargingInfo{1: {RatingGroup: 5, UpfId: upf.UUID()}}
	sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}

	p.chargingRecovery.Store(true)
	report := func(sequence uint32, volume uint64) *message.SessionReportRequest {
		return message.NewSessionReportRequest(0, 0, session.LocalSEID, sequence, 0, ie.NewReportType(0, 0, 1, 0), ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(1), ie.NewURSEQN(sequence), ie.NewUsageReportTrigger(2, 1), ie.NewVolumeMeasurement(0x07, volume, volume, 0, 0, 0, 0)))
	}
	first := report(70, 42)
	cause, seid := p.HandleSessionReportRequest(first)
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Equal(t, uint64(194), seid)
	require.Zero(t, calls.Load(), "startup queue must not block on CHF")
	require.Len(t, sm.UrrReports, 1)
	cause, _ = p.HandleSessionReportRequest(first)
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Len(t, sm.UrrReports, 1, "PFCP retransmission must not enqueue twice")
	cause, _ = p.HandleSessionReportRequest(report(71, 43))
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Len(t, sm.UrrReports, 2)
	mixed := report(72, 99)
	mixed.ReportType = ie.NewReportType(0, 0, 1, 1)
	cause, _ = p.HandleSessionReportRequest(mixed)
	require.Equal(t, ie.CauseServiceNotSupported, cause, "paging/mixed reports stay gated")
	require.Len(t, sm.UrrReports, 2)
	require.Zero(t, calls.Load())
	p.chargingRecovery.Store(false)
	require.NoError(t, p.resumeChargingUntilReady(context.Background(), []*smf_context.SMContext{sm}))
	require.Empty(t, sm.UrrReports)
	require.Equal(t, int32(1), calls.Load())
	body := <-captured
	var volume int32
	for _, usage := range body.MultipleUnitUsage {
		for _, unit := range usage.UsedUnitContainer {
			volume += unit.TotalVolume
			require.Equal(t, []models.Chf_ConvCharging_Trigger{{TriggerType: models.Chf_ConvCharging_TriggerType_QUOTA_THRESHOLD, TriggerCategory: models.Chf_ConvCharging_TriggerCategory_IMMEDIATE_REPORT}, {TriggerType: models.Chf_ConvCharging_TriggerType_QUOTA_EXHAUSTED, TriggerCategory: models.Chf_ConvCharging_TriggerCategory_IMMEDIATE_REPORT}}, unit.Triggers)
		}
	}
	require.Equal(t, int32(85), volume)
	cause, _ = p.HandleSessionReportRequest(report(73, 44))
	require.Equal(t, ie.CauseRequestAccepted, cause)
	require.Equal(t, int32(2), calls.Load(), "normal processing resumes after recovery")
}
