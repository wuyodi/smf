package context_test

import (
	"encoding/json"
	"net"
	"testing"

	"github.com/free5gc/openapi/models"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"

	"github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
)

func TestHandleReportsPreservesValidReportsWhenOneIsMalformed(t *testing.T) {
	nodeID := pfcptype.NodeID{
		NodeIdType: pfcptype.NodeIdTypeIpv4Address,
		IP:         net.ParseIP("192.0.2.101").To4(),
	}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })

	smContext := &context.SMContext{}
	reports := []*ie.IE{
		validUsageReport(101),
		ie.NewUsageReportWithinSessionModificationResponse(
			ie.NewUsageReportTrigger(0, 0x08),
		),
		validUsageReport(102),
	}

	err := smContext.HandleReports(reports, nodeID, "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "usage report[1]")
	require.Len(t, smContext.UrrReports, 2)
	require.Equal(t, uint32(101), smContext.UrrReports[0].UrrId)
	require.Equal(t, uint32(102), smContext.UrrReports[1].UrrId)
}

func TestHandleReportsAtomicallyRejectsPartialBatch(t *testing.T) {
	nodeID := pfcptype.NodeID{
		NodeIdType: pfcptype.NodeIdTypeIpv4Address,
		IP:         net.ParseIP("192.0.2.102").To4(),
	}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })

	smContext := &context.SMContext{}
	err := smContext.HandleReportsAtomically([]*ie.IE{
		validUsageReport(201),
		ie.NewUsageReportWithinSessionReportRequest(
			ie.NewUsageReportTrigger(0, 0x08),
		),
	}, nodeID, "")

	require.Error(t, err)
	require.Contains(t, err.Error(), "usage report[1]")
	require.Empty(t, smContext.UrrReports)
}

func validUsageReport(urrID uint32) *ie.IE {
	return ie.NewUsageReportWithinSessionModificationResponse(
		ie.NewURRID(urrID),
		ie.NewUsageReportTrigger(0, 0x08),
		ie.NewVolumeMeasurement(0x07, 300, 100, 200, 0, 0, 0),
	)
}

func TestUsageReportPreservesSequenceIncludingZero(t *testing.T) {
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.103").To4()}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })
	for _, seq := range []uint32{0, 7, 0xffffffff} {
		sm := &context.SMContext{}
		report := ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(3), ie.NewURSEQN(seq), ie.NewUsageReportTrigger(0, 0x08), ie.NewVolumeMeasurement(0x07, 300, 100, 200, 0, 0, 0))
		require.NoError(t, sm.HandleReportsAtomically([]*ie.IE{report}, nodeID, ""))
		data, err := json.Marshal(sm.UrrReports[0])
		require.NoError(t, err)
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &fields))
		raw, ok := fields["URSEQN"]
		require.True(t, ok, "Usage Report identity must survive checkpoint serialization")
		var saved uint32
		require.NoError(t, json.Unmarshal(raw, &saved))
		require.Equal(t, seq, saved)
	}
}

func TestUsageSequenceMalformedBatchDoesNotPartiallyApply(t *testing.T) {
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.104").To4()}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })
	for _, sequences := range [][]*ie.IE{{ie.New(ie.URSEQN, []byte{1, 2, 3})}, {ie.NewURSEQN(1), ie.NewURSEQN(2)}} {
		sm := &context.SMContext{UrrReports: []context.UsageReport{{UrrId: 99}}}
		children := append([]*ie.IE{ie.NewURRID(3), ie.NewUsageReportTrigger(0, 0x08)}, sequences...)
		bad := ie.NewUsageReportWithinSessionReportRequest(children...)
		require.Error(t, sm.HandleReportsAtomically([]*ie.IE{validUsageReport(1), bad}, nodeID, ""))
		require.Equal(t, []context.UsageReport{{UrrId: 99}}, sm.UrrReports)
	}
	sm := &context.SMContext{}
	require.NoError(t, sm.HandleReportsAtomically([]*ie.IE{validUsageReport(1)}, nodeID, ""))
	require.Nil(t, sm.UrrReports[0].URSEQN, "legacy absence must not become sequence zero")
}

func TestUsageSequenceDoesNotDiscardReorderedInput(t *testing.T) {
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.105").To4()}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })
	sm := &context.SMContext{}
	for _, seq := range []uint32{8, 7} {
		report := ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(3), ie.NewURSEQN(seq), ie.NewUsageReportTrigger(0, 0x08))
		require.NoError(t, sm.HandleReportsAtomically([]*ie.IE{report}, nodeID, ""))
	}
	require.Len(t, sm.UrrReports, 2)
	require.Equal(t, uint32(8), *sm.UrrReports[0].URSEQN)
	require.Equal(t, uint32(7), *sm.UrrReports[1].URSEQN)
}

func TestCombinedUsageTriggersPreserveOneVolumeAndOverride(t *testing.T) {
	nodeID := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.106").To4()}
	context.NewUPF(&nodeID, nil)
	t.Cleanup(func() { context.RemoveUPFNodeByNodeID(nodeID) })
	report := ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(3), ie.NewURSEQN(7), ie.NewUsageReportTrigger(2, 1), ie.NewVolumeMeasurement(7, 1008, 1008, 0, 0, 0, 0))
	sm := &context.SMContext{}
	require.NoError(t, sm.HandleReportsAtomically([]*ie.IE{report}, nodeID, ""))
	require.Len(t, sm.UrrReports, 1)
	require.Equal(t, uint64(1008), sm.UrrReports[0].TotalVolume)
	require.Equal(t, []models.Chf_ConvCharging_TriggerType{models.Chf_ConvCharging_TriggerType_QUOTA_THRESHOLD, models.Chf_ConvCharging_TriggerType_QUOTA_EXHAUSTED}, sm.UrrReports[0].ReportTypes)
	raw, err := json.Marshal(sm.UrrReports)
	require.NoError(t, err)
	var restored []context.UsageReport
	require.NoError(t, json.Unmarshal(raw, &restored))
	require.Equal(t, sm.UrrReports, restored)
	require.NoError(t, sm.HandleReportsAtomically([]*ie.IE{report}, nodeID, models.Chf_ConvCharging_TriggerType_FINAL))
	require.Empty(t, sm.UrrReports[1].ReportTypes)
	require.Equal(t, models.Chf_ConvCharging_TriggerType_FINAL, sm.UrrReports[1].ReportTpye)
}
