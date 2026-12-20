package message_test

import (
	"net"
	"testing"

	"github.com/free5gc/smf/internal/context"
	pfcp_message "github.com/free5gc/smf/internal/pfcp/message"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
)

func TestRestorationPreservesRulesAndRejectsUncertainState(t *testing.T) {
	initDirectBuilderTestContext(t)
	upf := context.NewUPF(testNodeID, nil)
	sm := context.NewSMContext("imsi-208930000000501", 1)
	t.Cleanup(func() { context.RemoveSMContext(sm.Ref) })
	sm.SetState(context.Active)
	sm.PDUAddress = net.ParseIP("10.60.0.1")
	bar := &context.BAR{BARID: 1, State: context.RULE_CREATE}
	far := &context.FAR{FARID: 2, State: context.RULE_CREATE, BAR: bar, ApplyAction: pfcptype.ApplyAction{Forw: true},
		ForwardingParameters: &context.ForwardingParameters{DestinationInterface: pfcptype.DestinationInterface{InterfaceValue: pfcptype.DestinationInterfaceCore}}}
	qer := &context.QER{QERID: 3, State: context.RULE_CREATE, QFI: &pfcptype.QFI{QFI: 1}}
	urr := &context.URR{URRID: 4, MeasureMethod: context.MesureMethodVol}
	sm.RegisterUrr(upf.UUID(), urr)
	sm.SetUrrState(upf.UUID(), 4, context.RULE_CREATE)
	pdr := &context.PDR{PDRID: 5, State: context.RULE_CREATE, FAR: far, QER: []*context.QER{qer}, URR: []*context.URR{urr},
		PDI: context.PDI{SourceInterface: pfcptype.SourceInterface{InterfaceValue: pfcptype.SourceInterfaceAccess},
			LocalFTeid:  &pfcptype.FTEID{V4: true, Teid: 101, Ipv4Address: net.ParseIP("10.4.0.1").To4()},
			UEIPAddress: &pfcptype.UEIPAddress{V4: true, Ipv4Address: sm.PDUAddress.To4()}}}
	pc := &context.PFCPSessionContext{LocalSEID: 33, RemoteSEID: 44, PDRs: map[uint16]*context.PDR{5: pdr}}
	sm.PFCPContext[testNodeID.ResolveNodeIdToIp().String()] = pc
	req, err := pfcp_message.BuildSessionRestorationRequest(sm, upf)
	require.NoError(t, err)
	require.Len(t, req.CreatePDR, 1)
	require.Len(t, req.CreateFAR, 1)
	require.Len(t, req.CreateQER, 1)
	require.Len(t, req.CreateURR, 1)
	require.NotNil(t, req.CreateBAR)
	fseid, err := req.CPFSEID.FSEID()
	require.NoError(t, err)
	require.Equal(t, uint64(33), fseid.SEID)
	pdi, err := req.CreatePDR[0].PDI()
	require.NoError(t, err)
	var tunnelIE *ie.IE
	for _, field := range pdi {
		if field.Type == ie.FTEID {
			tunnelIE = field
		}
	}
	require.NotNil(t, tunnelIE)
	teid, err := tunnelIE.FTEID()
	require.NoError(t, err)
	require.Equal(t, uint32(101), teid.TEID)
	require.Equal(t, uint64(44), pc.RemoteSEID)
	require.Equal(t, context.RULE_CREATE, pdr.State)
	require.Equal(t, context.RULE_CREATE, sm.GetUrrState(upf.UUID(), 4))
	pdr.State = context.RULE_UPDATE
	_, err = pfcp_message.BuildSessionRestorationRequest(sm, upf)
	require.ErrorContains(t, err, "uncommitted")
	pdr.State = context.RULE_CREATE
	urr.VolumeQuota = 100
	_, err = pfcp_message.BuildSessionRestorationRequest(sm, upf)
	require.ErrorContains(t, err, "durable usage")
	require.ErrorIs(t, err, pfcp_message.ErrURRRestoration)
	urr.VolumeQuota = 0
	urr.MeasureMethod = "unsupported"
	_, err = pfcp_message.BuildSessionRestorationRequest(sm, upf)
	require.ErrorIs(t, err, pfcp_message.ErrURRRestoration)
	urr.MeasureMethod = context.MesureMethodVol
	sm.SetState(context.ModificationPending)
	_, err = pfcp_message.BuildSessionRestorationRequest(sm, upf)
	require.ErrorContains(t, err, "stable active")
}
