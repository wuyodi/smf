package processor

import (
	"context"
	"fmt"
	"net"
	"testing"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

type restorationClient struct {
	fakeActivePFCPClient
	respond func(uint64) (*message.SessionEstablishmentResponse, error)
	calls   int
}

func (c *restorationClient) SendSessionEstablishmentRequest(_ context.Context, req *message.SessionEstablishmentRequest, _ *net.UDPAddr, seid uint64) (*message.SessionEstablishmentResponse, error) {
	c.calls++
	if len(req.CreatePDR) != 1 {
		return nil, fmt.Errorf("missing restored PDR")
	}
	return c.respond(seid)
}

func TestUPFRestorationCommitsOnlyValidatedResponse(t *testing.T) {
	initAssociationReleaseTestContext(t)
	self := smf_context.GetSelf()
	oldNode, oldAddress := self.CPNodeID, self.ExternalAddr
	t.Cleanup(func() { self.CPNodeID, self.ExternalAddr = oldNode, oldAddress })
	self.CPNodeID = pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.1").To4()}
	self.ExternalAddr = "192.0.2.1"
	upf := smf_context.NewUPF(&pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.210").To4()}, nil)
	upf.EstablishAssociation(context.Background())
	t.Cleanup(upf.CancelAssociation)
	for _, mode := range []string{"accepted", "optional-absent", "timeout", "rejected", "changed-ip", "malformed-ip", "malformed-teid"} {
		t.Run(mode, func(t *testing.T) {
			sm := smf_context.NewSMContext("restore-"+mode, 1)
			t.Cleanup(func() { smf_context.RemoveSMContext(sm.Ref) })
			sm.SetState(smf_context.Active)
			sm.PDUAddress = net.ParseIP("10.60.0.1")
			pdr := &smf_context.PDR{PDRID: 1, State: smf_context.RULE_CREATE, FAR: &smf_context.FAR{FARID: 1, State: smf_context.RULE_CREATE}}
			pc := &smf_context.PFCPSessionContext{LocalSEID: 10, RemoteSEID: 20, PDRs: map[uint16]*smf_context.PDR{1: pdr}}
			sm.PFCPContext["192.0.2.210"] = pc
			client := &restorationClient{respond: func(seid uint64) (*message.SessionEstablishmentResponse, error) {
				if mode == "timeout" {
					return nil, fmt.Errorf("timeout")
				}
				cause := uint8(ie.CauseRequestAccepted)
				if mode == "rejected" {
					cause = ie.CauseRequestRejected
				}
				ies := []*ie.IE{ie.NewCause(cause), ie.NewFSEID(30, net.ParseIP("192.0.2.210"), nil)}
				if mode == "optional-absent" {
					ies = append(ies, ie.NewCreatedPDR(ie.NewPDRID(1)))
				}
				if mode == "changed-ip" {
					ies = append(ies, ie.NewCreatedPDR(ie.NewPDRID(1), ie.NewUEIPAddress(2, "10.60.0.9", "", 0, 0)))
				}
				if mode == "malformed-ip" {
					ies = append(ies, ie.NewCreatedPDR(ie.NewPDRID(1), ie.New(ie.UEIPAddress, []byte{2})))
				}
				if mode == "malformed-teid" {
					ies = append(ies, ie.NewCreatedPDR(ie.NewPDRID(1), ie.New(ie.FTEID, []byte{1})))
				}
				return message.NewSessionEstablishmentResponse(0, 0, seid, 1, 0, ies...), nil
			}}
			p := &Processor{}
			p.SetActivePFCPClient(client)
			sessions := []*smf_context.SMContext{sm}
			var isolated []*smf_context.SMContext
			if mode == "accepted" {
				bad := smf_context.NewSMContext("uncommitted", 1)
				t.Cleanup(func() { smf_context.RemoveSMContext(bad.Ref) })
				bad.SetState(smf_context.Active)
				bad.PDUAddress = net.ParseIP("10.60.0.2")
				uncommitted := *pdr
				uncommitted.URR = []*smf_context.URR{{URRID: 4}}
				bad.PFCPContext["192.0.2.210"] = &smf_context.PFCPSessionContext{
					LocalSEID: 11, RemoteSEID: 21, PDRs: map[uint16]*smf_context.PDR{1: &uncommitted},
				}
				sessions = append([]*smf_context.SMContext{bad}, sessions...)
			}
			err := p.restoreUPFSessions(context.Background(), upf, sessions, func(failed *smf_context.SMContext) {
				isolated = append(isolated, failed)
			})
			if mode == "accepted" {
				require.Len(t, isolated, 1)
				require.Same(t, sessions[0], isolated[0])
				require.Zero(t, isolated[0].PFCPContext["192.0.2.210"].RemoteSEID)
			} else {
				require.Empty(t, isolated)
			}
			require.Equal(t, 1, client.calls, "request must be sent exactly once; restoration error: %v", err)
			if mode == "accepted" || mode == "optional-absent" {
				require.NoError(t, err)
				require.Equal(t, uint64(30), pc.RemoteSEID)
			} else {
				require.Error(t, err)
				require.Zero(t, pc.RemoteSEID)
			}
			require.Equal(t, "10.60.0.1", sm.PDUAddress.String())
			require.Equal(t, smf_context.Active, sm.State())
		})
	}
}
