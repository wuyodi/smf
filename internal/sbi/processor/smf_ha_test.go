package processor

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func TestSMFHAResumesOnlyUnchangedPeerWithoutSetup(t *testing.T) {
	t.Setenv("SMF_HA_RESTORE_UPF", "0")
	for _, kind := range []string{"same", "newer", "older", "missing", "unreachable", "canceled"} {
		t.Run(kind, func(t *testing.T) {
			id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.49").To4()}
			u := smf_context.NewUPF(&id, nil)
			epoch := time.Now().Add(-time.Hour).Truncate(time.Second)
			u.SetRecoveryTimeStamp(epoch)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			p := &Processor{}
			p.SetActivePFCPClient(&fakeActivePFCPClient{
				setup: func(*net.UDPAddr) (*message.AssociationSetupResponse, error) {
					t.Fatal("destructive setup called")
					return nil, nil
				},
				heartbeat: func(*net.UDPAddr) (*message.HeartbeatResponse, error) {
					switch kind {
					case "newer":
						return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch.Add(time.Second))), nil
					case "older":
						return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch.Add(-time.Second))), nil
					case "missing":
						return message.NewHeartbeatResponse(1, nil), nil
					case "unreachable":
						return nil, errors.New("unreachable")
					case "canceled":
						cancel()
					}
					return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch)), nil
				},
			})
			err := p.resumeSMFHAAssociation(ctx, u)
			if kind == "same" {
				require.NoError(t, err)
				require.NoError(t, u.IsAssociated())
			} else {
				require.Error(t, err)
				require.Equal(t, smf_context.AssociationDown, u.AssociationState())
			}
		})
	}
}

func TestSMFHARebuildsOnlyConfirmedNewPeer(t *testing.T) {
	t.Setenv("SMF_HA_RESTORE_UPF", "1")
	initAssociationReleaseTestContext(t)
	for _, mode := range []string{"accepted", "older", "setup-timeout", "setup-rejected", "epoch-changed", "session-timeout", "unstable"} {
		t.Run(mode, func(t *testing.T) {
			id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.211").To4()}
			upf := smf_context.NewUPF(&id, nil)
			defer upf.CancelAssociation()
			old := time.Now().Add(-time.Hour).Truncate(time.Second)
			upf.SetRecoveryTimeStamp(old)
			epoch := old.Add(time.Second)
			if mode == "older" {
				epoch = old.Add(-time.Second)
			}
			sm := smf_context.NewSMContext("paired-"+mode, 1)
			defer smf_context.RemoveSMContext(sm.Ref)
			sm.SetState(smf_context.Active)
			sm.PDUAddress = net.ParseIP("10.60.0.1")
			pdr := &smf_context.PDR{PDRID: 1, State: smf_context.RULE_CREATE, FAR: &smf_context.FAR{FARID: 1, State: smf_context.RULE_CREATE}}
			pc := &smf_context.PFCPSessionContext{NodeID: id, LocalSEID: 10, RemoteSEID: 20, PDRs: map[uint16]*smf_context.PDR{1: pdr}}
			sm.PFCPContext[id.ResolveNodeIdToIp().String()] = pc
			if mode == "unstable" {
				pc.PDRs = nil
			}
			setupCalls := 0
			client := &restorationClient{respond: func(seid uint64) (*message.SessionEstablishmentResponse, error) {
				if mode == "session-timeout" {
					return nil, errors.New("uncertain")
				}
				return message.NewSessionEstablishmentResponse(0, 0, seid, 1, 0, ie.NewCause(ie.CauseRequestAccepted), ie.NewFSEID(30, id.IP, nil)), nil
			}}
			client.heartbeat = func(*net.UDPAddr) (*message.HeartbeatResponse, error) {
				return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch)), nil
			}
			client.setup = func(*net.UDPAddr) (*message.AssociationSetupResponse, error) {
				setupCalls++
				if mode == "setup-timeout" {
					return nil, errors.New("uncertain")
				}
				cause := uint8(ie.CauseRequestAccepted)
				if mode == "setup-rejected" {
					cause = ie.CauseRequestRejected
				}
				confirmed := epoch
				if mode == "epoch-changed" {
					confirmed = confirmed.Add(time.Second)
				}
				return message.NewAssociationSetupResponse(1, ie.NewCause(cause), ie.NewRecoveryTimeStamp(confirmed)), nil
			}
			p := &Processor{}
			p.SetActivePFCPClient(client)
			err := p.resumeSMFHAAssociation(context.Background(), upf)
			if mode == "accepted" {
				require.NoError(t, err)
				require.NoError(t, upf.IsAssociated())
				require.Equal(t, uint64(30), pc.RemoteSEID)
			} else {
				require.Error(t, err)
				require.Error(t, upf.IsAssociated())
			}
			if mode == "older" || mode == "unstable" {
				require.Zero(t, setupCalls)
			} else {
				require.Equal(t, 1, setupCalls)
			}
			if mode == "accepted" || mode == "session-timeout" {
				require.Equal(t, 1, client.calls)
			} else {
				require.Zero(t, client.calls)
			}
			require.Equal(t, "10.60.0.1", sm.PDUAddress.String())
		})
	}
}

func TestSMFHAWaitsForPeerWithoutRepeatingSetup(t *testing.T) {
	t.Setenv("SMF_HA_RESTORE_UPF", "1")
	id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.212")}
	upf := smf_context.NewUPF(&id, nil)
	defer upf.CancelAssociation()
	epoch := time.Now().Truncate(time.Second)
	upf.SetRecoveryTimeStamp(epoch)
	calls := 0
	p := &Processor{}
	p.SetActivePFCPClient(&fakeActivePFCPClient{
		setup: func(*net.UDPAddr) (*message.AssociationSetupResponse, error) {
			t.Fatal("unchanged peer must not receive setup")
			return nil, nil
		},
		heartbeat: func(*net.UDPAddr) (*message.HeartbeatResponse, error) {
			calls++
			if calls == 1 {
				return nil, errors.New("temporarily unreachable")
			}
			return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch)), nil
		},
	})
	require.NoError(t, p.resumeSMFHAAssociation(context.Background(), upf))
	require.Equal(t, 2, calls)
	require.NoError(t, upf.IsAssociated())
}

func TestSMFHAWaitingForPeerIsCancelable(t *testing.T) {
	t.Setenv("SMF_HA_RESTORE_UPF", "1")
	id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.213")}
	upf := smf_context.NewUPF(&id, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	p := &Processor{}
	p.SetActivePFCPClient(&fakeActivePFCPClient{
		setup: func(*net.UDPAddr) (*message.AssociationSetupResponse, error) {
			t.Fatal("unreachable peer must not receive setup")
			return nil, nil
		},
		heartbeat: func(*net.UDPAddr) (*message.HeartbeatResponse, error) { return nil, errors.New("unreachable") },
	})
	require.ErrorIs(t, p.resumeSMFHAAssociation(ctx, upf), context.DeadlineExceeded)
	require.Equal(t, smf_context.AssociationDown, upf.AssociationState())
}
