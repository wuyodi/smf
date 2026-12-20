package processor

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"

	"github.com/free5gc/smf/pkg/factory"
)

type fakePaths struct {
	probes              atomic.Int32
	unavailable         bool
	switches, rollbacks int
}

func (f *fakePaths) Probe(context.Context) (string, error) {
	f.probes.Add(1)
	if f.unavailable {
		return "", errors.New("standby down")
	}
	return "b", nil
}
func (f *fakePaths) Switch(context.Context, string) (func() error, error) {
	f.switches++
	return func() error { f.rollbacks++; return nil }, nil
}

func TestN4PathHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name                string
		switches, rollbacks int
		associated          bool
	}{
		{"normal", 0, 0, true},
		{"transient", 0, 0, true},
		{"switch", 1, 0, true},
		{"both down", 0, 0, true},
		{"verify fails", 1, 1, true},
		{"restart", 1, 0, false},
		{"invalid reply", 0, 0, false},
		{"cancel", 0, 0, false},
		{"grace only", 0, 0, false},
		{"other peer", 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upf := newActiveAssociationTestUPF(t)
			epoch := time.Now().Add(-time.Minute).Truncate(time.Second)
			upf.SetRecoveryTimeStamp(epoch)
			_, before := upf.AssociationStateAndGeneration()
			routes := &fakePaths{unavailable: tc.name == "both down"}
			paths := &heartbeatPaths{grace: 80 * time.Millisecond, retry: 10 * time.Millisecond, peers: map[string]pathSwitch{"192.0.2.10": routes}}
			if tc.name == "grace only" {
				paths.peers = nil
			}
			if tc.name == "other peer" {
				paths.peers = map[string]pathSwitch{"192.0.2.11": routes}
			}
			p := &Processor{paths: paths}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			started := time.Now()
			p.SetActivePFCPClient(&fakeActivePFCPClient{heartbeatCtx: func(call context.Context, addr *net.UDPAddr) (*message.HeartbeatResponse, error) {
				if addr.String() != "192.0.2.10:8805" {
					t.Fatal("changed PFCP endpoint")
				}
				calls++
				switch tc.name {
				case "cancel":
					cancel()
					return nil, context.Canceled
				case "invalid reply":
					return nil, errors.New("invalid recovery timestamp")
				case "transient":
					if calls == 1 {
						return nil, syscall.ENETUNREACH
					}
				case "normal":
				case "other peer":
					return nil, context.DeadlineExceeded
				default:
					if routes.switches == 0 {
						<-call.Done()
						return nil, call.Err()
					}
					if time.Since(started) < paths.grace {
						t.Fatal("early switch")
					}
					if tc.name == "verify fails" {
						return nil, context.DeadlineExceeded
					}
					if tc.name == "restart" {
						epoch = epoch.Add(time.Second)
					}
				}
				return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch)), nil
			}})
			err := p.doPfcpHeartbeat(ctx, upf, "test")
			_, after := upf.AssociationStateAndGeneration()
			if (err == nil) != tc.associated || (upf.IsAssociated() == nil) != tc.associated || (before == after) != tc.associated {
				t.Fatalf("unexpected association state: generation %d -> %d, err=%v", before, after, err)
			}
			if routes.switches != tc.switches || routes.rollbacks != tc.rollbacks {
				t.Fatalf("switches=%d rollbacks=%d", routes.switches, routes.rollbacks)
			}
			if tc.name == "both down" || tc.name == "verify fails" {
				if upf.IsAvailable() == nil {
					t.Fatal("admitted new session work during path outage")
				}
				tc.name = "normal"
				if err := p.doPfcpHeartbeat(ctx, upf, "test"); err != nil || upf.IsAvailable() != nil {
					t.Fatalf("failed to resume retained association: %v", err)
				}
				if _, gen := upf.AssociationStateAndGeneration(); gen != before {
					t.Fatal("replaced association on path recovery")
				}
			}
			if tc.name == "transient" && calls != 2 {
				t.Fatal("missing retry within grace")
			}
			if tc.name == "other peer" && calls != 1 {
				t.Fatal("changed unmanaged peer behavior")
			}
			if tc.name == "switch" && routes.probes.Load() == 0 {
				t.Fatal("switched without probe")
			}
		})
	}
}

func TestN4OutageRecoveryTimestamp(t *testing.T) {
	upf := newActiveAssociationTestUPF(t)
	epoch := time.Now().Truncate(time.Second)
	upf.SetRecoveryTimeStamp(epoch)
	_, generation := upf.AssociationStateAndGeneration()
	if !upf.SetN4Unavailable(generation, true) {
		t.Fatal("failed to gate new work")
	}
	if err := acceptHeartbeatRecoveryTime(upf, "test", generation, epoch.Add(-time.Second)); err != nil || upf.IsAvailable() == nil {
		t.Fatalf("an older heartbeat must leave the gate closed: %v", err)
	}
	if err := acceptHeartbeatRecoveryTime(upf, "test", generation, epoch.Add(time.Second)); err == nil || upf.IsAssociated() == nil {
		t.Fatal("a newer heartbeat must invalidate the retained association")
	}
	upf.EstablishAssociation(context.Background())
	if upf.SetN4Unavailable(generation, true) || upf.IsAvailable() != nil {
		t.Fatal("stale outage affected the replacement association")
	}
}

func TestPathConfigDisabledByDefault(t *testing.T) {
	if newHeartbeatPaths(nil) != nil || newHeartbeatPaths(&factory.PFCP{}) != nil {
		t.Fatal("unexpected HA default")
	}
}

func TestN4PathPreflightBeforeSetup(t *testing.T) {
	upf := newActiveAssociationTestUPF(t)
	routes := &fakePaths{}
	p := &Processor{}
	p.ConfigureN4Paths(&factory.PFCP{PathGracePeriod: 100 * time.Millisecond, RetransTimeout: 100 * time.Millisecond, PathPeers: []string{"192.0.2.10"}, PathAgentDir: "/run/n4"})
	p.paths.peers["192.0.2.10"] = routes
	epoch := time.Now().Truncate(time.Second)
	setups := 0
	p.SetActivePFCPClient(&fakeActivePFCPClient{
		heartbeatCtx: func(ctx context.Context, addr *net.UDPAddr) (*message.HeartbeatResponse, error) {
			if routes.switches == 0 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return message.NewHeartbeatResponse(1, ie.NewRecoveryTimeStamp(epoch)), nil
		},
		setup: func(addr *net.UDPAddr) (*message.AssociationSetupResponse, error) {
			if routes.switches != 1 {
				t.Fatal("setup before verifying reachable path")
			}
			setups++
			return message.NewAssociationSetupResponse(2, ie.NewNodeIDHeuristic(addr.IP.String()),
				ie.NewCause(ie.CauseRequestAccepted), ie.NewRecoveryTimeStamp(epoch)), nil
		},
	})
	if err := p.setupPfcpAssociation(context.Background(), upf, "test"); err != nil || setups != 1 {
		t.Fatalf("setup calls=%d, error=%v", setups, err)
	}
}
