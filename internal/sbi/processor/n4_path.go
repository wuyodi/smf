package processor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"

	"github.com/wmnsk/go-pfcp/message"

	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/smf/internal/n4path"
	"github.com/free5gc/smf/pkg/factory"
)

var errN4Unavailable = errors.New("N4 path unavailable")

type pathSwitch interface {
	Probe(context.Context) (string, error)
	Switch(context.Context, string) (func() error, error)
}

type heartbeatPaths struct {
	grace, retry time.Duration
	peers        map[string]pathSwitch
}

// ConfigureN4Paths must run before starting any PFCP worker.
func (p *Processor) ConfigureN4Paths(cfg *factory.PFCP) {
	p.paths = newHeartbeatPaths(cfg)
}

func newHeartbeatPaths(cfg *factory.PFCP) *heartbeatPaths {
	if cfg == nil || cfg.PathGracePeriod <= 0 {
		return nil
	}
	retry := cfg.RetransTimeout
	if retry <= 0 {
		retry = factory.PfcpDefaultRetransTimeout
	}
	paths := &heartbeatPaths{grace: cfg.PathGracePeriod, retry: retry, peers: make(map[string]pathSwitch)}
	for _, peer := range cfg.PathPeers {
		paths.peers[peer] = n4path.Pair{Dir: cfg.PathAgentDir, Peer: peer}
	}
	return paths
}

func pathFailure(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EHOSTUNREACH) || errors.Is(err, syscall.ENETDOWN) || errors.Is(err, syscall.EHOSTDOWN)
}

// pathHeartbeat runs under the existing single lifecycle owner for this UPF.
// Success still goes through the caller's generation and restart checks.
// A configured grace window includes the FIRST transaction, not an additional
// delay after its retries. No session operation or Association Setup is replayed.
func (p *Processor) pathHeartbeat(ctx context.Context, client ActivePFCPClient, peer *net.UDPAddr) (*message.HeartbeatResponse, error) {
	paths := p.paths
	if paths == nil {
		return client.SendHeartbeatRequest(ctx, peer)
	}
	routes := paths.peers[peer.IP.String()]
	if routes == nil && len(paths.peers) > 0 {
		return client.SendHeartbeatRequest(ctx, peer)
	}

	window, stop := context.WithTimeout(ctx, paths.grace)
	defer stop()
	// Delay the standby probe so normal, promptly answered heartbeats have
	// no control-plane traffic. The callback never changes a route.
	ready := make(chan string, 1)
	if routes != nil {
		probe := time.AfterFunc(min(paths.retry, paths.grace/2), func() {
			slot, err := routes.Probe(window)
			if err == nil {
				ready <- slot
			}
		})
		defer probe.Stop()
	}
	var failure error
	for window.Err() == nil {
		started := time.Now()
		response, err := client.SendHeartbeatRequest(window, peer)
		if err == nil || !pathFailure(err) {
			return response, err
		}
		failure = err
		// A local unreachable error may be immediate. Avoid a busy loop.
		if remaining := paths.retry - time.Since(started); remaining > 0 {
			select {
			case <-window.Done():
			case <-time.After(remaining):
			}
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if failure == nil {
		failure = context.DeadlineExceeded
	}
	if routes == nil {
		return nil, failure
	}

	logger.MainLog.Warnf("N4 grace expired for %v (%s): %v", peer, paths.grace, failure)
	change, cancel := context.WithTimeout(ctx, 3*n4path.AgentTimeout)
	defer cancel()
	var target string
	select {
	case target = <-ready:
	default:
		// One bounded final check covers a standby that recovered during grace.
		slot, err := routes.Probe(change)
		if err != nil {
			return nil, fmt.Errorf("%w: standby unavailable for %v: %w", errN4Unavailable, peer, err)
		}
		target = slot
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	undo, err := routes.Switch(change, target)
	if err != nil {
		return nil, fmt.Errorf("%w: switch N4 for %v: %w", errN4Unavailable, peer, err)
	}
	verify, finish := context.WithTimeout(ctx, paths.grace)
	defer finish()
	response, err := client.SendHeartbeatRequest(verify, peer)
	if err != nil {
		verifyErr := errors.Join(fmt.Errorf("verify N4 path %s for %v: %w", target, peer, err), undo())
		if pathFailure(err) {
			return nil, errors.Join(errN4Unavailable, verifyErr)
		}
		return nil, verifyErr
	}
	logger.MainLog.Infof("N4 path %s for %v answered Heartbeat, checking peer recovery timestamp", target, peer)
	return response, nil
}
