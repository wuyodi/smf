// Package n4path coordinates two fixed, pre-provisioned Linux N4 paths.
// Both agents are reached independently of N4 via node-local Unix sockets.
package n4path

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"
)

const AgentTimeout = 1500 * time.Millisecond

// Pair has one association lifecycle owner. Each endpoint exposes only
// status, probe and selection of a fixed slot, never arbitrary routes.
type Pair struct {
	Dir, Peer string
}

func (p Pair) call(ctx context.Context, side, action string) (string, error) {
	slot, err := p.request(ctx, side, action)
	if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
		return slot, err
	}
	if action == "status" {
		return p.request(ctx, side, action)
	}
	// A lost acknowledgement may follow a successful write. Never replay it blindly.
	if target, ok := strings.CutPrefix(action, "select/"); ok {
		if actual, checkErr := p.request(ctx, side, "status"); checkErr == nil && actual == target {
			return actual, nil
		}
	}
	return "", err
}

func (p Pair) request(ctx context.Context, side, action string) (string, error) {
	socket := filepath.Join(p.Dir, p.Peer+"."+side+".sock")
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	ctx, cancel := context.WithTimeout(ctx, AgentTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://agent/"+action, nil)
	if err != nil {
		return "", err
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", side, action, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 512))
	if err != nil {
		return "", err
	}
	if resp.StatusCode == http.StatusGatewayTimeout {
		return "", fmt.Errorf("%s %s: %w", side, action, context.DeadlineExceeded)
	}
	result := strings.TrimSpace(string(body))
	if resp.StatusCode != http.StatusOK || (result != "a" && result != "b" && result != "none") {
		return "", fmt.Errorf("%s %s: status %d: %s", side, action, resp.StatusCode, result)
	}
	return result, nil
}

func (p Pair) current(ctx context.Context) ([2]string, error) {
	var slots [2]string
	for i, side := range []string{"smf", "upf"} {
		slot, err := p.call(ctx, side, "status")
		if err != nil {
			return slots, err
		}
		slots[i] = slot
	}
	return slots, nil
}

// Probe uses the underlay, leaving the live PFCP routes untouched.
// An ICMP reply is only a readiness check. PFCP must confirm the change.
func (p Pair) Probe(ctx context.Context) (string, error) {
	slots, err := p.current(ctx)
	if err != nil {
		return "", err
	}
	active := slots[0]
	if active == "none" {
		active = slots[1]
	}
	target := "b"
	if active == "b" {
		target = "a"
	}
	if _, err = p.call(ctx, "smf", "probe/"+target); err != nil {
		// A link-down can remove one or both /32s. If the routes disagree
		// or are missing, repair the other slot if it is still reachable.
		if slots[0] == slots[1] && active != "none" {
			return "", err
		}
		if target == "b" {
			target = "a"
		} else {
			target = "b"
		}
		if _, err = p.call(ctx, "smf", "probe/"+target); err != nil {
			return "", err
		}
	}
	return target, nil
}

// Switch updates the return path first. Rollback is bounded independently
// of the failed operation and restores only this pair's prior routes.
func (p Pair) Switch(ctx context.Context, target string) (func() error, error) {
	if target != "a" && target != "b" {
		return nil, fmt.Errorf("unknown N4 path %q", target)
	}
	before, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	sides := [2]string{"smf", "upf"}
	var attempted [2]bool
	undo := func() error {
		recovery, cancel := context.WithTimeout(context.Background(), 2*AgentTimeout)
		defer cancel()
		var failures []error
		for i, side := range sides {
			if attempted[i] && before[i] != "none" {
				if _, err := p.call(recovery, side, "select/"+before[i]); err != nil {
					failures = append(failures, fmt.Errorf("rollback %s: %w", side, err))
				}
			}
		}
		return errors.Join(failures...)
	}
	for i := 1; i >= 0; i-- {
		if before[i] == target {
			continue
		}
		attempted[i] = true
		got, err := p.call(ctx, sides[i], "select/"+target)
		if err == nil && got != target {
			err = fmt.Errorf("unexpected %s path %q", sides[i], got)
		}
		if err != nil {
			return nil, errors.Join(err, undo())
		}
	}
	return undo, nil
}
