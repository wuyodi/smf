package factory

import (
	"testing"
	"time"
)

func TestPFCPPathConfig(t *testing.T) {
	p := PFCP{ListenAddr: "10.206.0.2", ExternalAddr: "10.206.0.2", NodeID: "10.206.0.2", HeartbeatInterval: time.Second}
	check := func(want bool) {
		t.Helper()
		valid, err := p.validate()
		if valid != want || (err == nil) != want {
			t.Fatalf("want %v, got %v %v", want, valid, err)
		}
	}
	check(true)
	p.PathGracePeriod = time.Second
	check(true)
	p.PathAgentDir = "/run/n4"
	check(false)
	p.PathPeers = []string{"10.206.0.8"}
	check(true)
	p.PathPeers = []string{"../peer"}
	check(false)
	p.PathPeers = []string{"10.206.0.8"}
	p.HeartbeatInterval = 0
	check(false)
}
