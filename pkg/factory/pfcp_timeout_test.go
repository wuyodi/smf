package factory

import (
	"testing"
	"time"
)

func TestPFCPRetransmissionTimeoutBounds(t *testing.T) {
	for _, timeout := range []time.Duration{0, 100 * time.Millisecond, 3 * time.Second, 10 * time.Second, -time.Second, time.Millisecond, 11 * time.Second} {
		p := &PFCP{ListenAddr: "127.0.0.1", ExternalAddr: "127.0.0.1", NodeID: "127.0.0.1", RetransTimeout: timeout}
		cfg := &Config{Configuration: &Configuration{PFCP: p}}
		valid := timeout == 0 || (timeout >= 100*time.Millisecond && timeout <= 10*time.Second)
		ok, err := p.validate()
		if ok != valid || (err != nil) == valid {
			t.Fatalf("timeout=%s ok=%v err=%v", timeout, ok, err)
		}
		got, retries := cfg.GetPfcpRetransTimer()
		want := timeout
		if timeout == 0 || !valid {
			want = PfcpDefaultRetransTimeout
		}
		if got != want || retries != PfcpDefaultMaxRetrans {
			t.Fatalf("got=%s/%d want=%s", got, retries, want)
		}
	}
	var cfg *Config
	got, _ := cfg.GetPfcpRetransTimer()
	if got != PfcpDefaultRetransTimeout {
		t.Fatal(got)
	}
}

func TestReportReplayWindowDoesNotFollowFastOutboundRetry(t *testing.T) {
	for _, input := range []struct{ timeout, want time.Duration }{
		{0, 12 * time.Second}, {100 * time.Millisecond, 12 * time.Second}, {time.Second, 12 * time.Second}, {10 * time.Second, 40 * time.Second},
	} {
		cfg := &Config{Configuration: &Configuration{PFCP: &PFCP{RetransTimeout: input.timeout}}}
		if got := cfg.GetPfcpReportReplayWindow(); got != input.want {
			t.Fatalf("timeout %v: replay %v, want %v", input.timeout, got, input.want)
		}
	}
	var cfg *Config
	if cfg.GetPfcpReportReplayWindow() != 12*time.Second {
		t.Fatal("nil config must retain default protection")
	}
}
