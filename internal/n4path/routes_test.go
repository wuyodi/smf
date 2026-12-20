package n4path

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestAgentTimeoutRecovery(t *testing.T) {
	p := Pair{Dir: t.TempDir(), Peer: "192.0.2.8"}
	ln, err := net.Listen("unix", filepath.Join(p.Dir, p.Peer+".smf.sock"))
	if err != nil {
		t.Fatal(err)
	}
	var reads, writes atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			if reads.Add(1) == 1 {
				w.WriteHeader(http.StatusGatewayTimeout)
				return
			}
		case "/select/b", "/select/a":
			writes.Add(1)
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		fmt.Fprintln(w, "b")
	})}
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(func() { _ = server.Close() })
	for _, action := range []string{"status", "select/b"} {
		got, err := p.call(context.Background(), "smf", action)
		if err != nil || got != "b" {
			t.Fatalf("%s: %s %v", action, got, err)
		}
	}
	if _, err := p.call(context.Background(), "smf", "select/a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unconfirmed selection: %v", err)
	}
	if writes.Load() != 2 || reads.Load() != 4 {
		t.Fatalf("reads=%d writes=%d", reads.Load(), writes.Load())
	}
}

func TestPairSwitchRollback(t *testing.T) {
	for _, partial := range []bool{true, false} {
		t.Run(fmt.Sprintf("partial_%v", partial), func(t *testing.T) {
			p := Pair{Dir: t.TempDir(), Peer: "192.0.2.8"}
			var mu sync.Mutex
			slots := map[string]string{"smf": "a", "upf": "a"}
			for _, side := range []string{"smf", "upf"} {
				ln, err := net.Listen("unix", filepath.Join(p.Dir, p.Peer+"."+side+".sock"))
				if err != nil {
					t.Fatal(err)
				}
				s := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					switch r.URL.Path {
					case "/status":
					case "/probe/b":
						fmt.Fprintln(w, "b")
						return
					case "/select/a":
						slots[side] = "a"
					case "/select/b":
						if side == "smf" && slots["upf"] != "b" {
							t.Error("SMF moved before UPF")
						}
						slots[side] = "b"
						if partial && side == "smf" {
							http.Error(w, "lost acknowledgement", 503)
							return
						}
					default:
						t.Errorf("unexpected action %s", r.URL.Path)
					}
					fmt.Fprintln(w, slots[side])
				})}
				go func() { _ = s.Serve(ln) }()
				t.Cleanup(func() { _ = s.Close() })
			}
			ctx := context.Background()
			target, err := p.Probe(ctx)
			if err != nil || target != "b" {
				t.Fatalf("probe=%s, %v", target, err)
			}
			undo, err := p.Switch(ctx, target)
			if partial && err == nil {
				t.Fatal("accepted partial switch")
			}
			if !partial {
				if err != nil {
					t.Fatal(err)
				}
				if got, err := p.current(ctx); err != nil || got != [2]string{"b", "b"} {
					t.Fatalf("switched %v %v", got, err)
				}
				if err := undo(); err != nil {
					t.Fatal(err)
				}
			}
			if got, err := p.current(ctx); err != nil || got != [2]string{"a", "a"} {
				t.Fatalf("rollback %v %v", got, err)
			}
		})
	}
}
