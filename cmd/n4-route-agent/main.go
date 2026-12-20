// n4-route-agent runs once per local/remote PFCP pair in each Pod's
// network namespace. It owns only one preconfigured /32 route.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

type agent struct {
	mu          sync.Mutex
	local, peer string
	via         map[string]string
}

var device = map[string]string{"a": "net2", "b": "net3"}

func (a *agent) validate() error {
	seen := map[string]bool{}
	for _, addr := range []string{a.local, a.peer, a.via["a"], a.via["b"]} {
		ip, err := netip.ParseAddr(addr)
		if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || seen[addr] {
			return fmt.Errorf("expected distinct unicast IPv4 addresses, got %q", addr)
		}
		seen[addr] = true
	}
	return nil
}

func (a *agent) status(ctx context.Context) (string, error) {
	data, err := exec.CommandContext(ctx, "ip", "-j", "-4", "route", "show", "exact", a.peer+"/32").Output()
	if err != nil {
		return "", err
	}
	var entries []struct{ Dev, Gateway, Prefsrc string }
	if err = json.Unmarshal(data, &entries); err != nil {
		return "", err
	}
	if len(entries) == 0 {
		return "none", nil
	}
	if len(entries) == 1 {
		r := entries[0]
		for slot, via := range a.via {
			if r.Dev == device[slot] && r.Gateway == via && r.Prefsrc == a.local {
				return slot, nil
			}
		}
	}
	return "", fmt.Errorf("refusing to overwrite unmanaged route for %s", a.peer)
}

func (a *agent) action(ctx context.Context, action, slot string) (string, error) {
	via, ok := a.via[slot]
	if !ok {
		return "", errors.New("invalid path")
	}
	if action == "probe" {
		// Never infer standby reachability from a ping on the active route.
		err := exec.CommandContext(ctx, "ping", "-n", "-I", device[slot], "-c", "1", "-W", "1", via).Run()
		return slot, err
	}
	if action != "select" {
		return "", errors.New("invalid operation")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	current, err := a.status(ctx)
	if err != nil || current == slot {
		return current, err
	}
	out, err := exec.CommandContext(ctx, "ip", "-4", "route", "replace", a.peer+"/32", "via", via, "dev", device[slot], "src", a.local).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("route replace: %w: %s", err, out)
	}
	log.Printf("N4 %s -> %s: %s -> %s", a.local, a.peer, current, slot)
	return a.status(ctx)
}

func (a *agent) serve(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 1200*time.Millisecond)
	defer cancel()
	var result string
	var err error
	if r.URL.Path == "/status" {
		result, err = a.status(ctx)
	} else {
		result, err = a.action(ctx, r.PathValue("action"), r.PathValue("slot"))
	}
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			status = http.StatusGatewayTimeout
		}
		http.Error(w, err.Error(), status)
		return
	}
	fmt.Fprintln(w, result)
}

func main() {
	var a agent
	flag.StringVar(&a.local, "local", "", "local fixed N4 IPv4")
	flag.StringVar(&a.peer, "peer", "", "remote fixed N4 IPv4")
	viaA := flag.String("via-a", "", "remote net2 address")
	viaB := flag.String("via-b", "", "remote net3 address")
	socket := flag.String("socket", "", "Unix socket in a private node-local directory")
	flag.Parse()
	a.via = map[string]string{"a": *viaA, "b": *viaB}
	if err := a.validate(); err != nil {
		log.Fatal(err)
	}
	if *socket == "" {
		log.Fatal("missing -socket")
	}
	// Only remove an orphan socket after the previous listener is gone.
	if st, err := os.Lstat(*socket); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			log.Fatal("occupied socket path")
		}
		c, err := net.DialTimeout("unix", *socket, time.Second)
		if err == nil {
			c.Close()
			log.Fatal("agent already running")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			log.Fatal(err)
		}
		if err = os.Remove(*socket); err != nil {
			log.Fatal(err)
		}
	}
	ln, err := net.Listen("unix", *socket)
	if err != nil {
		log.Fatal(err)
	}
	if err = os.Chmod(*socket, 0660); err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /status", a.serve)
	mux.HandleFunc("POST /{action}/{slot}", a.serve)
	server := &http.Server{Handler: mux, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second}
	log.Fatal(server.Serve(ln))
}
