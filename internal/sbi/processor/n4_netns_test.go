//go:build linux && n4netns

package processor

import (
	"context"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"

	"github.com/free5gc/smf/internal/pfcp"
	"github.com/free5gc/smf/pkg/factory"
)

type pathTestConfig struct{ cfg *factory.Config }

func (c pathTestConfig) Config() *factory.Config { return c.cfg }

// Started only by test/n4-netns.sh in disposable user/network namespaces.
// One real PFCP server handles Heartbeats as the peer; no UE or gtp5g is needed.
func TestN4Namespaces(t *testing.T) {
	dir := os.Getenv("N4_TEST_DIR")
	if dir == "" {
		t.Skip("run test/n4-netns.sh")
	}
	peer := "10.206.0.8"
	local := "10.206.0.2"
	cfg := &factory.PFCP{PathGracePeriod: 700 * time.Millisecond, RetransTimeout: 100 * time.Millisecond,
		DispatchWorkerCount: 2, PathAgentDir: dir, PathPeers: []string{peer}}
	remote := os.Getenv("N4_TEST_REMOTE") == "1"
	if remote {
		local = peer
	}
	server := pfcp.NewPfcpServer(pathTestConfig{&factory.Config{Configuration: &factory.Configuration{PFCP: cfg}}}, local)
	const cpSEID, upSEID = 41, 52
	if remote {
		server.SetDispatch(func(msg message.Message, addr *net.UDPAddr) {
			if req, ok := msg.(*message.SessionModificationRequest); ok {
				cause := uint8(ie.CauseSessionContextNotFound)
				if addr.IP.String() == "10.206.0.2" && req.SEID() == upSEID && len(req.UpdateFAR) == 1 {
					cause = ie.CauseRequestAccepted
				}
				_ = server.SendPfcpResponse(message.NewSessionModificationResponse(0, 0, cpSEID, req.Sequence(), 0, ie.NewCause(cause)), addr)
				return
			}
			server.Dispatch(msg, addr)
		})
	}
	var wg sync.WaitGroup
	if err := server.Run(&wg); err != nil {
		t.Fatal(err)
	}
	defer func() { server.Stop(); wg.Wait() }()
	if remote {
		if err := os.WriteFile(dir+"/ready", []byte("ready"), 0600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		return
	}
	p := &Processor{paths: newHeartbeatPaths(cfg)}
	p.SetActivePFCPClient(server)
	upf := newActiveAssociationTestUPF(t)
	upf.NodeID.IP = net.ParseIP(peer).To4()
	_, generation := upf.AssociationStateAndGeneration()
	heartbeat := func() {
		t.Helper()
		if err := p.doPfcpHeartbeat(context.Background(), upf, peer); err != nil {
			t.Fatal(err)
		}
		if _, got := upf.AssociationStateAndGeneration(); got != generation {
			t.Fatal("association changed")
		}
	}
	modify := func() {
		t.Helper()
		req := message.NewSessionModificationRequest(0, 0, upSEID, 0, 0, ie.NewUpdateFAR(ie.NewFARID(1), ie.NewApplyAction(2)))
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		rsp, err := server.SendSessionModificationRequest(ctx, req, &net.UDPAddr{IP: net.ParseIP(peer), Port: 8805}, cpSEID)
		if err != nil {
			t.Fatal(err)
		}
		if cause, err := rsp.Cause.Cause(); err != nil || cause != ie.CauseRequestAccepted {
			t.Fatalf("modification rejected: %v %v", cause, err)
		}
	}
	link := func(name, state string) {
		if out, err := exec.Command("ip", "link", "set", name, state).CombinedOutput(); err != nil {
			t.Fatalf("%s: %v", out, err)
		}
	}
	heartbeat()
	modify()
	for _, failed := range []string{"net2", "net3", "net2"} {
		link(failed, "down")
		heartbeat()
		modify()
		link(failed, "up")
		heartbeat()
		t.Logf("survived %s failure, fixed endpoints, generation %d", failed, generation)
	}
	// The interface remains UP and its route still exists, but every outbound packet is lost.
	if out, err := exec.Command("tc", "qdisc", "add", "dev", "net3", "root", "netem", "loss", "100%").CombinedOutput(); err != nil {
		t.Fatalf("netem: %s %v", out, err)
	}
	heartbeat()
	modify()
	t.Logf("survived silent loss with original SEIDs %d/%d", cpSEID, upSEID)

	// Interrupt both legs. No false success and no endless switching.
	link("net2", "down")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.doPfcpHeartbeat(ctx, upf, peer); err != nil || ctx.Err() != nil || upf.IsAssociated() != nil || upf.IsAvailable() == nil {
		t.Fatalf("expected a retained but unavailable association: %v", err)
	}
	if out, err := exec.Command("tc", "qdisc", "del", "dev", "net3", "root").CombinedOutput(); err != nil {
		t.Fatalf("restore standby: %s %v", out, err)
	}
	heartbeat()
	if err := upf.IsAvailable(); err != nil {
		t.Fatal(err)
	}
	modify()
	t.Log("recovered on standby with original association and SEIDs")
}
