package pfcp

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/free5gc/smf/pkg/factory"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func TestSessionReportWriteFailureReplaysWithoutRepeatingProcedure(t *testing.T) {
	connection := &scriptedResponseConn{writes: make(chan error, 4), closed: make(chan struct{})}
	server := NewPfcpServer(&fakeSmf{cfg: &factory.Config{}}, "127.0.0.1")
	server.conn = connection
	server.SetSessionReportHandler(&fakeSessionReportHandler{cause: ie.CauseRequestAccepted, remoteSEID: 44})
	var handled atomic.Int32
	finished := make(chan struct{}, 4)
	server.SetDispatch(func(msg message.Message, addr *net.UDPAddr) {
		handled.Add(1)
		server.Dispatch(msg, addr)
		finished <- struct{}{}
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go server.main(&wg)
	go server.dispatcher(&wg)
	t.Cleanup(func() { server.Stop(); wg.Wait() })
	peer := &net.UDPAddr{IP: net.ParseIP("192.0.2.86"), Port: PfcpPort}
	request := message.NewSessionReportRequest(0, 0, 33, 96, 0, ie.NewReportType(0, 0, 1, 0))
	server.transactionHandler(request, peer)
	if err := waitForResponseWrite(t, connection.writes); err == nil {
		t.Fatal("expected injected local write failure")
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("dispatch did not finish")
	}
	rx, found := server.loadRxTransaction(TransactionID(peer, request.Sequence()))
	if !found {
		t.Fatal("completed Session Report lost its replay response after local write failure")
	}
	rx.mu.Lock()
	packet := append([]byte(nil), rx.msgBuf...)
	retained := !rx.done && !rx.handling && rx.timer != nil
	rx.mu.Unlock()
	if !retained {
		t.Fatal("failed write must retain bounded response cache")
	}
	parsed, err := message.Parse(packet)
	if err != nil {
		t.Fatal(err)
	}
	response, ok := parsed.(*message.SessionReportResponse)
	if !ok || response.SEID() != 44 || response.Sequence() != request.Sequence() {
		t.Fatalf("incorrect replay response: %v", parsed)
	}
	assertCause(t, response.Cause, ie.CauseRequestAccepted)
	for attempt := 0; attempt < 2; attempt++ {
		server.transactionHandler(request, peer)
		if err := waitForResponseWrite(t, connection.writes); err != nil {
			t.Fatal(err)
		}
		if got := handled.Load(); got != 1 {
			t.Fatalf("procedure ran %d times after response retry; want 1", got)
		}
	}
	rx.mu.Lock()
	generation := rx.timerGeneration
	rx.mu.Unlock()
	rx.expire(generation)
	if _, found := server.loadRxTransaction(rx.id); found {
		t.Fatal("response cache did not expire")
	}
}
