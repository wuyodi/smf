package pfcp

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func TestPFCPDrainKeepsSocketAvailableForClaimedHandler(t *testing.T) {
	s := startDispatcherRecoveryServer(t, 2)
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer peer.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	handlerDone := make(chan error, 1)
	s.SetDispatch(func(m message.Message, addr *net.UDPAddr) {
		if m.Sequence() != 11 {
			handlerDone <- fmt.Errorf("new request admitted during drain")
			return
		}
		close(entered)
		<-release
		// Finishing a handler may need another PFCP transaction before its reply.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := s.SendHeartbeatRequest(ctx, addr)
		if err == nil {
			err = s.SendPfcpResponse(message.NewHeartbeatResponse(m.Sequence(), ie.NewRecoveryTimeStamp(time.Now())), addr)
		}
		handlerDone <- err
	})
	address := peer.LocalAddr().(*net.UDPAddr)
	s.transactionHandler(message.NewHeartbeatRequest(11, ie.NewRecoveryTimeStamp(time.Now()), nil), address)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, s.Drain(short), context.DeadlineExceeded)
	require.False(t, isServerStopped(s.stopCh), "drain timeout must not close UDP")
	s.transactionHandler(message.NewNodeReportRequest(12), address)
	require.Eventually(t, func() bool { _, exists := s.loadRxTransaction(TransactionID(address, 12)); return !exists }, time.Second, time.Millisecond)
	drained := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drained <- s.Drain(ctx)
		}()
	}
	unblock()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(2*time.Second)))
	buf := make([]byte, 2048)
	n, from, err := peer.ReadFromUDP(buf)
	require.NoError(t, err)
	outbound, err := message.Parse(buf[:n])
	require.NoError(t, err)
	request, ok := outbound.(*message.HeartbeatRequest)
	require.True(t, ok)
	response := message.NewHeartbeatResponse(request.Sequence(), ie.NewRecoveryTimeStamp(time.Now()))
	packet := make([]byte, response.MarshalLen())
	require.NoError(t, response.MarshalTo(packet))
	_, err = peer.WriteToUDP(packet, from)
	require.NoError(t, err)
	n, _, err = peer.ReadFromUDP(buf)
	require.NoError(t, err)
	final, err := message.Parse(buf[:n])
	require.NoError(t, err)
	require.Equal(t, uint32(11), final.Sequence())
	require.NoError(t, <-handlerDone)
	require.NoError(t, <-drained)
	require.NoError(t, <-drained)
	require.NoError(t, s.Drain(context.Background()))
}

func TestPFCPDrainReleasesPanickingHandler(t *testing.T) {
	s := startDispatcherRecoveryServer(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	s.SetDispatch(func(message.Message, *net.UDPAddr) { close(entered); <-release; panic("injected handler panic") })
	s.transactionHandler(message.NewHeartbeatRequest(13, ie.NewRecoveryTimeStamp(time.Now()), nil), testPeerAddr)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, s.Drain(ctx), context.DeadlineExceeded)
	unblock()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	require.NoError(t, s.Drain(ctx2))
	s.drainMu.Lock()
	active := s.activeDispatch
	s.drainMu.Unlock()
	require.Zero(t, active)
}

func TestPFCPDrainStillAnswersPeerHeartbeat(t *testing.T) {
	s := startDispatcherRecoveryServer(t, 1)
	require.NoError(t, s.Drain(context.Background()))
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer peer.Close()
	s.transactionHandler(message.NewHeartbeatRequest(14, ie.NewRecoveryTimeStamp(time.Now()), nil), peer.LocalAddr().(*net.UDPAddr))
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	buf := make([]byte, 2048)
	n, _, err := peer.ReadFromUDP(buf)
	require.NoError(t, err)
	parsed, err := message.Parse(buf[:n])
	require.NoError(t, err)
	response, ok := parsed.(*message.HeartbeatResponse)
	require.True(t, ok)
	require.Equal(t, uint32(14), response.Sequence())
	recovery, err := response.RecoveryTimeStamp.RecoveryTimeStamp()
	require.NoError(t, err)
	require.Equal(t, s.RecoveryTime().Unix(), recovery.Unix())
	require.NoError(t, s.Drain(context.Background()))
}
