package processor

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/sbi/consumer"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func TestCommittedUsageHTTP(t *testing.T) {
	dir := t.TempDir()
	sm := smf_context.UsageTestSession(t, dir)
	var calls atomic.Int32
	body := make(chan []byte, 2)
	release := make(chan struct{})
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		body <- raw
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte("{}"))
	}), &http2.Server{}))
	defer server.Close()
	a := &chargingPendingApp{}
	c, err := consumer.NewConsumer(a)
	require.NoError(t, err)
	a.client = c
	p := &Processor{ProcessorSmf: a}
	sm.ChargingInfo = map[uint32]*smf_context.ChargingInfo{4: {RatingGroup: 5, UpfId: sm.SelectedUPF.UPF.UUID()}}
	sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}
	packet := func() *message.SessionReportRequest {
		return message.NewSessionReportRequest(0, 0, 20, 7, 0, ie.NewReportType(0, 0, 1, 0), ie.NewUsageReportWithinSessionReportRequest(ie.NewURRID(4), ie.NewURSEQN(2), ie.NewUsageReportTrigger(0, 0x08), ie.NewVolumeMeasurement(0x07, 42, 20, 22, 0, 0, 0)))
	}
	done := make(chan uint8, 2)
	handle := func() { cause, _ := p.HandleSessionReportRequest(packet()); done <- cause }
	go handle()
	var raw []byte
	select {
	case raw = <-body:
	case cause := <-done:
		t.Fatalf("no CHF invocation: %d", cause)
	case <-time.After(8 * time.Second):
		t.Fatal("CHF timeout")
	}
	go handle()
	require.NoError(t, smf_context.SMFHARequireCleanCheckpoint())
	require.NoFileExists(t, filepath.Join(dir, "dirty"))
	data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	require.NoError(t, err)
	var checkpoint struct {
		Payload struct {
			Sessions []struct {
				Fields struct {
					PendingCharging   *smf_context.PendingChargingRequest
					PFCPReportReplies []smf_context.PFCPReportReply
				}
			}
		}
	}
	require.NoError(t, json.Unmarshal(data, &checkpoint))
	require.Len(t, checkpoint.Payload.Sessions, 1)
	fields := checkpoint.Payload.Sessions[0].Fields
	require.Len(t, fields.PFCPReportReplies, 1)
	require.NotNil(t, fields.PendingCharging)
	encoded, err := json.Marshal(fields.PendingCharging.Body)
	require.NoError(t, err)
	require.JSONEq(t, string(encoded), string(bytes.TrimSpace(raw)))
	close(release)
	for i := 0; i < 2; i++ {
		require.Equal(t, ie.CauseRequestAccepted, <-done)
	}
	require.EqualValues(t, 1, calls.Load())
	require.Nil(t, sm.PendingCharging)
	require.EqualValues(t, 1, sm.ChargingSequence)
}
