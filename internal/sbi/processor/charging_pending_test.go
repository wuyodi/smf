package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/sbi/consumer"
	"github.com/free5gc/smf/pkg/app"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

type chargingPendingApp struct {
	app.App
	client *consumer.Consumer
}

func (a *chargingPendingApp) Context() *smf_context.SMFContext { return smf_context.GetSelf() }
func (a *chargingPendingApp) Consumer() *consumer.Consumer     { return a.client }

func TestPendingChargingKeepsNewUsageSeparate(t *testing.T) {
	var accept atomic.Bool
	bodies := make(chan []byte, 8)
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies <- b
		w.Header().Set("Content-Type", "application/json")
		if !accept.Load() {
			w.WriteHeader(503)
			w.Write([]byte(`{"status":503,"cause":"SYSTEM_FAILURE"}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/release") {
			w.WriteHeader(204)
			return
		}
		w.Write([]byte(`{}`))
	}), &http2.Server{}))
	defer server.Close()
	a := &chargingPendingApp{}
	c, err := consumer.NewConsumer(a)
	require.NoError(t, err)
	a.client = c
	p := &Processor{ProcessorSmf: a}
	sm := &smf_context.SMContext{Ref: "session-test", Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{}, ChargingDataRef: "ref", ChargingInfo: map[uint32]*smf_context.ChargingInfo{1: {RatingGroup: 5, UpfId: "upf-test"}}, SelectedCHFProfile: models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}}
	report := func(volume uint64) smf_context.UsageReport {
		return smf_context.UsageReport{UrrId: 1, UpfId: "upf-test", ReportTpye: models.Chf_ConvCharging_TriggerType_FINAL, TotalVolume: volume}
	}
	sm.UrrReports = []smf_context.UsageReport{report(42)}
	p.ReportUsageAndUpdateQuota(sm)
	first := <-bodies
	require.NotNil(t, sm.PendingCharging)
	require.Empty(t, sm.UrrReports)
	sm.UrrReports = []smf_context.UsageReport{report(99)}
	require.ErrorContains(t, p.resumeChargingSessions(context.Background(), []*smf_context.SMContext{sm}), "unresolved")
	require.Equal(t, first, <-bodies)
	require.Len(t, sm.UrrReports, 1)
	require.Equal(t, uint64(99), sm.UrrReports[0].TotalVolume)
	accept.Store(true)
	require.NoError(t, p.resumeChargingSessions(context.Background(), []*smf_context.SMContext{sm, sm}))
	require.Equal(t, first, <-bodies)
	var last models.Chf_ConvCharging_ChargingDataRequest
	require.NoError(t, json.Unmarshal(<-bodies, &last))
	require.Equal(t, int32(1), last.InvocationSequenceNumber)
	require.Equal(t, int32(99), last.MultipleUnitUsage[0].UsedUnitContainer[0].TotalVolume)
	require.Nil(t, sm.PendingCharging)
	require.Empty(t, sm.UrrReports)
	require.Equal(t, int64(2), sm.ChargingSequence)
	// An explicit retry after another worker completed must not create a new invocation.
	_, pd, err := c.RetryPendingChargingRequest(sm)
	require.NoError(t, err)
	require.Nil(t, pd)
	require.Empty(t, bodies)
	// Failure before request creation must retain raw reports as well.
	profile := sm.SelectedCHFProfile
	sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{}
	sm.UrrReports = []smf_context.UsageReport{report(77)}
	p.ReportUsageAndUpdateQuota(sm)
	require.Len(t, sm.UrrReports, 1)
	require.Equal(t, uint64(77), sm.UrrReports[0].TotalVolume)
	require.Nil(t, sm.PendingCharging)
	sm.SelectedCHFProfile = profile
	accept.Store(false)
	p.ReleaseChargingSession(sm)
	termination := <-bodies
	require.NotNil(t, sm.PendingCharging)
	accept.Store(true)
	p.ReleaseChargingSession(sm)
	require.Equal(t, termination, <-bodies)
	require.Nil(t, sm.PendingCharging)
	p.ReleaseChargingSession(sm)
	require.Empty(t, bodies, "completed termination must remain one-shot")

}

func TestChargingStartupCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, (&Processor{}).resumeChargingSessions(ctx, []*smf_context.SMContext{{}}), context.Canceled)
	require.ErrorContains(t, (&Processor{}).resumeChargingSessions(context.Background(), []*smf_context.SMContext{nil}), "nil")
}

func TestChargingStartupWaitsForCHFRecovery(t *testing.T) {
	for _, cancelDuringWait := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelDuringWait), func(t *testing.T) {
			var accept atomic.Bool
			bodies := make(chan []byte, 4)
			server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				bodies <- body
				w.Header().Set("Content-Type", "application/json")
				if !accept.Load() {
					w.WriteHeader(503)
					w.Write([]byte(`{"status":503,"cause":"SYSTEM_FAILURE"}`))
					return
				}
				w.Write([]byte(`{}`))
			}), &http2.Server{}))
			defer server.Close()
			a := &chargingPendingApp{}
			var err error
			a.client, err = consumer.NewConsumer(a)
			require.NoError(t, err)
			p := &Processor{ProcessorSmf: a}
			sm := &smf_context.SMContext{Ref: "startup-wait", ChargingDataRef: "ref", ChargingSequence: 1,
				PendingCharging: &smf_context.PendingChargingRequest{Kind: smf_context.CHARGING_UPDATE, URI: server.URL, DataRef: "ref", Body: &models.Chf_ConvCharging_ChargingDataRequest{InvocationSequenceNumber: 0}}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- p.resumeChargingUntilReady(ctx, []*smf_context.SMContext{sm}) }()
			var first []byte
			select {
			case first = <-bodies:
			case <-time.After(time.Second):
				t.Fatal("no CHF attempt")
			}
			select {
			case err := <-done:
				t.Fatalf("startup returned before CHF recovered: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			if cancelDuringWait {
				cancel()
				select {
				case err := <-done:
					require.ErrorIs(t, err, context.Canceled)
				case <-time.After(time.Second):
					t.Fatal("startup wait ignored cancellation")
				}
				require.NotNil(t, sm.PendingCharging)
				require.Empty(t, bodies)
			} else {
				accept.Store(true)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(3 * time.Second):
					t.Fatal("startup did not resume")
				}
				require.Equal(t, first, <-bodies)
				require.Nil(t, sm.PendingCharging)
				require.Equal(t, int64(1), sm.ChargingSequence)
			}
		})
	}
	require.ErrorContains(t, (&Processor{}).resumeChargingUntilReady(context.Background(), []*smf_context.SMContext{nil}), "nil")
}
