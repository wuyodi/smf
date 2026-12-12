package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/free5gc/openapi"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/free5gc/openapi/chf/ConvCharging"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/stretchr/testify/require"
)

func TestChargingLostResponseReusesInvocation(t *testing.T) {
	for _, kind := range []smf_context.RequestType{smf_context.CHARGING_INIT, smf_context.CHARGING_UPDATE, smf_context.CHARGING_RELEASE} {
		t.Run(string(rune('0'+kind)), func(t *testing.T) {
			var calls atomic.Int32
			bodies := make(chan string, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					http.Error(w, "read", 500)
					return
				}
				bodies <- string(body)
				if calls.Add(1) == 1 {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err == nil {
						conn.Close()
					}
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch kind {
				case smf_context.CHARGING_INIT:
					w.Header().Set("Location", "/nchf-convergedcharging/v3/chargingdata/ref")
					w.WriteHeader(201)
					w.Write([]byte(`{}`))
				case smf_context.CHARGING_UPDATE:
					w.WriteHeader(200)
					w.Write([]byte(`{}`))
				default:
					w.WriteHeader(204)
				}
			}))
			defer server.Close()
			c := newTestConsumer(t, newTestSmfConfig())
			config := ConvCharging.NewConfiguration()
			config.SetBasePath(server.URL)
			config.SetHTTPClient(server.Client())
			c.nchfService.ConvergedChargingClients[server.URL] = ConvCharging.NewAPIClient(config)
			sm := &smf_context.SMContext{Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{}, ChargingDataRef: "ref", ChargingSequence: 7, SelectedCHFProfile: models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}}
			usage := []models.Chf_ConvCharging_MultipleUnitUsage{{RatingGroup: 5, UPFID: "upf-test", UsedUnitContainer: []models.Chf_ConvCharging_UsedUnitContainer{{TotalVolume: 123}}}}
			_, pd, err := c.SendConvergedChargingRequest(sm, kind, usage)
			require.NoError(t, err)
			require.Nil(t, pd)
			require.Equal(t, int32(2), calls.Load())
			require.Equal(t, <-bodies, <-bodies, "retry must retain exact payload including sequence and timestamp")
			require.Equal(t, int64(8), sm.ChargingSequence)
		})
	}
}

func TestChargingTransportRetryBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		cancelled bool
		calls     int
	}{
		{"persistent transport failure", &url.Error{Op: "Post", URL: "http://example.invalid", Err: io.EOF}, false, 2},
		{"application rejection", openapi.GenericOpenAPIError{}, false, 1},
		{"serialization failure", errors.New("cannot encode request"), false, 1},
		{"cancelled", &url.Error{Op: "Post", URL: "http://example.invalid", Err: context.Canceled}, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelled {
				cancel()
			}
			calls := 0
			_, err := retryChargingTransport(ctx, func() (int, error) { calls++; return 0, tc.err })
			require.Error(t, err)
			require.Equal(t, tc.calls, calls)
		})
	}
}

func TestChargingUnresolvedInvocationSurvivesRetryBoundary(t *testing.T) {
	var accept atomic.Bool
	bodies := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		bodies <- string(data)
		if !accept.Load() {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	c := newTestConsumer(t, newTestSmfConfig())
	config := ConvCharging.NewConfiguration()
	config.SetBasePath(server.URL)
	config.SetHTTPClient(server.Client())
	c.nchfService.ConvergedChargingClients[server.URL] = ConvCharging.NewAPIClient(config)
	sm := &smf_context.SMContext{Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{}, ChargingDataRef: "ref", SelectedCHFProfile: models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}}
	usage := []models.Chf_ConvCharging_MultipleUnitUsage{{RatingGroup: 5, UsedUnitContainer: []models.Chf_ConvCharging_UsedUnitContainer{{TotalVolume: 123}}}}
	_, pd, err := c.SendConvergedChargingRequest(sm, smf_context.CHARGING_UPDATE, usage)
	require.True(t, pd != nil || err != nil)
	require.NotNil(t, sm.PendingCharging)
	first, second := <-bodies, <-bodies
	require.Equal(t, first, second)
	usage[0].UsedUnitContainer[0].TotalVolume = 999
	_, _, err = c.SendConvergedChargingRequest(sm, smf_context.CHARGING_UPDATE, usage)
	require.ErrorContains(t, err, "unresolved")
	require.Empty(t, bodies)
	// Serialize the pending state, then replay after a caller boundary. No new invocation.
	data, err := json.Marshal(sm.PendingCharging)
	require.NoError(t, err)
	sm.PendingCharging = nil
	require.NoError(t, json.Unmarshal(data, &sm.PendingCharging))
	sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{}
	accept.Store(true)
	_, pd, err = c.SendConvergedChargingRequest(sm, smf_context.CHARGING_UPDATE, nil)
	require.NoError(t, err)
	require.Nil(t, pd)
	require.Nil(t, sm.PendingCharging)
	require.Equal(t, first, <-bodies)
	require.Equal(t, int64(1), sm.ChargingSequence)
}
