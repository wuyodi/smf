package consumer

import (
	"context"
	"encoding/json"
	"github.com/free5gc/smf/internal/pfcp/pfcptype"
	"github.com/free5gc/smf/pkg/factory"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/free5gc/openapi/chf/ConvCharging"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/stretchr/testify/require"
)

func TestChargingJournalPrecedesHTTP(t *testing.T) {
	mode := os.Getenv("SMF_CHARGING_JOURNAL_TEST")
	if mode == "" {
		for _, mode := range []string{"success", "blocked", "ack-blocked", "startup-blocked"} {
			cmd := exec.Command(os.Args[0], "-test.run=^TestChargingJournalPrecedesHTTP$")
			cmd.Env = append(os.Environ(), "SMF_CHARGING_JOURNAL_TEST="+mode)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s: %s", mode, output)
		}
		return
	}
	cfg := newTestSmfConfig()
	c := newTestConsumer(t, cfg)
	factory.SmfConfig = cfg
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	if mode == "startup-blocked" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "charging"), []byte("unavailable"), 0600))
	}
	t.Setenv("SMF_HA_STATE_DIR", dir)
	t.Setenv("SMF_NF_INSTANCE_ID", "test")
	t.Setenv("SMF_HA_RELEASE_REPLAY", "0")
	id := pfcptype.NodeID{NodeIdType: pfcptype.NodeIdTypeIpv4Address, IP: net.ParseIP("192.0.2.1").To4()}
	upf := smf_context.NewUPF(&id, nil)
	smf_context.GetSelf().UserPlaneInformation = &smf_context.UserPlaneInformation{UPFs: map[string]*smf_context.UPNode{"upf": {Name: "upf", NodeID: id, UPF: upf}}}
	smf_context.GetSelf().Ues = smf_context.InitSmfUeData()
	lease, err := smf_context.AcquireSMFHAOwner(context.Background(), dir)
	require.NoError(t, err)
	defer lease.Close()
	if mode == "startup-blocked" {
		require.ErrorContains(t, smf_context.InitializeSMFHA(), "private directory")
		return
	}
	require.NoError(t, smf_context.InitializeSMFHA())
	// Keep local application uncommitted while exercising durable result replay.
	finish := smf_context.SMFHAActivity()
	if mode == "blocked" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "charging"), []byte("unavailable"), 0600))
	}
	var calls atomic.Int32
	observed := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		files, err := os.ReadDir(filepath.Join(dir, "charging"))
		valid := err == nil && len(files) == 1
		if valid {
			raw, e := os.ReadFile(filepath.Join(dir, "charging", files[0].Name()))
			valid = e == nil
			var envelope struct {
				Payload struct {
					Request struct{ Body json.RawMessage }
					Outcome json.RawMessage
				}
			}
			valid = valid && json.Unmarshal(raw, &envelope) == nil
			var incoming, saved any
			valid = valid && json.Unmarshal(body, &incoming) == nil && json.Unmarshal(envelope.Payload.Request.Body, &saved) == nil
			a, _ := json.Marshal(incoming)
			b, _ := json.Marshal(saved)
			valid = valid && string(a) == string(b) && string(envelope.Payload.Outcome) == "null"
		}
		observed <- valid
		if mode == "ack-blocked" && calls.Load() == 1 && len(files) == 1 {
			_ = os.Chmod(filepath.Join(dir, "charging", files[0].Name()), 0400)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	config := ConvCharging.NewConfiguration()
	config.SetBasePath(server.URL)
	config.SetHTTPClient(server.Client())
	c.nchfService.ConvergedChargingClients[server.URL] = ConvCharging.NewAPIClient(config)
	sm := &smf_context.SMContext{Ref: "session-test", Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{}, ChargingDataRef: "ref", SelectedCHFProfile: models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: server.URL}}}}
	_, pd, err := c.SendConvergedChargingRequest(sm, smf_context.CHARGING_UPDATE, nil)
	if mode == "blocked" {
		require.ErrorContains(t, err, "persist CHF intent")
		require.Nil(t, pd)
		require.Zero(t, calls.Load())
		require.NotNil(t, sm.PendingCharging)
		return
	}
	expectedCalls := int32(1)
	if mode == "ack-blocked" {
		require.Error(t, err)
		require.NotNil(t, sm.PendingCharging)
		require.Equal(t, int32(1), calls.Load())
		require.True(t, <-observed)
		files, e := os.ReadDir(filepath.Join(dir, "charging"))
		require.NoError(t, e)
		require.Len(t, files, 1)
		require.NoError(t, os.Chmod(filepath.Join(dir, "charging", files[0].Name()), 0600))
		_, pd, err = c.RetryPendingChargingRequest(sm)
		expectedCalls = 2
	}
	require.NoError(t, err)
	require.Nil(t, pd)
	require.True(t, <-observed)
	require.Nil(t, sm.PendingCharging)
	files, err := os.ReadDir(filepath.Join(dir, "charging"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	raw, err := os.ReadFile(filepath.Join(dir, "charging", files[0].Name()))
	require.NoError(t, err)
	var envelope struct {
		Payload struct {
			Request *smf_context.PendingChargingRequest
			Outcome *smf_context.ChargingOutcome
		}
	}
	require.NoError(t, json.Unmarshal(raw, &envelope))
	require.NotNil(t, envelope.Payload.Outcome)
	// Local state application can resume from the accepted result without another HTTP effect.
	sm.PendingCharging = envelope.Payload.Request
	_, pd, err = c.RetryPendingChargingRequest(sm)
	require.NoError(t, err)
	require.Nil(t, pd)
	require.Nil(t, sm.PendingCharging)
	require.Equal(t, expectedCalls, calls.Load())
	finish()
	files, err = os.ReadDir(filepath.Join(dir, "charging"))
	require.NoError(t, err)
	require.Empty(t, files, "committed outcomes no longer need replay records")
}
