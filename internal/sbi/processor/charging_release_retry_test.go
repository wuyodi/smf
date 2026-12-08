package processor

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/internal/sbi/consumer"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func TestChargingReleaseRetriesAfterProcessRestart(t *testing.T) {
	mode := os.Getenv("SMF_RELEASE_OUTBOX_TEST")
	if mode != "" {
		p, dir := chargingReleaseProcessFixture(t)
		if mode == "write" {
			held := smf_context.SMFHAActivity()
			timeout, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			require.ErrorIs(t, waitForCleanCheckpoint(timeout), context.DeadlineExceeded)
			cancel()
			held()
			require.NoError(t, waitForCleanCheckpoint(context.Background()))
			end := smf_context.SMFHAActivity()
			sm := smf_context.NewSMContext("imsi-outbox", 1)
			sm.Smf_PDUSess_SmContextCreateData = &models.Smf_PDUSess_SmContextCreateData{}
			sm.ChargingDataRef = "outbox-ref"
			sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: os.Getenv("SMF_RELEASE_OUTBOX_URL")}}}
			p.ReleaseChargingSession(sm)
			require.NotNil(t, sm.PendingCharging)
			smf_context.RemoveSMContext(sm.Ref)
			require.Nil(t, smf_context.GetSMContextByRef(sm.Ref))
			end()
		} else {
			tasks, err := smf_context.SMFHAChargingReleases()
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.Nil(t, smf_context.GetSMContextByRef(tasks[0].Ref))
			require.Error(t, p.retryChargingReleases(context.Background()), "first retry still unavailable")
			require.NoError(t, smf_context.SMFHARequireCleanCheckpoint(), "failed retry remains checkpointed")
			require.NoError(t, p.retryChargingReleases(context.Background()))
			require.NoError(t, p.retryChargingReleases(context.Background()), "completed retry is idempotent")
			tasks, err = smf_context.SMFHAChargingReleases()
			require.NoError(t, err)
			require.Empty(t, tasks)
			entries, err := os.ReadDir(filepath.Join(dir, "charging"))
			require.NoError(t, err)
			require.Empty(t, entries)
		}
		require.NoError(t, smf_context.SMFHARequireCleanCheckpoint())
		return
	}
	var mu sync.Mutex
	var bodies [][]byte
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, body)
		count := len(bodies)
		mu.Unlock()
		if r.URL.Path != "/nchf-convergedcharging/v3/chargingdata/outbox-ref/release" {
			t.Errorf("unexpected request path %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		if count < 3 {
			w.WriteHeader(503)
			w.Write([]byte(`{"status":503,"cause":"SYSTEM_FAILURE"}`))
			return
		}
		w.WriteHeader(204)
	}), &http2.Server{}))
	defer server.Close()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	for _, mode := range []string{"write", "read"} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestChargingReleaseRetriesAfterProcessRestart$")
		cmd.Env = append(os.Environ(), "SMF_RELEASE_OUTBOX_TEST="+mode, "SMF_RELEASE_OUTBOX_DIR="+dir, "SMF_RELEASE_OUTBOX_URL="+server.URL)
		output, err := cmd.CombinedOutput()
		cancel()
		require.NoError(t, err, "%s child: %s", mode, output)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, bodies, 3)
	require.Equal(t, bodies[0], bodies[1])
	require.Equal(t, bodies[0], bodies[2], "restart must preserve invocation, timestamp and usage exactly")
}

func chargingReleaseProcessFixture(t *testing.T) (*Processor, string) {
	t.Helper()
	dir := os.Getenv("SMF_RELEASE_OUTBOX_DIR")
	self := smf_context.GetSelf()
	topology, err := smf_context.NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{"upf": {Type: "UPF", NodeID: "192.0.2.92", Addr: "192.0.2.92"}}})
	require.NoError(t, err)
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, smf_context.InitSmfUeData(), false
	self.NfInstanceID = "release-outbox-fixture"
	smf_context.TeidGenerator = idgenerator.NewGenerator(1, math.MaxUint32)
	self.ChargingIDGenerator = idgenerator.NewGenerator(1, math.MaxUint32)
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	t.Setenv("SMF_HA_STATE_DIR", dir)
	t.Setenv("SMF_NF_INSTANCE_ID", self.NfInstanceID)
	t.Setenv("SMF_HA_RELEASE_REPLAY", "0")
	lease, err := smf_context.AcquireSMFHAOwner(context.Background(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { lease.Close() })
	require.NoError(t, smf_context.InitializeSMFHA())
	a := &chargingPendingApp{}
	a.client, err = consumer.NewConsumer(a)
	require.NoError(t, err)
	return &Processor{ProcessorSmf: a}, dir
}

func TestOrderedChargingReleaseAcrossProcesses(t *testing.T) {
	mode := os.Getenv("SMF_ORDERED_RELEASE_TEST")
	scenario := os.Getenv("SMF_ORDERED_RELEASE_SCENARIO")
	if mode != "" {
		p, dir := chargingReleaseProcessFixture(t)
		if mode == "write" {
			end := smf_context.SMFHAActivity()
			sm := smf_context.NewSMContext("imsi-ordered", 1)
			sm.Smf_PDUSess_SmContextCreateData = &models.Smf_PDUSess_SmContextCreateData{}
			sm.SelectedCHFProfile = models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{{ServiceName: models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, NfServiceStatus: models.Nrf_NFMgmt_NFServiceStatus_REGISTERED, Scheme: models.UriScheme_HTTP, ApiPrefix: os.Getenv("SMF_RELEASE_OUTBOX_URL")}}}
			sm.ChargingInfo = map[uint32]*smf_context.ChargingInfo{1: {RatingGroup: 5, UpfId: "upf-test"}}
			usage := func(volume uint64) []smf_context.UsageReport {
				return []smf_context.UsageReport{{UrrId: 1, UpfId: "upf-test", ReportTpye: models.Chf_ConvCharging_TriggerType_FINAL, TotalVolume: volume}}
			}
			if scenario == "create" {
				p.CreateChargingSession(sm)
			} else {
				sm.ChargingDataRef = "ordered-ref"
				sm.UrrReports = usage(42)
				p.ReportUsageAndUpdateQuota(sm)
			}
			require.NotNil(t, sm.PendingCharging)
			sm.UrrReports = usage(99)
			// Exercise the production final-removal path and its Session lock.
			p.sendSMContextStatusNotificationAndRemoveSMContext(sm, false)
			require.Nil(t, smf_context.GetSMContextByRef(sm.Ref))
			end()
		} else if mode == "advance" {
			require.NoError(t, p.retryChargingReleases(context.Background()))
			tasks, err := smf_context.SMFHAChargingReleases()
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			require.Equal(t, smf_context.CHARGING_RELEASE, tasks[0].PendingCharging.Kind)
			require.Equal(t, "ordered-ref", tasks[0].PendingCharging.DataRef)
			require.Equal(t, int32(1), tasks[0].PendingCharging.Body.InvocationSequenceNumber)
			require.Nil(t, smf_context.GetSMContextByRef(tasks[0].Ref))
		} else {
			require.Error(t, p.retryChargingReleases(context.Background()))
			require.NoError(t, smf_context.SMFHARequireCleanCheckpoint())
			require.NoError(t, p.retryChargingReleases(context.Background()))
			require.NoError(t, p.retryChargingReleases(context.Background()))
			tasks, err := smf_context.SMFHAChargingReleases()
			require.NoError(t, err)
			require.Empty(t, tasks)
			entries, err := os.ReadDir(filepath.Join(dir, "charging"))
			require.NoError(t, err)
			require.Empty(t, entries)
		}
		require.NoError(t, smf_context.SMFHARequireCleanCheckpoint())
		return
	}
	for _, scenario := range []string{"create", "update"} {
		t.Run(scenario, func(t *testing.T) {
			var mu sync.Mutex
			var bodies [][]byte
			var paths []string
			server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				bodies = append(bodies, body)
				paths = append(paths, r.URL.Path)
				count := len(bodies)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if count == 1 || count == 3 {
					w.WriteHeader(503)
					w.Write([]byte(`{"status":503,"cause":"SYSTEM_FAILURE"}`))
					return
				}
				if count == 2 {
					if scenario == "create" {
						w.Header().Set("Location", "http://"+r.Host+"/nchf-convergedcharging/v3/chargingdata/ordered-ref")
						w.WriteHeader(201)
					}
					w.Write([]byte(`{}`))
					return
				}
				w.WriteHeader(204)
			}), &http2.Server{}))
			defer server.Close()
			dir := t.TempDir()
			require.NoError(t, os.Chmod(dir, 0700))
			for _, mode := range []string{"write", "advance", "finish"} {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOrderedChargingReleaseAcrossProcesses$")
				cmd.Env = append(os.Environ(), "SMF_ORDERED_RELEASE_TEST="+mode, "SMF_ORDERED_RELEASE_SCENARIO="+scenario, "SMF_RELEASE_OUTBOX_DIR="+dir, "SMF_RELEASE_OUTBOX_URL="+server.URL)
				output, err := cmd.CombinedOutput()
				cancel()
				require.NoError(t, err, "%s child: %s", mode, output)
			}
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, bodies, 4)
			require.Equal(t, bodies[0], bodies[1])
			require.Equal(t, bodies[2], bodies[3])
			firstPath := "/nchf-convergedcharging/v3/chargingdata"
			if scenario == "update" {
				firstPath += "/ordered-ref/update"
			}
			require.Equal(t, []string{firstPath, firstPath, "/nchf-convergedcharging/v3/chargingdata/ordered-ref/release", "/nchf-convergedcharging/v3/chargingdata/ordered-ref/release"}, paths)
			var initial, final models.Chf_ConvCharging_ChargingDataRequest
			require.NoError(t, json.Unmarshal(bodies[0], &initial))
			require.NoError(t, json.Unmarshal(bodies[2], &final))
			require.Equal(t, int32(0), initial.InvocationSequenceNumber)
			require.Equal(t, int32(1), final.InvocationSequenceNumber)
			require.Equal(t, int32(99), final.MultipleUnitUsage[0].UsedUnitContainer[0].TotalVolume)
			if scenario == "update" {
				require.Equal(t, int32(42), initial.MultipleUnitUsage[0].UsedUnitContainer[0].TotalVolume)
			}
		})
	}
}
