package processor

import (
	"encoding/json"
	"fmt"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFailedSDMCleanupRetainsCountedContext(t *testing.T) {
	saved := *smf_context.GetSelf()
	t.Cleanup(func() { *smf_context.GetSelf() = saved })
	oldTEIDs := smf_context.TeidGenerator
	smf_context.TeidGenerator = idgenerator.NewGenerator(1, 1000)
	t.Cleanup(func() { smf_context.TeidGenerator = oldTEIDs })
	p := newPSIMismatchTestProcessor(t)
	self := smf_context.GetSelf()
	self.Ues = smf_context.InitSmfUeData()
	server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(500)
		fmt.Fprint(w, `{"status":500,"cause":"SYSTEM_FAILURE"}`)
	}), &http2.Server{}))
	defer server.Close()
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(`{"nfServices":[{"serviceInstanceId":"sdm","serviceName":"nudm-sdm","versions":[{"apiVersionInUri":"v2","apiFullVersion":"2.0.0"}],"scheme":"http","nfServiceStatus":"REGISTERED","apiPrefix":"%s"}]}`, server.URL)), &self.UDMProfile))
	sm := smf_context.NewSMContext("imsi-208930000000402", 1)
	require.NotNil(t, sm)
	sm.Smf_PDUSess_SmContextCreateData = &models.Smf_PDUSess_SmContextCreateData{Supi: sm.Identifier}
	sm.SdmCounted = true
	t.Cleanup(func() { smf_context.RemoveSMContext(sm.Ref) })
	self.Ues.SetSubscriptionId(sm.Supi, "sub-1")
	self.Ues.IncrementPduSessionCount(sm.Supi)
	p.RemoveSMContextFromAllNF(sm, false)
	time.Sleep(20 * time.Millisecond)
	require.Same(t, sm, smf_context.GetSMContextByRef(sm.Ref))
	require.True(t, sm.SdmCounted)
	require.Equal(t, 1, self.Ues.GetPduSessionCount(sm.Supi))
	require.Equal(t, smf_context.InActive, sm.State())
}
