package consumer

import (
	"encoding/json"
	"fmt"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/stretchr/testify/require"
)

func TestSDMUnsubscribeAlreadyAbsentAndServerFailure(t *testing.T) {
	for _, status := range []int{204, 404, 500} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			c := newTestConsumer(t, newTestSmfConfig())
			self := smf_context.GetSelf()
			self.Ues = smf_context.InitSmfUeData()
			const supi = "imsi-208930000000401"
			self.Ues.SetSubscriptionId(supi, "sub-1")
			self.Ues.IncrementPduSessionCount(supi)
			server := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodDelete || !strings.HasSuffix(r.URL.Path, "/"+supi+"/sdm-subscriptions/sub-1") {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(status)
				if status != 204 {
					fmt.Fprintf(w, `{"status":%d,"cause":"SYSTEM_FAILURE"}`, status)
				}
			}), &http2.Server{}))
			defer server.Close()
			require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(`{"nfServices":[{"serviceInstanceId":"sdm","serviceName":"nudm-sdm","versions":[{"apiVersionInUri":"v2","apiFullVersion":"2.0.0"}],"scheme":"http","nfServiceStatus":"REGISTERED","apiPrefix":"%s"}]}`, server.URL)), &self.UDMProfile))
			problem, err := c.UnSubscribe(&smf_context.SMContext{Smf_PDUSess_SmContextCreateData: &models.Smf_PDUSess_SmContextCreateData{Supi: supi}})
			if status == 500 {
				require.True(t, problem != nil || err != nil)
				require.Equal(t, 1, self.Ues.GetPduSessionCount(supi))
			} else {
				require.NoError(t, err)
				require.Nil(t, problem)
				require.False(t, self.Ues.UeExists(supi))
			}
		})
	}
}
