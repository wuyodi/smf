package processor

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/wmnsk/go-pfcp/ie"
)

func TestPolicyCallbackOnlyReturnsActiveAfterN4Commit(t *testing.T) {
	for _, kind := range []string{"accepted", "rejected", "missing", "busy"} {
		t.Run(kind, func(t *testing.T) {
			client := &ueQosModPFCPClient{cause: ie.CauseRequestAccepted}
			if kind == "rejected" {
				client.cause = ie.CauseRequestRejected
			}
			p, sm := newUEQosModTestSession(t, client)
			for _, path := range sm.Tunnel.DataPathPool {
				path.FirstDPNode.UpLinkTunnel.PDR.State = smf_context.RULE_UPDATE
			}
			decision := &models.Pcf_SMPolCtrl_SmPolicyDecision{}
			if kind == "missing" {
				decision = nil
			}
			if kind == "busy" {
				sm.SetState(smf_context.ModificationPending)
			}
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			p.HandleSMPolicyUpdateNotify(c, models.Pcf_SMPolCtrl_SmPolicyNotification{SmPolicyDecision: decision}, sm.Ref)
			c.Writer.WriteHeaderNow()
			switch kind {
			case "accepted":
				require.Equal(t, http.StatusNoContent, recorder.Code)
				require.Equal(t, smf_context.Active, sm.State())
				require.Len(t, client.sent(), 1)
			case "rejected":
				require.Equal(t, http.StatusBadGateway, recorder.Code)
				require.Equal(t, smf_context.ModificationPending, sm.State())
				require.Len(t, client.sent(), 1)
			case "missing":
				require.Equal(t, http.StatusBadRequest, recorder.Code)
				require.Equal(t, smf_context.Active, sm.State())
				require.Empty(t, client.sent())
			case "busy":
				require.Equal(t, http.StatusConflict, recorder.Code)
				require.Equal(t, smf_context.ModificationPending, sm.State())
				require.Empty(t, client.sent())
			}
		})
	}
}
