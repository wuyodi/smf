package sbi

import (
	"net/http/httptest"
	"strings"
	"testing"

	ctx "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestDrainAPIRejectsUnsafeDeletion(t *testing.T) {
	old := ctx.GetSelf().UserPlaneInformation
	oldULCL := ctx.GetSelf().ULCLSupport
	t.Cleanup(func() { ctx.GetSelf().UserPlaneInformation = old; ctx.GetSelf().ULCLSupport = oldULCL })
	upi, err := ctx.NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{
		"AN": {Type: "AN"}, "one": {Type: "UPF", NodeID: "192.0.2.41"}, "two": {Type: "UPF", NodeID: "192.0.2.42"},
	}, Links: []*factory.UPLink{{A: "AN", B: "one"}, {A: "AN", B: "two"}}})
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, name := range []string{"one", "two"} {
			if n := upi.UPFs[name]; n != nil {
				ctx.RemoveUPFNodeByNodeID(n.NodeID)
			}
		}
	})
	ctx.GetSelf().UserPlaneInformation = upi
	ctx.GetSelf().ULCLSupport = false
	s := &Server{}
	router := gin.New()
	router.PUT("/nodes/:upNodeRef/drain", s.SetUPFDrain)
	router.DELETE("/nodes/:upNodeRef", s.DeleteUpNodeLink)
	call := func(method, path, body string) int {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		return out.Code
	}
	require.Equal(t, 409, call("DELETE", "/nodes/one", ""))
	require.Len(t, upi.UPFs, 2)
	require.Equal(t, 400, call("PUT", "/nodes/one/drain", `{}`))
	require.Equal(t, 404, call("PUT", "/nodes/missing/drain", `{"draining":true}`))
	require.Equal(t, 200, call("PUT", "/nodes/one/drain", `{"draining":true}`))
	retired := upi.UPFs["one"].UPF
	require.Equal(t, 200, call("DELETE", "/nodes/one", ""))
	require.True(t, retired.IsRetired())
	require.Len(t, upi.UPFs, 1)
	require.Equal(t, 200, call("PUT", "/nodes/two/drain", `{"draining":true}`))
	require.Equal(t, 409, call("DELETE", "/nodes/two", ""), "last UPF cannot disappear")
}
