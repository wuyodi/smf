package processor

import (
	"context"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func haReleaseRequest(t *testing.T, p *Processor, sm *smf_context.SMContext) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)
	p.HandlePDUSessionSMContextRelease(c, models.ReleaseSmContextRequestBody{JsonData: &models.Smf_PDUSess_SmContextReleaseData{}}, sm.Ref)
	c.Writer.WriteHeaderNow()
	return rec
}
func retryHASnapshot(t *testing.T, p *Processor, sm *smf_context.SMContext, now time.Time) {
	t.Helper()
	sm.SMLock.Lock()
	defer sm.SMLock.Unlock()
	require.NoError(t, p.beginSessionOperation(sm))
	defer p.endSessionOperation(sm)
	p.retrySMContextSnapshot(t.Context(), sm, now)
}

func TestHASnapshotWorkerRetriesAndStops(t *testing.T) {
	e := newReleasedTestEnv(t)
	store := &mobilitySnapshotStore{}
	e.p.smContextStore = store
	e.p.snapshotRetries.Store(e.sm, time.Now())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan struct{})
	go func() { e.p.RunSMContextRetries(ctx); close(stopped) }()
	require.Eventually(t, func() bool { _, pending := e.p.snapshotRetries.Load(e.sm); return !pending }, 3*time.Second, time.Millisecond)
	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("snapshot worker did not stop")
	}
	require.Equal(t, 1, store.writes)
	require.Equal(t, e.sm.Ref, store.snapshot.Ref)
	require.Empty(t, e.pfcp.requests)
}
