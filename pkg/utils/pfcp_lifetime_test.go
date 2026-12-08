package utils

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHAPFCPLifetimeAllowsDrainAfterParentStops(t *testing.T) {
	parent, stopParent := context.WithCancel(context.Background())
	defer stopParent()
	ctx, cancel, ready := pfcpLifetime(parent, true)
	defer cancel()
	require.NoError(t, ready())
	stopParent()
	require.NoError(t, ctx.Err(), "ready HA PFCP must survive until drain finishes")
	cancel()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestPFCPLifetimeStillCancelsDuringStartupAndOutsideHA(t *testing.T) {
	for _, ha := range []bool{true, false} {
		parent, stopParent := context.WithCancel(context.Background())
		ctx, cancel, ready := pfcpLifetime(parent, ha)
		stopParent()
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
			t.Fatal("startup cancellation lost")
		}
		require.ErrorIs(t, ready(), context.Canceled)
		cancel()
	}
	parent, stopParent := context.WithCancel(context.Background())
	defer stopParent()
	ctx, cancel, ready := pfcpLifetime(parent, false)
	defer cancel()
	require.NoError(t, ready())
	stopParent()
	require.ErrorIs(t, ctx.Err(), context.Canceled)
}
