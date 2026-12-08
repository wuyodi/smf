//go:build ha_fault_injection

package sbi

import (
	"context"
	"os"
	"sync/atomic"
	"time"

	"github.com/free5gc/smf/internal/logger"
)

var releaseReplyTestHeld atomic.Bool

// The cache is committed before this lab-only gate; retries bypass the gate.
func holdHAReleaseReplyForTest(ctx context.Context) {
	if os.Getenv("SMF_HA_TEST_LOSE_FIRST_RELEASE_REPLY") != "1" || !releaseReplyTestHeld.CompareAndSwap(false, true) {
		return
	}
	logger.PduSessLog.Warn("HA TEST: first release response cached; withholding reply")
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		logger.PduSessLog.Warn("HA TEST: original release caller disconnected before reply")
	case <-timer.C:
		logger.PduSessLog.Warn("HA TEST: release reply gate timed out; fault test did not complete")
	}
}
