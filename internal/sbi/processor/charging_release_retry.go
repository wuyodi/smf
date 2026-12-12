package processor

import (
	"context"
	"fmt"
	"time"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/logger"
)

// A single worker retries detached termination requests without reviving Sessions.
func (p *Processor) RunChargingReleaseRetries(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			return
		}
		if err := p.retryChargingReleases(ctx); err != nil {
			logger.ChargingLog.Warnf("Charging release outbox retry deferred: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Processor) retryChargingReleases(ctx context.Context) error {
	tasks, err := smf_context.SMFHAChargingReleases()
	if err != nil {
		return err
	}
	var firstError error
	for _, sm := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := func() error {
			end := smf_context.SMFHAActivity()
			defer end()
			_, pd, err := p.Consumer().RetryPendingChargingRequest(sm)
			if err != nil {
				return err
			}
			if pd != nil || sm.PendingCharging != nil {
				return fmt.Errorf("CHF cleanup invocation remains unresolved")
			}
			return smf_context.SMFHACompleteChargingRelease(sm)
		}(); err != nil && firstError == nil {
			firstError = err
		}
	}
	return firstError
}
