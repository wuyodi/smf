package processor

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/logger"
	pfcp_message "github.com/free5gc/smf/internal/pfcp/message"
	"github.com/wmnsk/go-pfcp/ie"
)

// Check the live peer before serving SBI. Association Setup is destructive on
// this UPF; a restored SMF must resume the existing association instead.
func (p *Processor) ResumeSMFHAAssociations(ctx context.Context, enableUsageReports func()) error {
	if !smf_context.SMFHAHasRestoredSessions() {
		return nil
	}
	var sessions []*smf_context.SMContext
	for _, node := range smf_context.GetUserPlaneInformation().UPFs {
		if !node.UPF.HasSessionRules() {
			continue
		}
		if err := p.resumeSMFHAAssociation(ctx, node.UPF); err != nil {
			return err
		}
		sessions = append(sessions, node.UPF.CollectAssociationReleasePDUSessions()...)
	}
	p.chargingRecovery.Store(true)
	if enableUsageReports != nil {
		enableUsageReports()
	}
	if err := p.resumeChargingUntilReady(ctx, sessions); err != nil {
		return err
	}
	p.chargingRecovery.Store(false)
	// A report can arrive after its Session was visited by the first replay pass.
	// Switch admission to normal processing before flushing that final queued usage.
	if err := p.resumeChargingUntilReady(ctx, sessions); err != nil {
		return err
	}
	// A restored UPF may have stayed dirty while other associations were still down.
	smf_context.SMFHAActivity()()
	return waitForCleanCheckpoint(ctx)
}

func (p *Processor) resumeSMFHAAssociation(ctx context.Context, upf *smf_context.UPF) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	client := p.getActivePFCPClient()
	if client == nil {
		return fmt.Errorf("SMF HA has no PFCP client")
	}
	if !upf.BeginAssociationSetup() {
		return fmt.Errorf("SMF HA association already owned")
	}
	defer upf.FailAssociationSetup()
	peer := &net.UDPAddr{IP: upf.NodeID.ResolveNodeIdToIp(), Port: pfcpPeerPort}
	response, err := client.SendHeartbeatRequest(ctx, peer)
	if err != nil && os.Getenv("SMF_HA_RESTORE_UPF") == "1" {
		logger.MainLog.Info("SMF HA waiting for UPF before serving SBI; retaining local ownership")
	}
	// Each PFCP request is bounded; retain ownership through kubelet restart backoff.
	for err != nil && os.Getenv("SMF_HA_RESTORE_UPF") == "1" && ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		response, err = client.SendHeartbeatRequest(ctx, peer)
	}
	if err != nil {
		return fmt.Errorf("SMF HA peer heartbeat: %w", err)
	}
	if response == nil || response.RecoveryTimeStamp == nil {
		return fmt.Errorf("SMF HA peer missing recovery timestamp")
	}
	epoch, err := response.RecoveryTimeStamp.RecoveryTimeStamp()
	if err != nil {
		return fmt.Errorf("SMF HA invalid peer recovery timestamp: %w", err)
	}
	if epoch.After(upf.RecoveryTimeStamp()) && os.Getenv("SMF_HA_RESTORE_UPF") == "1" {
		return p.restoreRestartedHAPeer(ctx, upf, epoch)
	}
	if !epoch.Equal(upf.RecoveryTimeStamp()) {
		return fmt.Errorf("SMF HA peer epoch changed; refusing stale session restoration")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	upf.EstablishAssociation(ctx)
	logger.MainLog.Info("SMF HA resumed existing PFCP association")
	return nil
}

func (p *Processor) restoreRestartedHAPeer(ctx context.Context, upf *smf_context.UPF, epoch time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Do not defer completion: uncertain requests must leave a durable dirty boundary.
	complete := smf_context.SMFHAActivity()
	sessions := upf.CollectAssociationReleasePDUSessions()
	if len(sessions) == 0 {
		return fmt.Errorf("SMF HA restarted peer has no restorable sessions")
	}
	for _, sm := range sessions {
		sm.SMLock.Lock()
		_, err := pfcp_message.BuildSessionRestorationRequest(sm, upf)
		sm.SMLock.Unlock()
		if err != nil {
			return fmt.Errorf("SMF HA restoration preflight: %w", err)
		}
	}
	response, err := p.getActivePFCPClient().SendAssociationSetupRequest(ctx, &net.UDPAddr{IP: upf.NodeID.ResolveNodeIdToIp(), Port: pfcpPeerPort})
	if err != nil {
		return fmt.Errorf("SMF HA restarted peer setup uncertain: %w", err)
	}
	if response == nil || response.Cause == nil || response.RecoveryTimeStamp == nil {
		return fmt.Errorf("SMF HA invalid restarted peer setup response")
	}
	cause, err := response.Cause.Cause()
	if err != nil || cause != ie.CauseRequestAccepted {
		return fmt.Errorf("SMF HA restarted peer rejected setup")
	}
	confirmed, err := response.RecoveryTimeStamp.RecoveryTimeStamp()
	if err != nil || !confirmed.Equal(epoch) {
		return fmt.Errorf("SMF HA peer epoch changed during setup")
	}
	upf.SetRecoveryTimeStamp(epoch)
	association := upf.EstablishAssociation(ctx)
	if err := p.restoreUPFSessions(association, upf, sessions); err != nil {
		upf.CancelAssociation()
		return err
	}
	complete()
	logger.MainLog.Infof("SMF HA restored restarted UPF before serving SBI: sessions=%d", len(sessions))
	return nil
}

// Complete checkpointed charging work before the startup path enables PFCP reports/SBI.
func (p *Processor) resumeChargingSessions(ctx context.Context, sessions []*smf_context.SMContext) error {
	seen := map[string]bool{}
	for _, sm := range sessions {
		if err := ctx.Err(); err != nil {
			return err
		}
		if sm == nil {
			return fmt.Errorf("nil restored charging Session")
		}
		if seen[sm.Ref] {
			continue
		}
		seen[sm.Ref] = true
		err := func() error {
			sm.SMLock.Lock()
			defer sm.SMLock.Unlock()
			if !p.resumePendingCharging(sm) {
				return fmt.Errorf("%w: invocation remains unresolved", errChargingRecoveryPending)
			}
			if len(sm.UrrReports) > 0 {
				p.ReportUsageAndUpdateQuota(sm)
			}
			if _, pending := sm.PendingChargingKind(); pending || len(sm.UrrReports) > 0 {
				return fmt.Errorf("%w: queued usage remains unresolved", errChargingRecoveryPending)
			}
			return ctx.Err()
		}()
		if err != nil {
			return err
		}
	}
	return nil
}

var errChargingRecoveryPending = errors.New("SMF HA charging recovery pending")

// Retain ownership and the PFCP transport while CHF is unavailable; SBI starts
// only after the original invocations and their quota effects have settled.
func (p *Processor) resumeChargingUntilReady(ctx context.Context, sessions []*smf_context.SMContext) error {
	waiting := false
	for {
		err := p.resumeChargingSessions(ctx, sessions)
		if !errors.Is(err, errChargingRecoveryPending) {
			return err
		}
		if !waiting {
			logger.MainLog.Warn("SMF HA waiting for CHF recovery before serving SBI; retaining local ownership")
			waiting = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func waitForCleanCheckpoint(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := smf_context.SMFHARequireCleanCheckpoint()
		if !errors.Is(err, smf_context.ErrSMFHACheckpointBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
