package processor

import (
	"errors"
	"fmt"
	smf_context "github.com/free5gc/smf/internal/context"
)

func (p *Processor) RemoveSMContextFromAllNF(smContext *smf_context.SMContext, sendNotification bool) {
	smContext.SetState(smf_context.InActive)

	// Release any charging session the caller has not closed yet, so no removal
	// path can strand an open CDR on the CHF; ReleaseChargingSession is one-shot
	// (BeginChargingRelease), so this stays idempotent with the success branches.
	if smContext.ChargingDataRef != "" {
		p.ReleaseChargingSession(smContext)
	}

	// Notify BSF about PCF binding release if we have a binding ID
	if smContext.BSFBindingID != "" {
		p.Consumer().NotifyBSFBindingRelease(smContext)
	}

	// remove SM Policy Association
	if smContext.SMPolicyID != "" {
		if err := p.Consumer().SendSMPolicyAssociationTermination(smContext); err != nil {
			smContext.Log.Errorf("SM Policy Termination failed: %s", err)
		} else {
			smContext.SMPolicyID = ""
		}
	}

	// Run SDM cleanup once for contexts counted at creation.
	// UnSubscribe decrements the count or deletes the last subscription.
	// Clear the marker only on success, preserving state if UDM deletion fails.
	if smContext.SdmCounted && smf_context.GetSelf().Ues.UeExists(smContext.Supi) {
		problemDetails, err := p.Consumer().UnSubscribe(smContext)
		if problemDetails != nil {
			smContext.Log.Errorf("SDM UnSubscription Failed Problem[%+v]", problemDetails)
		} else if err != nil {
			smContext.Log.Errorf("SDM UnSubscription Error[%+v]", err)
		} else {
			smContext.SdmCounted = false
		}
	}

	// Because the amfUE who called this SMF API is being locked until the API Handler returns,
	// sending SMContext Status Notification should run asynchronously
	// so that this function returns immediately.
	go p.sendSMContextStatusNotificationAndRemoveSMContext(smContext, sendNotification)
}

func (p *Processor) sendSMContextStatusNotificationAndRemoveSMContext(smContext *smf_context.SMContext, sendNotification bool) {
	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()
	if err := p.cleanupPersistedSMContext(smContext, sendNotification); err != nil {
		smContext.Log.Warnf("Retry SM context cleanup: %v", err)
		p.cleanupRetries.LoadOrStore(smContext, sendNotification)
	}
}

func (p *Processor) SendReleaseNotification(smContext *smf_context.SMContext) {
	// Use go routine to send Notification to prevent blocking the handling process
	problemDetails, err := p.Consumer().SendSMContextStatusNotification(smContext.SmStatusNotifyUri)
	if problemDetails != nil || err != nil {
		if problemDetails != nil {
			smContext.Log.Warnf("Send SMContext Status Notification Problem[%+v]", problemDetails)
		}

		if err != nil {
			smContext.Log.Warnf("Send SMContext Status Notification Error[%v]", err)
		}
	} else {
		smContext.Log.Traceln("Send SMContext Status Notification successfully")
	}
}

// cleanupPersistedSMContext runs under SMLock and keeps the fence until notification completes.
func (p *Processor) cleanupPersistedSMContext(sm *smf_context.SMContext, notify bool) error {
	if smf_context.GetSMContextByRef(sm.Ref) != sm {
		p.cleanupRetries.Delete(sm)
		return nil
	}
	if err := p.beginSessionCleanup(sm); err != nil {
		if errors.Is(err, ErrSMContextOwnershipLost) {
			p.cleanupRetries.Delete(sm)
			smf_context.RemoveSMContext(sm.Ref)
			return nil
		}
		return err
	}
	defer p.endSessionOperation(sm)
	if p.smContextStore != nil {
		for _, session := range sm.PFCPContext {
			if session == nil || session.RemoteSEID == 0 {
				continue
			}
			upf := smf_context.RetrieveUPFNodeByNodeID(session.NodeID)
			if upf == nil {
				return fmt.Errorf("PFCP cleanup UPF is unavailable")
			}
			results := make(chan SendPfcpResult, 1)
			p.deletePfcpSession(upf, sm, results)
			result := <-results
			if result.Status != smf_context.SessionReleaseSuccess {
				return fmt.Errorf("PFCP deletion remains pending: %v", result.Err)
			}
		}
		if err := p.deleteSMContextSnapshot(sm); err != nil {
			return err
		}
	}
	if notify && sm.SmStatusNotifyUri != "" {
		p.SendReleaseNotification(sm)
		notify = false
		p.cleanupRetries.Store(sm, false)
	}
	if err := p.removeSessionOwnershipTombstone(sm); err != nil {
		return err
	}
	p.cleanupRetries.Delete(sm)
	smf_context.RemoveSMContext(sm.Ref)
	return nil
}
