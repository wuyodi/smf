package context

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/free5gc/smf/internal/logger"
)

// Only a pure USAR without paging or a previous invocation is eligible.
// Before Commit the only changes are local; no PFCP reply or HTTP is allowed.
// Never wait for a session lock while holding the checkpoint lock.
type UsageTransaction struct {
	s         *haStore
	sm        *SMContext
	preparing bool
	reports   []UsageReport
	replies   []PFCPReportReply
	sequence  int64
}

func (sm *SMContext) BeginUsage() *UsageTransaction {
	s := smfHA
	if s == nil || os.Getenv("SMF_HA_USAGE_COMMIT") != "1" {
		return nil
	}
	sm.SMLock.mu.Lock()
	sm.ChargingRequestMu.Lock()
	s.mu.Lock()
	_, err := os.Lstat(filepath.Join(s.dir, "dirty"))
	if s.active != 0 || s.blockedReason != "" || !errors.Is(err, os.ErrNotExist) || GetSMContextByRef(sm.Ref) != sm || sm.PendingCharging != nil || sm.State() != Active {
		s.mu.Unlock()
		sm.ChargingRequestMu.Unlock()
		sm.SMLock.mu.Unlock()
		return nil
	}
	return &UsageTransaction{s: s, sm: sm, preparing: true, reports: sm.UrrReports, replies: append([]PFCPReportReply(nil), sm.PFCPReportReplies...), sequence: sm.ChargingSequence}
}

func (tx *UsageTransaction) Close() {
	sm := tx.sm
	if tx.preparing {
		sm.UrrReports, sm.PFCPReportReplies, sm.ChargingSequence, sm.PendingCharging = tx.reports, tx.replies, tx.sequence, nil
		tx.s.mu.Unlock()
	}
	sm.ChargingRequestMu.Unlock()
	sm.SMLock.mu.Unlock()
}

// The stage is not an authorized HTTP request. The checkpoint atomically
// publishes the PFCP replay key, usage and the exact invocation together.
const usageStage = ".ha-usage-stage"

func (tx *UsageTransaction) Commit() error {
	s, sm := tx.s, tx.sm
	if !tx.preparing || len(sm.PFCPReportReplies) == 0 {
		return fmt.Errorf("invalid usage transaction")
	}
	payload, err := snapshotHACheckpoint(s.recovery)
	if err != nil {
		return err
	}
	var dir, name string
	if p := sm.PendingCharging; p != nil {
		if p.Kind != CHARGING_UPDATE {
			return fmt.Errorf("expected charging update")
		}
		dir, name, err = s.chargingJournalPath(sm)
		if err != nil {
			return err
		}
		if _, err = os.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("charging journal collision")
		}
		if err = writeChargingJournal(dir, usageStage, &chargingJournal{Version: 1, SessionRef: sm.Ref, Request: p, UsageCheckpoint: fmt.Sprintf("%x", sha256.Sum256(payload))}); err != nil {
			return err
		}
	}
	if s.trace != nil {
		s.trace.marker = ""
	}
	// An error after checkpoint rename is ambiguous. Never roll memory back
	// and continue serving over an already published sequence.
	if err = s.save(payload); err != nil {
		logger.MainLog.Fatalf("SMF HA usage checkpoint: %v", err)
	}
	if name != "" {
		if err = promoteUsage(dir, name); err != nil {
			logger.MainLog.Fatalf("SMF HA usage journal: %v", err)
		}
	}
	tx.preparing = false
	s.traceEvent("usage_committed", 0, "")
	s.mu.Unlock()
	return nil
}

func promoteUsage(dir, name string) error {
	if err := os.Rename(filepath.Join(dir, usageStage), filepath.Join(dir, name)); err != nil {
		return err
	}
	return haSyncDirectory(dir)
}

// The result is already durable. A crash before the next snapshot reuses
// that result via SMFHAChargingPrepare. Quota effects need the ordinary fence.
func (tx *UsageTransaction) Finish(applyQuota func()) {
	if applyQuota != nil {
		end := SMFHAActivity()
		defer end()
		tx.sm.PendingCharging = nil
		tx.sm.ChargingRequestMu.Unlock()
		defer tx.sm.ChargingRequestMu.Lock()
		applyQuota()
		return
	}
	tx.s.mu.Lock()
	tx.sm.PendingCharging = nil
	tx.s.traceEvent("usage_accepted", 0, "")
	tx.s.mu.Unlock()
}
