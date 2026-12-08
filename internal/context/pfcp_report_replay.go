package context

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/wmnsk/go-pfcp/message"
)

const maxPFCPReportReplies = 4096

// Retention is the report replay window (at least 12 seconds). Retries beyond
// that interval and interrupted procedures still need durable input recovery.
type PFCPReportReply struct {
	LocalSEID, RemoteSEID uint64
	UPFID                 string
	RecoveryTime          time.Time
	Sequence              uint32
	Digest                string
	Expires               time.Time
}

// The caller holds SMLock through lookup, procedure completion and checkpoint.
func (s *SMContext) LookupPFCPReportReply(request *message.SessionReportRequest, upf *UPF, now time.Time, retention time.Duration) (*PFCPReportReply, bool, error) {
	if request == nil || upf == nil || retention <= 0 || upf.RecoveryTimeStamp().IsZero() {
		return nil, false, fmt.Errorf("invalid PFCP report replay scope")
	}
	packet := make([]byte, request.MarshalLen())
	if err := request.MarshalTo(packet); err != nil {
		return nil, false, err
	}
	digest := sha256.Sum256(packet)
	candidate := &PFCPReportReply{LocalSEID: request.SEID(), UPFID: upf.UUID(), RecoveryTime: upf.RecoveryTimeStamp(), Sequence: request.Sequence(), Digest: hex.EncodeToString(digest[:]), Expires: now.Add(retention)}
	kept := s.PFCPReportReplies[:0]
	for _, entry := range s.PFCPReportReplies {
		if now.Before(entry.Expires) {
			kept = append(kept, entry)
		}
	}
	s.PFCPReportReplies = kept
	for _, entry := range kept {
		if entry.LocalSEID == candidate.LocalSEID && entry.UPFID == candidate.UPFID && entry.RecoveryTime.Equal(candidate.RecoveryTime) && entry.Sequence == candidate.Sequence {
			if entry.Digest != candidate.Digest {
				return nil, false, fmt.Errorf("PFCP report sequence reused with different content")
			}
			copy := entry
			return &copy, true, nil
		}
	}
	if len(kept) >= maxPFCPReportReplies {
		return nil, false, fmt.Errorf("PFCP report replay cache full")
	}
	return candidate, false, nil
}

func (s *SMContext) validatePFCPReportReplies() error {
	if len(s.PFCPReportReplies) > maxPFCPReportReplies {
		return fmt.Errorf("oversized PFCP report replay cache")
	}
	seen := map[string]bool{}
	for _, entry := range s.PFCPReportReplies {
		digest, err := hex.DecodeString(entry.Digest)
		if err != nil || len(digest) != sha256.Size || entry.LocalSEID == 0 || entry.RemoteSEID == 0 || entry.UPFID == "" || entry.Sequence > 0xffffff || entry.Expires.IsZero() || entry.RecoveryTime.IsZero() {
			return fmt.Errorf("invalid PFCP report replay entry")
		}
		key := fmt.Sprintf("%d/%s/%s/%d", entry.LocalSEID, entry.UPFID, entry.RecoveryTime.UTC().Format(time.RFC3339Nano), entry.Sequence)
		if seen[key] {
			return fmt.Errorf("duplicate PFCP report replay identity")
		}
		seen[key] = true
	}
	return nil
}
