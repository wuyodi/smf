package message

import (
	"errors"
	"fmt"
	"sort"

	"github.com/free5gc/smf/internal/context"
	"github.com/wmnsk/go-pfcp/ie"
	wire "github.com/wmnsk/go-pfcp/message"
)

// ErrURRRestoration identifies a local failure before any PFCP transaction.
var ErrURRRestoration = errors.New("cannot restore URR")

// BuildSessionRestorationRequest rebuilds only committed rules, without changing
// the live SMF graph. The caller holds SMLock throughout build and response commit.
func BuildSessionRestorationRequest(sm *context.SMContext, upf *context.UPF) (*wire.SessionEstablishmentRequest, error) {
	if sm == nil || upf == nil || sm.State() != context.Active || sm.T3591 != nil || sm.T3592 != nil {
		return nil, fmt.Errorf("UPF restoration requires a stable active session")
	}
	ip := upf.NodeID.ResolveNodeIdToIp().String()
	pc := sm.PFCPContext[ip]
	if pc == nil || pc.LocalSEID == 0 || len(pc.PDRs) == 0 {
		return nil, fmt.Errorf("missing committed PFCP context")
	}
	base, err := BuildSessionEstablishmentRequest(upf.NodeID, ip, upf.UUID(), sm, nil, nil, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	ies := []*ie.IE{base.NodeID, base.CPFSEID, base.PDNType}
	if base.SNSSAI != nil {
		ies = append(ies, base.SNSSAI)
	}
	fars := map[uint32]*context.FAR{}
	qers := map[uint32]*context.QER{}
	urrs := map[uint32]*context.URR{}
	bars := map[uint8]*context.BAR{}
	ids := make([]int, 0, len(pc.PDRs))
	for id := range pc.PDRs {
		ids = append(ids, int(id))
	}
	sort.Ints(ids)
	for _, id := range ids {
		pdr := pc.PDRs[uint16(id)]
		if pdr == nil || pdr.PDRID != uint16(id) {
			return nil, fmt.Errorf("invalid PDR index %d", id)
		}
		if pdr.Disabled {
			continue
		}
		if pdr.State != context.RULE_CREATE || pdr.FAR == nil {
			return nil, fmt.Errorf("PDR %d has uncommitted state", id)
		}
		i, e := newCreatePDRIE(pdr)
		if e != nil {
			return nil, e
		}
		ies = append(ies, i)
		far := pdr.FAR
		if far.State != context.RULE_CREATE {
			return nil, fmt.Errorf("FAR %d has uncommitted state", far.FARID)
		}
		fars[far.FARID] = far
		if far.BAR != nil {
			bars[far.BAR.BARID] = far.BAR
		}
		for _, qer := range pdr.QER {
			if qer == nil || qer.State != context.RULE_CREATE {
				return nil, fmt.Errorf("uncommitted QER")
			}
			qers[qer.QERID] = qer
		}
		for _, urr := range pdr.URR {
			if urr == nil || sm.GetUrrState(upf.UUID(), urr.URRID) != context.RULE_CREATE {
				return nil, fmt.Errorf("%w: uncommitted URR on PDR %d", ErrURRRestoration, id)
			}
			// Lost usage must not grant a subscriber the original online quota again.
			if urr.VolumeQuota != 0 || !urr.QuotaValidityTime.IsZero() {
				return nil, fmt.Errorf("%w %d: online quota restoration requires durable usage accounting", ErrURRRestoration, urr.URRID)
			}
			urrs[urr.URRID] = urr
		}
	}
	for _, id := range sortedRuleIDs(fars) {
		far := fars[id]
		// End Marker is a one-shot operation, never replay it during restoration.
		copyFAR := *far
		if far.ForwardingParameters != nil {
			fp := *far.ForwardingParameters
			fp.SendEndMarker = false
			copyFAR.ForwardingParameters = &fp
		}
		i, e := newCreateFARIE(&copyFAR)
		if e != nil {
			return nil, e
		}
		ies = append(ies, i)
	}
	for _, id := range sortedRuleIDs(qers) {
		i, e := newCreateQERIE(qers[id])
		if e != nil {
			return nil, e
		}
		ies = append(ies, i)
	}
	for _, id := range sortedRuleIDs(urrs) {
		i, e := newCreateURRIE(urrs[id])
		if e != nil {
			return nil, fmt.Errorf("%w %d: %w", ErrURRRestoration, id, e)
		}
		ies = append(ies, i)
	}
	if len(bars) > 1 {
		return nil, fmt.Errorf("multiple BARs are not supported")
	}
	for _, bar := range bars {
		if bar.State != context.RULE_CREATE {
			return nil, fmt.Errorf("uncommitted BAR")
		}
		ies = append(ies, newCreateBARIE(bar))
	}
	return wire.NewSessionEstablishmentRequest(1, 0, 0, 0, 0, ies...), nil
}
