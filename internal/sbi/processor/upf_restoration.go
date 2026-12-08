package processor

import (
	"context"
	"errors"
	"fmt"
	"net"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/logger"
	pfcp_message "github.com/free5gc/smf/internal/pfcp/message"
	"github.com/wmnsk/go-pfcp/ie"
)

// restoreUPFSessions requires a new association with an UPF that discarded the old
// association's sessions. It never retries an uncertain establishment as a new transaction.
func (p *Processor) restoreUPFSessions(ctx context.Context, upf *smf_context.UPF, sessions []*smf_context.SMContext) error {
	client, ok := p.getActivePFCPClient().(SessionEstablishmentPFCPClient)
	if !ok {
		return fmt.Errorf("restoration PFCP client unavailable")
	}
	for _, sm := range sessions {
		if err := p.restoreUPFSession(ctx, client, upf, sm); err != nil {
			return err
		}
	}
	logger.MainLog.Infof("HA UPF restoration completed: sessions=%d", len(sessions))
	return nil
}

func (p *Processor) restoreUPFSession(ctx context.Context, client SessionEstablishmentPFCPClient, upf *smf_context.UPF, sm *smf_context.SMContext) error {
	sm.SMLock.Lock()
	defer sm.SMLock.Unlock()
	request, err := pfcp_message.BuildSessionRestorationRequest(sm, upf)
	if err != nil {
		return err
	}
	pc := sm.PFCPContext[upf.NodeID.ResolveNodeIdToIp().String()]
	pc.RemoteSEID = 0
	response, err := client.SendSessionEstablishmentRequest(ctx, request,
		&net.UDPAddr{IP: upf.NodeID.ResolveNodeIdToIp(), Port: pfcpPeerPort}, pc.LocalSEID)
	if err != nil {
		return fmt.Errorf("UPF restoration outcome uncertain: %w", err)
	}
	if response == nil || response.Cause == nil || response.UPFSEID == nil || response.SEID() != pc.LocalSEID {
		return fmt.Errorf("invalid UPF restoration response")
	}
	cause, err := response.Cause.Cause()
	if err != nil || cause != ie.CauseRequestAccepted {
		return fmt.Errorf("UPF rejected restoration")
	}
	remote, err := response.UPFSEID.FSEID()
	if err != nil || remote.SEID == 0 {
		return fmt.Errorf("invalid restored UPF SEID")
	}
	// This path supplied explicit UE IP/TEIDs; the UPF may not replace them.
	for _, created := range response.CreatedPDR {
		if created == nil {
			return fmt.Errorf("nil restored PDR")
		}
		id, e := created.PDRID()
		if e != nil || pc.PDRs[id] == nil {
			return fmt.Errorf("unknown restored PDR")
		}
		addr, e := created.UEIPAddress()
		if e != nil && !errors.Is(e, ie.ErrIENotFound) {
			return fmt.Errorf("invalid restored UE address: %w", e)
		}
		if e == nil && addr.IPv4Address != nil && !addr.IPv4Address.Equal(sm.PDUAddress) {
			return fmt.Errorf("UPF changed UE address during restoration")
		}
		teid, e := created.FTEID()
		if e != nil && !errors.Is(e, ie.ErrIENotFound) {
			return fmt.Errorf("invalid restored tunnel: %w", e)
		}
		if e == nil {
			old := pc.PDRs[id].PDI.LocalFTeid
			if old == nil || teid.TEID != old.Teid || !teid.IPv4Address.Equal(old.Ipv4Address) {
				return fmt.Errorf("UPF changed tunnel during restoration")
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pc.RemoteSEID = remote.SEID
	// shortcut: unreported pre-crash offline usage is unavailable; durable UPF counters are needed for billing continuity.
	logger.MainLog.Warn("HA UPF restored forwarding; pre-crash unreported usage is unknown")
	return nil
}
