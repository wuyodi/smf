package context

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/internal/logger"
	"github.com/sirupsen/logrus"
)

var errHAUnstableSession = errors.New("HA checkpoint requires a stable IPv4 session")

// HA session version 1 supports active IPv4 sessions with single-hop paths.
// Graph edges use IDs; locks, callbacks and topology objects are never decoded.
type haSession struct {
	Fields        map[string]json.RawMessage
	DefaultRuleID uint8
	QosDataToQFI  map[string]uint8
	SelectedUPF   string
	Paths         []haPath
	PathAllocator *idgenerator.IDGenerator
	ANIP          []byte
	ANTEID        uint32
	PCCRules      map[string]haPCCRule
}

type haPCCRule struct {
	Model  *models.Pcf_SMPolCtrl_PccRule
	QFI    uint8
	PathID int64
}

type haPath struct {
	ID                           int64
	Default, GBR                 bool
	Destination                  Destination
	UPF                          string
	UpTEID, DownTEID             uint32
	UpPDR, DownPDR               uint16
	UpAdditional, DownAdditional []uint16
}

// Every excluded field is either explicitly represented above, reconstructed
// from the validated configuration, or required to be empty by validateHASession.
var haSessionExcluded = map[string]bool{
	"Tunnel": true, "DCTunnel": true, "SelectedUPF": true, "BPManager": true,
	"DNNInfo": true, "PCCRules": true, "DCPCCRules": true,
	"IndirectForwardingTunnel": true, "DataPathToBeRemoved": true,
	"Log": true, "SMLock": true, "ChargingRequestMu": true, "UrrTableMutex": true, "T3591": true, "T3592": true,
}

func validateHASession(s *SMContext) error {
	if s != nil {
		if err := s.validatePFCPReportReplies(); err != nil {
			return err
		}
	}
	if s != nil && s.PendingCharging != nil {
		p := s.PendingCharging
		uri, err := url.Parse(p.URI)
		if err != nil || uri.Host == "" || (uri.Scheme != "http" && uri.Scheme != "https") || uri.User != nil || uri.Fragment != "" ||
			p.Kind > CHARGING_RELEASE || p.Body == nil || p.Body.InvocationSequenceNumber < 0 ||
			int64(p.Body.InvocationSequenceNumber)+1 != s.ChargingSequence || p.DataRef != s.ChargingDataRef {
			return fmt.Errorf("invalid pending charging invocation")
		}
	}
	if s == nil || s.State() != Active || s.Smf_PDUSess_SmContextCreateData == nil ||
		s.Ref == "" || s.Identifier == "" || s.PDUAddress.To4() == nil || s.SelectedUPF == nil ||
		s.Tunnel == nil || s.T3591 != nil || s.T3592 != nil || s.NrdcIndicator ||
		s.IndirectForwardingTunnel != nil || s.DLDirectForwardingTunnel != nil ||
		len(s.DataPathToBeRemoved) != 0 || len(s.DCPCCRules) != 0 ||
		(s.DCTunnel != nil && len(s.DCTunnel.DataPathPool) != 0) ||
		s.chargingReleaseNext != nil || s.PFCPReleaseDone || s.PDUSessionRelease_DUE_TO_DUP_PDU_ID || s.chargingReleaseDone ||
		len(s.QosFlowsToBeForwarded) != 0 ||
		(s.UpCnxState != models.Smf_PDUSess_UpCnxState_ACTIVATED && s.UpCnxState != models.Smf_PDUSess_UpCnxState_DEACTIVATED) {
		return errHAUnstableSession
	}
	if s.UpCnxState == models.Smf_PDUSess_UpCnxState_DEACTIVATED {
		for _, path := range s.Tunnel.DataPathPool {
			if path == nil || path.FirstDPNode == nil || path.FirstDPNode.DownLinkTunnel == nil {
				return fmt.Errorf("idle session has incomplete downlink path")
			}
			pdr := path.FirstDPNode.DownLinkTunnel.PDR
			if pdr == nil || pdr.Disabled || pdr.FAR == nil || !pdr.FAR.ApplyAction.Buff || !pdr.FAR.ApplyAction.Nocp || pdr.FAR.ApplyAction.Forw || pdr.FAR.ApplyAction.Drop {
				return fmt.Errorf("idle session has no committed downlink buffering rule")
			}
		}
	}
	if s.HoState != "" && string(s.HoState) != "COMPLETED" && string(s.HoState) != "NONE" {
		return fmt.Errorf("HA checkpoint does not support handover")
	}
	if b := s.BPManager; b != nil && (b.BPStatus != UnInitialized || len(b.ActivatedPaths) != 0 ||
		b.ActivatingPath != nil || len(b.UpdatedBranchingPoint) != 0 || b.ULCL != nil) {
		return fmt.Errorf("HA checkpoint does not support branching")
	}
	for _, c := range s.ChargingInfo {
		if c == nil || c.VolumeLimitExpiryTimer != nil || c.EventLimitExpiryTimer != nil ||
			c.ChargingMethod == models.Chf_ConvCharging_QuotaManagementIndicator_ONLINE_CHARGING {
			return fmt.Errorf("HA checkpoint does not support active charging timers or online quota")
		}
	}
	for _, flow := range s.AdditionalQosFlows {
		if flow == nil || flow.State != QoSFlowSet {
			return fmt.Errorf("HA checkpoint has pending QoS flow")
		}
	}
	if len(s.PFCPContext) != 1 {
		return fmt.Errorf("HA checkpoint requires one UPF per session")
	}
	for ip, pc := range s.PFCPContext {
		if pc == nil || pc.LocalSEID == 0 || pc.RemoteSEID == 0 || len(pc.PDRs) == 0 ||
			ip != s.SelectedUPF.NodeID.ResolveNodeIdToIp().String() {
			return fmt.Errorf("invalid committed PFCP context")
		}
		for id, p := range pc.PDRs {
			if p == nil || p.PDRID != id || p.FAR == nil || (!p.Disabled &&
				(p.State != RULE_CREATE || p.FAR.State != RULE_CREATE)) {
				return fmt.Errorf("uncommitted PDR/FAR")
			}
			for _, q := range p.QER {
				if q == nil || q.State != RULE_CREATE {
					return fmt.Errorf("uncommitted QER")
				}
			}
			for _, u := range p.URR {
				if u == nil || u.VolumeQuota != 0 || !u.QuotaValidityTime.IsZero() ||
					s.GetUrrState(s.SelectedUPF.UPF.UUID(), u.URRID) != RULE_CREATE {
					return fmt.Errorf("uncommitted URR or online quota")
				}
			}
		}
	}
	return nil
}

// Caller holds the session lock or has stopped all session writers.
func snapshotHASession(s *SMContext) (*haSession, error) {
	if s == nil {
		return nil, fmt.Errorf("nil HA session")
	}
	s.chargingReleaseMu.Lock()
	defer s.chargingReleaseMu.Unlock()
	if err := validateHASession(s); err != nil {
		return nil, err
	}
	r := &haSession{Fields: map[string]json.RawMessage{}, DefaultRuleID: s.defRuleID,
		QosDataToQFI: s.qosDataToQFI, SelectedUPF: s.SelectedUPF.Name,
		PathAllocator: s.Tunnel.PathIDGenerator, ANIP: s.Tunnel.ANInformation.IPAddress,
		ANTEID: s.Tunnel.ANInformation.TEID, PCCRules: map[string]haPCCRule{}}
	v := reflect.ValueOf(s).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if !f.IsExported() || haSessionExcluded[f.Name] {
			continue
		}
		data, err := json.Marshal(v.Field(i).Interface())
		if err != nil {
			return nil, fmt.Errorf("checkpoint field %s: %w", f.Name, err)
		}
		r.Fields[f.Name] = data
	}
	for id, path := range s.Tunnel.DataPathPool {
		if path == nil || path.PathID != id || !path.Activated || path.HasBranchingPoint ||
			path.FirstDPNode == nil {
			return nil, fmt.Errorf("invalid active path")
		}
		n := path.FirstDPNode
		if n.UPF != s.SelectedUPF.UPF || n.IsBranchingPoint || n.Next() != nil || n.Prev() != nil ||
			n.UpLinkTunnel == nil || n.DownLinkTunnel == nil || n.UpLinkTunnel.DestEndPoint != n ||
			n.DownLinkTunnel.DestEndPoint != n || len(n.UpLinkTunnel.RetiringPDRs) != 0 || len(n.DownLinkTunnel.RetiringPDRs) != 0 ||
			n.UpLinkTunnel.PDR == nil || n.DownLinkTunnel.PDR == nil {
			return nil, fmt.Errorf("HA checkpoint requires single-hop committed tunnels")
		}
		p := haPath{ID: id, Default: path.IsDefaultPath, GBR: path.GBRFlow, Destination: path.Destination,
			UPF: s.SelectedUPF.Name, UpTEID: n.UpLinkTunnel.TEID, DownTEID: n.DownLinkTunnel.TEID,
			UpPDR: n.UpLinkTunnel.PDR.PDRID, DownPDR: n.DownLinkTunnel.PDR.PDRID}
		for _, x := range n.UpLinkTunnel.AdditionalPDRs {
			if x == nil {
				return nil, fmt.Errorf("nil additional PDR")
			}
			p.UpAdditional = append(p.UpAdditional, x.PDRID)
		}
		for _, x := range n.DownLinkTunnel.AdditionalPDRs {
			if x == nil {
				return nil, fmt.Errorf("nil additional PDR")
			}
			p.DownAdditional = append(p.DownAdditional, x.PDRID)
		}
		r.Paths = append(r.Paths, p)
	}
	if len(r.Paths) == 0 {
		return nil, fmt.Errorf("no active path")
	}
	for id, rule := range s.PCCRules {
		if rule == nil || rule.Datapath == nil || s.Tunnel.DataPathPool[rule.Datapath.PathID] != rule.Datapath {
			return nil, fmt.Errorf("PCC rule references unknown path")
		}
		r.PCCRules[id] = haPCCRule{Model: rule.Pcf_SMPolCtrl_PccRule, QFI: rule.QFI, PathID: rule.Datapath.PathID}
	}
	return r, nil
}

// Restores a detached context; the caller publishes indexes only after every
// session and global resource reservation has been validated.
func restoreHASession(r *haSession, topology *UserPlaneInformation) (*SMContext, error) {
	if r == nil || topology == nil {
		return nil, fmt.Errorf("missing session or topology")
	}
	s := new(SMContext)
	v := reflect.ValueOf(s).Elem()
	expected := 0
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if !f.IsExported() || haSessionExcluded[f.Name] {
			continue
		}
		expected++
		data, ok := r.Fields[f.Name]
		if !ok {
			return nil, fmt.Errorf("missing checkpoint field %s", f.Name)
		}
		if err := json.Unmarshal(data, v.Field(i).Addr().Interface()); err != nil {
			return nil, fmt.Errorf("restore field %s: %w", f.Name, err)
		}
	}
	if len(r.Fields) != expected {
		return nil, fmt.Errorf("unknown checkpoint fields")
	}
	s.SelectedUPF = topology.UPFs[r.SelectedUPF]
	if s.SelectedUPF == nil || s.SelectedUPF.UPF == nil {
		return nil, fmt.Errorf("unknown saved UPF")
	}
	s.defRuleID, s.qosDataToQFI = r.DefaultRuleID, r.QosDataToQFI
	s.state = Active
	s.Log = logger.PduSessLog.WithFields(logrus.Fields{logger.FieldSupi: s.Identifier, logger.FieldPDUSessionID: fmt.Sprint(s.PDUSessionID)})
	s.DCTunnel = NewUPTunnel()
	s.BPManager = NewBPManager(s.Identifier)
	s.DCPCCRules = make(map[string]*PCCRule)
	s.DataPathToBeRemoved = make(map[int64]*DataPath)
	s.DNNInfo = RetrieveDnnInformation(s.SNssai, s.Dnn)
	s.Tunnel = NewUPTunnel()
	s.Tunnel.PathIDGenerator = r.PathAllocator
	s.Tunnel.ANInformation.IPAddress = r.ANIP
	s.Tunnel.ANInformation.TEID = r.ANTEID
	if r.PathAllocator == nil {
		return nil, fmt.Errorf("missing path allocator")
	}
	pc := s.PFCPContext[s.SelectedUPF.NodeID.ResolveNodeIdToIp().String()]
	if pc == nil {
		return nil, fmt.Errorf("missing path PFCP context")
	}
	peerIP := pc.NodeID.ResolveNodeIdToIp()
	if peerIP == nil || peerIP.IsUnspecified() || !peerIP.Equal(s.SelectedUPF.UPF.NodeID.ResolveNodeIdToIp()) {
		return nil, fmt.Errorf("saved PFCP NodeID does not match selected UPF")
	}
	// Older topology checkpoints converted FQDNs to IPs; retain one canonical identity.
	pc.NodeID = s.SelectedUPF.UPF.NodeID
	if err := canonicalizeHARules(s, pc); err != nil {
		return nil, err
	}
	for _, p := range r.Paths {
		if p.ID <= 0 || p.UPF != r.SelectedUPF || s.Tunnel.DataPathPool[p.ID] != nil {
			return nil, fmt.Errorf("invalid path reference")
		}
		n := NewDataPathNode()
		n.UPF = s.SelectedUPF.UPF
		n.UpLinkTunnel.DestEndPoint = n
		n.DownLinkTunnel.DestEndPoint = n
		n.UpLinkTunnel.TEID, n.DownLinkTunnel.TEID = p.UpTEID, p.DownTEID
		n.UpLinkTunnel.PDR, n.DownLinkTunnel.PDR = pc.PDRs[p.UpPDR], pc.PDRs[p.DownPDR]
		if n.UpLinkTunnel.PDR == nil || n.DownLinkTunnel.PDR == nil {
			return nil, fmt.Errorf("unknown path PDR")
		}
		for _, id := range p.UpAdditional {
			if pc.PDRs[id] == nil {
				return nil, fmt.Errorf("unknown extra PDR")
			}
			n.UpLinkTunnel.AdditionalPDRs = append(n.UpLinkTunnel.AdditionalPDRs, pc.PDRs[id])
		}
		for _, id := range p.DownAdditional {
			if pc.PDRs[id] == nil {
				return nil, fmt.Errorf("unknown extra PDR")
			}
			n.DownLinkTunnel.AdditionalPDRs = append(n.DownLinkTunnel.AdditionalPDRs, pc.PDRs[id])
		}
		s.Tunnel.DataPathPool[p.ID] = &DataPath{PathID: p.ID, Activated: true, IsDefaultPath: p.Default, GBRFlow: p.GBR, Destination: p.Destination, FirstDPNode: n}
	}
	s.PCCRules = make(map[string]*PCCRule)
	for id, p := range r.PCCRules {
		path := s.Tunnel.DataPathPool[p.PathID]
		if path == nil {
			return nil, fmt.Errorf("unknown PCC path")
		}
		s.PCCRules[id] = &PCCRule{Pcf_SMPolCtrl_PccRule: p.Model, QFI: p.QFI, Datapath: path}
	}
	if err := validateHASession(s); err != nil {
		return nil, err
	}
	return s, nil
}

func canonicalRule[T any, K comparable](pool map[K]*T, id K, r *T) (*T, error) {
	if r == nil {
		return nil, fmt.Errorf("nil checkpoint rule")
	}
	if old := pool[id]; old != nil {
		if !reflect.DeepEqual(old, r) {
			return nil, fmt.Errorf("conflicting checkpoint rule %v", id)
		}
		return old, nil
	}
	pool[id] = r
	return r, nil
}

func canonicalizeHARules(s *SMContext, pc *PFCPSessionContext) error {
	fars, qers, urrs, bars := map[uint32]*FAR{}, map[uint32]*QER{}, map[uint32]*URR{}, map[uint8]*BAR{}
	for _, p := range pc.PDRs {
		if p == nil || p.FAR == nil {
			return fmt.Errorf("missing PDR/FAR")
		}
		var err error
		p.FAR, err = canonicalRule(fars, p.FAR.FARID, p.FAR)
		if err != nil {
			return err
		}
		if p.FAR.BAR != nil {
			p.FAR.BAR, err = canonicalRule(bars, p.FAR.BAR.BARID, p.FAR.BAR)
			if err != nil {
				return err
			}
		}
		for i, q := range p.QER {
			if q == nil {
				return fmt.Errorf("nil QER")
			}
			p.QER[i], err = canonicalRule(qers, q.QERID, q)
			if err != nil {
				return err
			}
		}
		for i, u := range p.URR {
			if u == nil {
				return fmt.Errorf("nil URR")
			}
			p.URR[i], err = canonicalRule(urrs, u.URRID, u)
			if err != nil {
				return err
			}
		}
	}
	for _, table := range s.UrrTable {
		for id, e := range table {
			if e == nil || e.State != RULE_CREATE || e.RefCount <= 0 || e.Rule == nil || e.Rule.URRID != id {
				return fmt.Errorf("invalid URR table")
			}
			var err error
			e.Rule, err = canonicalRule(urrs, id, e.Rule)
			if err != nil {
				return err
			}
		}
	}
	return nil
}
