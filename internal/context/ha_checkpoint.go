package context

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/google/uuid"
)

type haCheckpoint struct {
	Topology                *factory.UserPlaneInformation
	UDMProfile              models.Nrf_NFDisc_NFProfile
	Version                 int
	NFID, Configuration     string
	RecoveryTime            time.Time
	LocalSEID, ContextCount uint64
	TEIDs, ChargingIDs      *idgenerator.IDGenerator
	UEs                     map[string]UeData
	UPFs                    map[string]haUPF
	Sessions                []*haSession
	ChargingReleases        map[string]*ChargingReleaseTask
}

type haUPF struct {
	Draining                     bool
	UUID                         string
	RecoveryTime                 time.Time
	Features                     []byte
	PDRs, FARs, BARs, QERs, URRs *idgenerator.IDGenerator
}

func haConfigurationDigest() (string, error) {
	if factory.SmfConfig == nil || factory.SmfConfig.Configuration == nil {
		return "", fmt.Errorf("missing HA configuration")
	}
	configuration := *factory.SmfConfig.Configuration
	// Validation generates a fallback UUID even when the fixed environment ID
	// overrides it. Hash the effective identity, not that unused random default.
	configuration.NfInstanceId = GetSelf().NfInstanceID
	data, err := json.Marshal([]any{configuration, factory.UERoutingConfig})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}

func snapshotHACheckpoint(recovery time.Time) ([]byte, error) {
	self := GetSelf()
	if self.ULCLSupport || len(self.UserPlaneInformation.UPFs) == 0 {
		return nil, fmt.Errorf("HA checkpoint does not support ULCL")
	}
	unsupportedSubscription := false
	eventExposureSubscriptions.Range(func(_, _ any) bool { unsupportedSubscription = true; return false })
	if unsupportedSubscription {
		return nil, fmt.Errorf("HA checkpoint does not yet persist event exposure subscriptions")
	}
	digest, err := haConfigurationDigest()
	if err != nil {
		return nil, err
	}
	c := haCheckpoint{Version: 6, ChargingReleases: snapshotChargingReleases(), Topology: &factory.UserPlaneInformation{UPNodes: self.UserPlaneInformation.UpNodesToConfiguration(), Links: self.UserPlaneInformation.LinksToConfiguration()}, NFID: self.NfInstanceID, Configuration: digest, RecoveryTime: recovery, UDMProfile: self.UDMProfile,
		LocalSEID: atomic.LoadUint64(&self.LocalSEIDCount), ContextCount: atomic.LoadUint64(&smContextCount),
		TEIDs: TeidGenerator, ChargingIDs: self.ChargingIDGenerator, UPFs: map[string]haUPF{}}
	self.Ues.mu.Lock()
	c.UEs = make(map[string]UeData, len(self.Ues.ues))
	for id, v := range self.Ues.ues {
		c.UEs[id] = v
	}
	self.Ues.mu.Unlock()
	for name, n := range self.UserPlaneInformation.UPFs {
		u := n.UPF
		c.UPFs[name] = haUPF{Draining: u.IsDraining(), UUID: u.UUID(), RecoveryTime: u.RecoveryTimeStamp(), Features: u.UPFunctionFeatures(),
			PDRs: u.pdrIDGenerator, FARs: u.farIDGenerator, BARs: u.barIDGenerator, QERs: u.qerIDGenerator, URRs: u.urrIDGenerator}
	}
	counts := map[string]int{}
	smContextPool.Range(func(_, v any) bool {
		s := v.(*SMContext)
		var r *haSession
		r, err = snapshotHASession(s)
		if err == nil {
			if s.SelectedUPF.UPF.IsAssociated() != nil || s.SelectedUPF.UPF.RecoveryTimeStamp().IsZero() {
				err = fmt.Errorf("session UPF is not associated")
			} else {
				c.Sessions = append(c.Sessions, r)
				if s.SdmCounted {
					counts[s.Identifier]++
				}
			}
		}
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	if err := validateHASubscriptionCounts(c.UEs, counts); err != nil {
		return nil, err
	}
	return json.Marshal(c)
}

func validateHASubscriptionCounts(ues map[string]UeData, counts map[string]int) error {
	for id, ue := range ues {
		if ue.PduSessionCount != counts[id] {
			return fmt.Errorf("HA subscription count mismatch")
		}
	}
	for id, count := range counts {
		if ues[id].PduSessionCount != count {
			return fmt.Errorf("HA missing UE subscription")
		}
	}
	return nil
}

// Startup only: no listener or PFCP worker may run until this returns success.
func restoreHACheckpoint(data []byte) (time.Time, int, error) {
	var c haCheckpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return time.Time{}, 0, err
	}
	fail := func(err error) (time.Time, int, error) { return time.Time{}, 0, err }
	digest, err := haConfigurationDigest()
	if err != nil {
		return fail(err)
	}
	self := GetSelf()
	if (c.Version != 1 && c.Version != 2 && c.Version != 3 && c.Version != 4 && c.Version != 5 && c.Version != 6) || c.NFID != self.NfInstanceID || c.Configuration != digest || c.RecoveryTime.IsZero() ||
		c.TEIDs == nil || c.ChargingIDs == nil || c.UEs == nil {
		return fail(fmt.Errorf("HA checkpoint version, identity or configuration mismatch"))
	}
	if err := validateHAChargingReleases(&c); err != nil {
		return fail(err)
	}
	if err := normalizeHAReportFields(&c); err != nil {
		return fail(err)
	}
	if err := normalizeHAChargingFields(&c); err != nil {
		return fail(err)
	}
	upi := self.UserPlaneInformation
	if c.Version >= 2 {
		if c.Topology == nil || len(c.Topology.UPNodes) == 0 {
			return fail(fmt.Errorf("HA runtime topology missing"))
		}
		upi, err = NewUserPlaneInformation(c.Topology)
		if err != nil {
			return fail(fmt.Errorf("HA runtime topology: %w", err))
		}
		for _, old := range self.UserPlaneInformation.UPFs {
			upfPool.Delete(old.UPF.UUID())
		}
		self.UserPlaneInformation = upi
	}
	if len(c.UPFs) != len(upi.UPFs) {
		return fail(fmt.Errorf("HA UPF topology mismatch"))
	}
	uuidSeen := map[string]bool{}
	for name, r := range c.UPFs {
		n := upi.UPFs[name]
		id, err := uuid.Parse(r.UUID)
		if n == nil || err != nil || id == uuid.Nil || uuidSeen[r.UUID] || r.PDRs == nil || r.FARs == nil || r.BARs == nil || r.QERs == nil || r.URRs == nil {
			return fail(fmt.Errorf("invalid HA UPF record"))
		}
		uuidSeen[r.UUID] = true
		u := n.UPF
		upfPool.Delete(u.UUID())
		u.uuid = id
		upfPool.Store(u.UUID(), u)
		u.SetRecoveryTimeStamp(r.RecoveryTime)
		u.SetDraining(r.Draining)
		u.SetUPFunctionFeatures(r.Features)
		u.pdrIDGenerator, u.farIDGenerator, u.barIDGenerator, u.qerIDGenerator, u.urrIDGenerator = r.PDRs, r.FARs, r.BARs, r.QERs, r.URRs
	}
	AllocateUPFID()
	refs, canonical, seids := map[string]bool{}, map[string]bool{}, map[uint64]bool{}
	counts := map[string]int{}
	sessions := make([]*SMContext, 0, len(c.Sessions))
	for _, r := range c.Sessions {
		s, err := restoreHASession(r, upi)
		if err != nil {
			return fail(err)
		}
		key := canonicalName(s.Identifier, s.PDUSessionID)
		if refs[s.Ref] || canonical[key] || s.DNNInfo == nil || s.LocalSEID > c.ContextCount ||
			s.SelectedUPF.UPF.RecoveryTimeStamp().IsZero() {
			return fail(fmt.Errorf("invalid or duplicate HA session"))
		}
		refs[s.Ref], canonical[key] = true, true
		pool := findPoolByAddr(s.SelectedUPF, s.PDUAddress, s.UseStaticIP)
		if pool == nil || pool.Allocate(s.PDUAddress) == nil {
			return fail(fmt.Errorf("HA UE IP reservation failed"))
		}
		for _, id := range []uint32{s.LocalULTeid, s.LocalDLTeid, s.LocalULTeidForSplitPDUSession, s.LocalDLTeidForSplitPDUSession} {
			if !c.TEIDs.IsAllocated(int64(id)) {
				return fail(fmt.Errorf("HA TEID not reserved"))
			}
		}
		if !c.ChargingIDs.IsAllocated(int64(s.ChargingID)) {
			return fail(fmt.Errorf("HA charging ID not reserved"))
		}
		for _, pc := range s.PFCPContext {
			if seids[pc.LocalSEID] || pc.LocalSEID > c.LocalSEID {
				return fail(fmt.Errorf("duplicate or unreserved HA SEID"))
			}
			seids[pc.LocalSEID] = true
			if err := restoreHARulePools(s.SelectedUPF.UPF, pc); err != nil {
				return fail(err)
			}
		}
		if s.SdmCounted {
			counts[s.Identifier]++
		}
		sessions = append(sessions, s)
	}
	if err := validateHASubscriptionCounts(c.UEs, counts); err != nil {
		return fail(err)
	}
	for ref := range c.ChargingReleases {
		if refs[ref] {
			return fail(fmt.Errorf("charging release outbox conflicts with live Session"))
		}
	}
	TeidGenerator, self.ChargingIDGenerator = c.TEIDs, c.ChargingIDs
	atomic.StoreUint64(&self.LocalSEIDCount, c.LocalSEID)
	atomic.StoreUint64(&smContextCount, c.ContextCount)
	self.Ues.ues = c.UEs
	self.UDMProfile = c.UDMProfile
	for _, s := range sessions {
		smContextPool.Store(s.Ref, s)
		canonicalRef.Store(canonicalName(s.Identifier, s.PDUSessionID), s.Ref)
		for _, pc := range s.PFCPContext {
			seidSMContextMap.Store(pc.LocalSEID, s)
		}
	}
	chargingReleases.Lock()
	chargingReleases.requests = c.ChargingReleases
	chargingReleases.Unlock()
	return c.RecoveryTime, len(sessions), nil
}

func restoreHARulePools(u *UPF, pc *PFCPSessionContext) error {
	for id, p := range pc.PDRs {
		if !u.pdrIDGenerator.IsAllocated(int64(id)) || !u.farIDGenerator.IsAllocated(int64(p.FAR.FARID)) {
			return fmt.Errorf("HA rule ID not reserved")
		}
		if _, loaded := u.pdrPool.LoadOrStore(id, p); loaded {
			return fmt.Errorf("duplicate global HA PDR ID")
		}
		u.farPool.Store(p.FAR.FARID, p.FAR)
		if b := p.FAR.BAR; b != nil {
			if !u.barIDGenerator.IsAllocated(int64(b.BARID)) {
				return fmt.Errorf("HA BAR ID not reserved")
			}
			u.barPool.Store(b.BARID, b)
		}
		for _, q := range p.QER {
			if !u.qerIDGenerator.IsAllocated(int64(q.QERID)) {
				return fmt.Errorf("HA QER ID not reserved")
			}
			u.qerPool.Store(q.QERID, q)
		}
		for _, r := range p.URR {
			u.urrPool.Store(r.URRID, r)
		}
	}
	return nil
}

// v1/v2 predate pending invocations. v3 requires the field even when it is null.
func normalizeHAChargingFields(c *haCheckpoint) error {
	for _, session := range c.Sessions {
		if session == nil {
			return fmt.Errorf("nil HA Session")
		}
		if _, ok := session.Fields["PendingCharging"]; ok {
			continue
		}
		if c.Version >= 3 {
			return fmt.Errorf("missing checkpoint field PendingCharging")
		}
		if session.Fields == nil {
			return fmt.Errorf("missing HA Session fields")
		}
		session.Fields["PendingCharging"] = json.RawMessage("null")
	}
	return nil
}

// Only older formats may omit the newly persisted response cache.
func normalizeHAReportFields(c *haCheckpoint) error {
	for _, session := range c.Sessions {
		if session == nil || session.Fields == nil {
			return fmt.Errorf("missing HA Session fields")
		}
		if _, ok := session.Fields["PFCPReportReplies"]; ok {
			continue
		}
		if c.Version >= 4 {
			return fmt.Errorf("missing checkpoint field PFCPReportReplies")
		}
		session.Fields["PFCPReportReplies"] = json.RawMessage("null")
	}
	return nil
}
