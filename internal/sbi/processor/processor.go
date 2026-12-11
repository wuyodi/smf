package processor

import (
	"sync"

	"github.com/free5gc/smf/internal/sbi/consumer"
	"github.com/free5gc/smf/pkg/app"
)

const (
	CONTEXT_NOT_FOUND = "CONTEXT_NOT_FOUND"
)

type ProcessorSmf interface {
	app.App

	Consumer() *consumer.Consumer
}

type Processor struct {
	ProcessorSmf
	smContextStore         smContextStore
	sessionOwnerID         string
	takeoverSet            string
	takeoverEnterpriseID   uint16
	takeoverLocks          [64]sync.Mutex
	pendingTakeovers       sync.Map // map[SMContext.Ref]*pendingSMContextTakeover
	pendingTakeoverReports sync.Map // local SEID -> takeoverReportPeer

	cleanupRetries   sync.Map // map[*SMContext]bool
	snapshotRetries  sync.Map // map[*SMContext]time.Time
	activePFCPMu     sync.RWMutex
	activePFCPClient ActivePFCPClient
}

func NewProcessor(smf ProcessorSmf) (*Processor, error) {
	p := &Processor{
		ProcessorSmf: smf,
	}
	return p, nil
}

func (p *Processor) usesActiveSetLease() bool {
	if p.ProcessorSmf == nil || p.Config() == nil || p.Config().Configuration == nil {
		return false
	}
	config := p.Config().Configuration.PFCP
	return config != nil && config.ActiveSetLease
}

func (p *Processor) usesSharedN4VIP() bool {
	return p.takeoverSet != "" && p.usesActiveSetLease() &&
		p.Config().Configuration.PFCP.SharedN4VIPInterface != ""
}

func (p *Processor) canMutateSession() bool {
	role, ok := p.ProcessorSmf.(interface{ SMFSetActive() bool })
	return !ok || role.SMFSetActive()
}
