package utils

import (
	"context"
	"fmt"
	"sync"
	"time"

	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/smf/internal/pfcp"
	"github.com/free5gc/smf/pkg/service"
)

func InitPFCPFunc(pCtx context.Context, sequences *pfcp.SeqAllocator) (func(app *service.SmfApp) error, func()) {
	smfContext := smf_context.GetSelf()
	var server *pfcp.PfcpServer
	var serverWG sync.WaitGroup
	var lifecycleMu sync.Mutex

	pfcpStart := func(app *service.SmfApp) error {
		lifecycleMu.Lock()
		defer lifecycleMu.Unlock()
		if server != nil {
			return fmt.Errorf("PFCP server is already started")
		}

		// PfcpServer is now the sole production owner of UDP 8805 and every
		// Tx/Rx transaction. The shared context controls per-UPF active loops.
		_, haEnabled := smf_context.SMFHARecoveryTime()
		var startupComplete func() error
		smfContext.PfcpContext, smfContext.PfcpCancelFunc, startupComplete = pfcpLifetime(pCtx, haEnabled)
		newServer := pfcp.NewPfcpServer(app, smfContext.ListenIP().String())
		if recovery, enabled := smf_context.SMFHARecoveryTime(); enabled {
			if err := newServer.SetRecoveryTime(recovery); err != nil {
				smfContext.PfcpCancelFunc()
				return err
			}
		}
		if sequences != nil {
			if err := newServer.SetSequenceAllocator(sequences); err != nil {
				smfContext.PfcpCancelFunc()
				return err
			}
		}
		if !smf_context.SMFHAHasRestoredSessions() {
			newServer.SetAssociationStateManager(app.Processor())
			newServer.SetSessionReportHandler(app.Processor())
		}
		if err := newServer.Run(&serverWG); err != nil {
			smfContext.PfcpCancelFunc()
			return err
		}

		server = newServer
		app.Processor().SetActivePFCPClient(newServer)
		if err := app.Processor().ResumeSMFHAAssociations(smfContext.PfcpContext, func() { newServer.SetSessionReportHandler(app.Processor()) }); err != nil {
			smfContext.PfcpCancelFunc()
			newServer.Stop()
			serverWG.Wait()
			server = nil
			return err
		}
		newServer.SetAssociationStateManager(app.Processor())
		newServer.SetSessionReportHandler(app.Processor())

		if err := startupComplete(); err != nil {
			smfContext.PfcpCancelFunc()
			newServer.Stop()
			serverWG.Wait()
			server = nil
			return err
		}

		if haEnabled {
			serverWG.Add(1)
			go func() { defer serverWG.Done(); app.Processor().RunChargingReleaseRetries(smfContext.PfcpContext) }()
		}
		for _, upNode := range smfContext.UserPlaneInformation.UPFs {
			go app.Processor().ToBeAssociatedWithUPF(smfContext.PfcpContext, upNode.UPF)
		}
		return nil
	}

	pfcpStop := func() {
		lifecycleMu.Lock()
		defer lifecycleMu.Unlock()
		if server != nil {
			if _, haEnabled := smf_context.SMFHARecoveryTime(); haEnabled {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if err := server.Drain(ctx); err != nil {
					logger.MainLog.Errorf("SMF HA PFCP drain incomplete: %v", err)
				}
				cancel()
			}
		}
		if smfContext.PfcpCancelFunc != nil {
			smfContext.PfcpCancelFunc()
		}
		if server == nil {
			return
		}
		server.Stop()
		serverWG.Wait()
		server = nil
	}

	return pfcpStart, pfcpStop
}

// Startup still follows parent cancellation. After HA startup commits, the
// shutdown path owns cancellation so active PFCP handlers can drain first.
func pfcpLifetime(parent context.Context, ha bool) (context.Context, context.CancelFunc, func() error) {
	if !ha {
		ctx, cancel := context.WithCancel(parent)
		return ctx, cancel, func() error { return parent.Err() }
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	stopWatch := context.AfterFunc(parent, cancel)
	cleanup := func() { stopWatch(); cancel() }
	ready := func() error {
		stopped := stopWatch()
		if err := parent.Err(); err != nil {
			cancel()
			return err
		}
		if !stopped {
			cancel()
			return fmt.Errorf("PFCP startup cancellation already started")
		}
		return nil
	}
	return ctx, cleanup, ready
}
