package context

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestHALocalShutdownAllowsSettledActivityToCommit(t *testing.T) {
	sm, topology := haSessionFixture(t)
	self := GetSelf()
	oldHA, oldConfig := smfHA, factory.SmfConfig
	oldTopology, oldUEs, oldULCL := self.UserPlaneInformation, self.Ues, self.ULCLSupport
	t.Cleanup(func() {
		smfHA, factory.SmfConfig = oldHA, oldConfig
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = oldTopology, oldUEs, oldULCL
	})
	self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
	factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
	smfHA = &haStore{dir: t.TempDir(), recovery: time.Now()}
	smContextPool.Store(sm.Ref, sm)
	t.Cleanup(func() { smContextPool.Delete(sm.Ref) })
	upf := sm.SelectedUPF.UPF
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	epoch := time.Unix(1234, 0)
	upf.SetRecoveryTimeStamp(epoch)
	upf.EstablishAssociation(parent)
	t.Cleanup(upf.CancelAssociation)
	finish := SMFHAActivity()
	cancel()
	<-upf.AssociationDone()
	upf.LocalAssociationShutdown()
	require.Never(t, func() bool { return upf.AssociationState() != AssociationEstablished }, 100*time.Millisecond, time.Millisecond, "local shutdown is not evidence that the live UPF lost its association")
	require.Equal(t, epoch, upf.RecoveryTimeStamp())
	finish()
	require.NoError(t, SMFHARequireCleanCheckpoint())
	require.FileExists(t, filepath.Join(smfHA.dir, "checkpoint.json"))
	_, err := os.Stat(filepath.Join(smfHA.dir, "dirty"))
	require.True(t, os.IsNotExist(err))
	// An explicit peer invalidation must still prevent a clean commit.
	finish = SMFHAActivity()
	upf.CancelAssociation()
	upf.LocalAssociationShutdown()
	finish()
	require.Error(t, SMFHARequireCleanCheckpoint())
	require.True(t, upf.RecoveryTimeStamp().IsZero())
}

func TestNonHALocalShutdownStillClearsAssociation(t *testing.T) {
	oldHA := smfHA
	smfHA = nil
	t.Cleanup(func() { smfHA = oldHA })
	sm, _ := haSessionFixture(t)
	upf := sm.SelectedUPF.UPF
	upf.SetRecoveryTimeStamp(time.Unix(1234, 0))
	upf.EstablishAssociation(context.Background())
	upf.LocalAssociationShutdown()
	require.Equal(t, AssociationDown, upf.AssociationState())
	require.True(t, upf.RecoveryTimeStamp().IsZero())
	select {
	case <-upf.AssociationDone():
	default:
		t.Fatal("association context was not canceled")
	}
}
