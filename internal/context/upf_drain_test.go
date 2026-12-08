package context

import (
	stdcontext "context"
	"github.com/free5gc/openapi/models"
	"net"
	"testing"

	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
)

func TestUPFDrainCountsReservationsAndRules(t *testing.T) {
	dynamic := NewUEIPPool(&factory.UEIPPool{Cidr: "10.99.0.0/24"})
	fixed := NewUEIPPool(&factory.UEIPPool{Cidr: "10.99.0.128/25"})
	require.NoError(t, dynamic.Exclude(fixed))
	u := &UPF{SNssaiInfos: []*SnssaiUPFInfo{{DnnList: []*DnnUPFInfoItem{{UeIPPools: []*UeIPPool{dynamic}, StaticIPPools: []*UeIPPool{fixed}}}}}}
	u.SetDraining(true)
	n, drained := u.DrainStatus()
	require.Zero(t, n, "excluded static ranges are not sessions")
	require.True(t, drained)
	address := dynamic.Allocate(nil)
	static := fixed.Allocate(net.ParseIP("10.99.0.200"))
	require.NotNil(t, address)
	require.NotNil(t, static)
	n, drained = u.DrainStatus()
	require.Equal(t, int64(2), n)
	require.False(t, drained)
	dynamic.Release(address)
	dynamic.Release(address)
	fixed.Release(static)
	u.pdrPool.Store(uint16(1), &PDR{PDRID: 1})
	n, drained = u.DrainStatus()
	require.Zero(t, n)
	require.False(t, drained, "remaining rules prevent retirement even after IP release")
	u.pdrPool.Delete(uint16(1))
	_, drained = u.DrainStatus()
	require.True(t, drained)
	u.SetDraining(false)
	_, drained = u.DrainStatus()
	require.False(t, drained)
}

func TestRuntimeTopologyRoundTripKeepsANLinksAndSelectionFields(t *testing.T) {
	cfg := &factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{
		"AN":  {Type: "AN"},
		"one": {Type: "UPF", NodeID: "192.0.2.31", Addr: "192.0.2.31", SNssaiInfos: []*factory.SnssaiUpfInfoItem{}},
		"two": {Type: "UPF", NodeID: "192.0.2.32", Addr: "192.0.2.32"},
	}, Links: []*factory.UPLink{{A: "AN", B: "one"}, {A: "AN", B: "two"}}}
	upi, err := NewUserPlaneInformation(cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, n := range upi.UPFs {
			upfPool.Delete(n.UPF.UUID())
		}
	})
	saved := &factory.UserPlaneInformation{UPNodes: upi.UpNodesToConfiguration(), Links: upi.LinksToConfiguration()}
	require.Len(t, saved.Links, 2)
	require.Equal(t, "192.0.2.31", saved.UPNodes["one"].Addr)
	restored, err := NewUserPlaneInformation(saved)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, n := range restored.UPFs {
			upfPool.Delete(n.UPF.UUID())
		}
	})
	require.Len(t, restored.AccessNetwork["AN"].Links, 2)
}

func TestDrainingAdmissionAndPolicyUseSelectedPSA(t *testing.T) {
	old, oldULCL := GetSelf().UserPlaneInformation, GetSelf().ULCLSupport
	t.Cleanup(func() { GetSelf().UserPlaneInformation = old; GetSelf().ULCLSupport = oldULCL })
	nodes := map[string]*factory.UPNode{"AN": {Type: "AN"}}
	for _, v := range []struct{ name, ip, cidr string }{{"one", "192.0.2.51", "10.91.0.0/24"}, {"two", "192.0.2.52", "10.92.0.0/24"}} {
		nodes[v.name] = &factory.UPNode{Type: "UPF", NodeID: v.ip, SNssaiInfos: []*factory.SnssaiUpfInfoItem{{SNssai: &models.Snssai{Sst: 1}, DnnUpfInfoList: []*factory.DnnUpfInfoItem{{Dnn: "internet", Pools: []*factory.UEIPPool{{Cidr: v.cidr}}}}}}}
	}
	upi, err := NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: nodes, Links: []*factory.UPLink{{A: "AN", B: "one"}, {A: "AN", B: "two"}}})
	require.NoError(t, err)
	GetSelf().UserPlaneInformation, GetSelf().ULCLSupport = upi, false
	for _, n := range upi.UPFs {
		n.UPF.EstablishAssociation(stdcontext.Background())
	}
	t.Cleanup(func() {
		for _, n := range upi.UPFs {
			n.UPF.CancelAssociation()
			upfPool.Delete(n.UPF.UUID())
		}
	})
	selection := &UPFSelectionParams{Dnn: "internet", SNssai: &SNssai{Sst: 1}}
	upi.DefaultUserPlanePath[selection.String()] = UPPath{upi.UPFs["one"]}
	upi.UPFs["one"].UPF.SetDraining(true)
	chosen, address, _ := upi.SelectUPFAndAllocUEIP(selection)
	require.Same(t, upi.UPFs["two"], chosen)
	require.NotNil(t, address)
	session := &SMContext{SelectedUPF: chosen}
	path := session.policyUPPath(selection)
	require.Len(t, path, 1)
	require.Same(t, chosen, path[0], "cached default route for another PSA must not capture PCC rules")
	upi.ReleaseUEIP(chosen, address, false)
	upi.UPFs["two"].UPF.SetDraining(true)
	chosen, address, _ = upi.SelectUPFAndAllocUEIP(selection)
	require.Nil(t, chosen)
	require.Nil(t, address)
}

func TestDynamicallyAddedPoolMatchesRestoredPoolBoundaries(t *testing.T) {
	topology := &factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{"AN": {Type: "AN"}}}
	live, err := NewUserPlaneInformation(topology)
	require.NoError(t, err)
	addition := &factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{"new": {Type: "UPF", NodeID: "192.0.2.61", SNssaiInfos: []*factory.SnssaiUpfInfoItem{{SNssai: &models.Snssai{Sst: 1}, DnnUpfInfoList: []*factory.DnnUpfInfoItem{{Dnn: "internet", Pools: []*factory.UEIPPool{{Cidr: "10.98.0.0/24"}}}}}}}}}
	require.NoError(t, live.UpNodesFromConfiguration(addition))
	t.Cleanup(func() { upfPool.Delete(live.UPFs["new"].UPF.UUID()) })
	p := live.UPFs["new"].UPF.SNssaiInfos[0].DnnList[0].UeIPPools[0]
	address := p.Allocate(nil)
	require.Equal(t, "10.98.0.1", address.String())
	restored, err := NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: live.UpNodesToConfiguration()})
	require.NoError(t, err)
	t.Cleanup(func() { upfPool.Delete(restored.UPFs["new"].UPF.UUID()) })
	restoredPool := restored.UPFs["new"].UPF.SNssaiInfos[0].DnnList[0].UeIPPools[0]
	require.Equal(t, address, restoredPool.Allocate(address))
}
