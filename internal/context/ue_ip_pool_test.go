package context_test

import (
	"fmt"
	"math/rand"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/pkg/factory"
)

func TestUeIPPool(t *testing.T) {
	ueIPPool := context.NewUEIPPool(&factory.UEIPPool{
		Cidr: "10.10.0.0/24",
	})

	require.NotNil(t, ueIPPool)

	var allocIP net.IP

	// make allowed ip pools
	var ipPoolList []net.IP
	for i := 0; i <= 255; i += 1 {
		ipStr := fmt.Sprintf("10.10.0.%d", i)
		ipPoolList = append(ipPoolList, net.ParseIP(ipStr).To4())
	}

	// allocate
	for i := 0; i < 256; i += 1 {
		allocIP = ueIPPool.Allocate(nil)
		require.Contains(t, ipPoolList, allocIP)
	}

	// ip pool is empty
	allocIP = ueIPPool.Allocate(nil)
	require.Nil(t, allocIP)

	// release IP
	for _, i := range rand.Perm(256) {
		ueIPPool.Release(ipPoolList[i])
	}

	// allocate specify ip
	for _, ip := range ipPoolList {
		allocIP = ueIPPool.Allocate(ip)
		require.Equal(t, ip, allocIP)
	}
}

func TestUeIPPool_ExcludeRange(t *testing.T) {
	ueIPPool := context.NewUEIPPool(&factory.UEIPPool{
		Cidr: "10.10.0.0/24",
	})

	require.Equal(t, 0x0a0a0000, ueIPPool.Pool().Min())
	require.Equal(t, 0x0a0a00FF, ueIPPool.Pool().Max())
	require.Equal(t, 256, ueIPPool.Pool().Remain())

	excludeUeIPPool := context.NewUEIPPool(&factory.UEIPPool{
		Cidr: "10.10.0.0/28",
	})

	require.Equal(t, 0x0a0a0000, excludeUeIPPool.Pool().Min())
	require.Equal(t, 0x0a0a000F, excludeUeIPPool.Pool().Max())

	require.Equal(t, 16, excludeUeIPPool.Pool().Remain())

	err := ueIPPool.Exclude(excludeUeIPPool)
	require.NoError(t, err)
	require.Equal(t, 240, ueIPPool.Pool().Remain())

	for i := 16; i <= 255; i++ {
		allocate := ueIPPool.Allocate(nil)
		require.Equal(t, net.ParseIP(fmt.Sprintf("10.10.0.%d", i)).To4(), allocate)

		ueIPPool.Release(allocate)
	}
}

func TestRestoredIPv4ReservationAndRelease(t *testing.T) {
	for _, requested := range []net.IP{net.ParseIP("10.60.0.1"), net.ParseIP("10.60.0.1").To4(), net.ParseIP("::ffff:10.60.0.1")} {
		p := context.NewUEIPPool(&factory.UEIPPool{Cidr: "10.60.0.0/30"})
		require.Equal(t, net.IP{10, 60, 0, 1}, p.Allocate(requested))
		require.Nil(t, p.Allocate(net.ParseIP("10.60.0.1")), "another session cannot reserve the restored IP")
		for i := 0; i < 3; i++ {
			require.NotEqual(t, net.IP{10, 60, 0, 1}, p.Allocate(nil))
		}
		require.Nil(t, p.Allocate(nil))
		p.Release(net.ParseIP("10.60.0.1"))
		require.Equal(t, net.IP{10, 60, 0, 1}, p.Allocate(nil), "release must return the same restored IP")
	}
}

func TestUEPoolRejectsInvalidAddressesWithoutChangingOwnership(t *testing.T) {
	p := context.NewUEIPPool(&factory.UEIPPool{Cidr: "0.0.0.0/30"})
	require.Equal(t, net.IP{0, 0, 0, 0}, p.Allocate(nil))
	for _, invalid := range []net.IP{{}, {1}, {1, 2, 3}, net.ParseIP("2001:db8::1"), net.ParseIP("10.60.0.1")} {
		require.Nil(t, p.Allocate(invalid))
		require.NotPanics(t, func() { p.Release(invalid) })
		require.Equal(t, 3, p.Pool().Remain())
	}
	require.NotPanics(t, func() { p.Release(nil) })
	require.Nil(t, p.Allocate(net.IPv4zero), "invalid release must not free another session's 0.0.0.0")
	require.Equal(t, 3, p.Pool().Remain())
	require.Nil(t, context.NewUEIPPool(&factory.UEIPPool{Cidr: "2001:db8::/64"}))
}
