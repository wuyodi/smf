package service

import (
	"net"
	"time"

	"github.com/free5gc/smf/internal/logger"
)

const n4VIPCheckInterval = 250 * time.Millisecond

func hasN4VIP(interfaceName, address string) bool {
	n4, err := net.InterfaceByName(interfaceName)
	if err != nil {
		return false
	}
	addrs, err := n4.Addrs()
	if err != nil {
		return false
	}
	target := net.ParseIP(address)
	for _, addr := range addrs {
		if ip, ok := addr.(*net.IPNet); ok && ip.IP.Equal(target) {
			return true
		}
	}
	return false
}

func (a *SmfApp) monitorN4VIP(interfaceName, address string) {
	ticker := time.NewTicker(n4VIPCheckInterval)
	defer ticker.Stop()
	for {
		if !hasN4VIP(interfaceName, address) {
			logger.MainLog.Warnf("N4 VIP %s was withdrawn from %s", address, interfaceName)
			a.cancel()
			return
		}
		select {
		case <-a.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
