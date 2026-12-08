package util

import (
	"github.com/free5gc/openapi/models"
	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/util/serviceuri"
)

func SearchNFServiceUri(profile *models.Nrf_NFDisc_NFProfile, name models.Nrf_NFMgmt_ServiceName,
	status models.Nrf_NFMgmt_NFServiceStatus,
) string {
	if status != models.Nrf_NFMgmt_NFServiceStatus_REGISTERED {
		return ""
	}
	// Preserve interoperability with older free5GC producers while resolving
	// current FQDN/IP endpoints and relative API prefixes.
	uri, err := serviceuri.ResolveNFServiceURI(profile, name, serviceuri.Options{AllowLegacyAbsoluteAPIPrefix: true})
	if err != nil {
		logger.ConsumerLog.Warnf("Resolve NF service %s: %v", name, err)
		return ""
	}
	return uri
}
