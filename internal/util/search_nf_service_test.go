package util

import (
	"github.com/free5gc/openapi/models"
	"testing"
)

func TestSearchNFServiceUri(t *testing.T) {
	name := models.Nrf_NFMgmt_ServiceName_NSMF_PDUSESSION
	registered := models.Nrf_NFMgmt_NFServiceStatus_REGISTERED
	for _, tc := range []struct {
		name, prefix, host, want string
		suspended, asMap         bool
	}{
		{"endpoint", "", "10.203.0.2", "http://10.203.0.2:8000", false, false},
		{"relative-prefix", "/proxy", "10.203.0.2", "http://10.203.0.2:8000/proxy", false, false},
		{"legacy", "http://127.0.0.1:9000", "", "http://127.0.0.1:9000", false, false},
		{"map", "", "10.203.0.2", "http://10.203.0.2:8000", false, true},
		{"suspended", "", "10.203.0.2", "", true, false},
		{"missing-address", "", "", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := models.Nrf_NFDisc_NFService{ServiceName: name, Scheme: models.UriScheme_HTTP,
				NfServiceStatus: registered, ApiPrefix: tc.prefix}
			if tc.host != "" {
				service.IpEndPoints = []models.Nrf_NFMgmt_IpEndPoint{{Ipv4Address: tc.host, Port: 8000}}
			}
			if tc.suspended {
				service.NfServiceStatus = models.Nrf_NFMgmt_NFServiceStatus_SUSPENDED
			}
			profile := &models.Nrf_NFDisc_NFProfile{NfServices: []models.Nrf_NFDisc_NFService{service}}
			if tc.asMap {
				profile.NfServices = nil
				profile.NfServiceList = map[string]models.Nrf_NFDisc_NFService{"smf": service}
			}
			if got := SearchNFServiceUri(profile, name, registered); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
	if got := SearchNFServiceUri(nil, name, registered); got != "" {
		t.Fatalf("nil profile: %q", got)
	}
}
