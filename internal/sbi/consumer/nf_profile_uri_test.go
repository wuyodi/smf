package consumer

import (
	"encoding/json"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/util/serviceuri"
	"testing"
)

func TestAdvertisedSMFServiceResolvesWithoutLegacyMode(t *testing.T) {
	for _, tc := range []struct{ host, want string }{
		{"127.0.0.2", "http://127.0.0.2:8000"},
		{"smf.example.test", "http://smf.example.test:8000"},
		{"2001:db8::2", "http://[2001:db8::2]:8000"},
	} {
		t.Run(tc.host, func(t *testing.T) {
			cfg := newTestSmfConfig()
			cfg.Configuration.Sbi.RegisterIPv4 = tc.host
			cfg.Configuration.ServiceNameList = []string{string(models.Nrf_NFMgmt_ServiceName_NSMF_PDUSESSION)}
			consumer := newTestConsumer(t, cfg)
			profile, err := consumer.buildNfProfile(smf_context.GetSelf())
			if err != nil {
				t.Fatal(err)
			}
			wire, err := json.Marshal(profile)
			if err != nil {
				t.Fatal(err)
			}
			var discovered models.Nrf_NFDisc_NFProfile
			if err = json.Unmarshal(wire, &discovered); err != nil {
				t.Fatal(err)
			}
			uri, err := serviceuri.ResolveNFServiceURI(&discovered, models.Nrf_NFMgmt_ServiceName_NSMF_PDUSESSION, serviceuri.Options{})
			if err != nil || uri != tc.want {
				t.Fatalf("uri=%q err=%v want=%q", uri, err, tc.want)
			}
			if discovered.NfServices[0].ApiPrefix != "" {
				t.Fatal("producer advertised absolute apiPrefix")
			}
		})
	}
}
