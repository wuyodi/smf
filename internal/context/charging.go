package context

import (
	"fmt"
	"github.com/free5gc/openapi/models"
	"math"
)

func (smContext *SMContext) NextChargingSequence() (int32, error) {
	smContext.chargingReleaseMu.Lock()
	defer smContext.chargingReleaseMu.Unlock()
	if smContext.ChargingSequence < 0 || smContext.ChargingSequence > math.MaxInt32 {
		return 0, fmt.Errorf("CHF invocation sequence exhausted or invalid")
	}
	sequence := int32(smContext.ChargingSequence)
	smContext.ChargingSequence++
	return sequence, nil
}

type ChargingLevel uint8

// For a rating group that is pdu session charging level, all volume in a pdu session will be charged
// For a rating group that is flow charging level (or Rating group level (32.255)),
// only volume in a flow will be charged
const (
	PduSessionCharging ChargingLevel = iota
	FlowCharging
)

type RequestType uint8

// For each charging event, it will have a corresponding charging request type, see 32.255 Table 5.2.1.4.1
const (
	CHARGING_INIT RequestType = iota
	CHARGING_UPDATE
	CHARGING_RELEASE
)

type ChargingInfo struct {
	ChargingMethod         models.Chf_ConvCharging_QuotaManagementIndicator
	VolumeLimitExpiryTimer *Timer
	EventLimitExpiryTimer  *Timer
	ChargingLevel          ChargingLevel
	RatingGroup            int32
	UpfId                  string
}

// IsChargingRelatedUrr determines whether a URR is expected to have ChargingInfo.
func IsChargingRelatedUrr(urr *URR) bool {
	if urr == nil {
		return false
	}
	return !urr.MeasurementInformation.HasMNOP() && !urr.MeasurementInformation.HasMBQE()
}

// BeginChargingRelease elects exactly one caller to send the CHF termination
// request. Association-triggered release can race a later AMF/UE completion,
// but a charging session must be terminated only once.
func (smContext *SMContext) BeginChargingRelease() bool {
	smContext.chargingReleaseMu.Lock()
	defer smContext.chargingReleaseMu.Unlock()
	if smContext.chargingReleaseDone {
		return false
	}
	smContext.chargingReleaseDone = true
	return true
}

// PendingChargingRequest retains the exact invocation until a successful response.
// The caller holds ChargingRequestMu; HA snapshots run after all activities settle.
type PendingChargingRequest struct {
	Kind    RequestType
	URI     string
	DataRef string
	Body    *models.Chf_ConvCharging_ChargingDataRequest
}

func (smContext *SMContext) PendingChargingKind() (RequestType, bool) {
	smContext.ChargingRequestMu.Lock()
	defer smContext.ChargingRequestMu.Unlock()
	if smContext.PendingCharging == nil {
		return 0, false
	}
	return smContext.PendingCharging.Kind, true
}

func (smContext *SMContext) RetryChargingRelease() {
	smContext.chargingReleaseMu.Lock()
	defer smContext.chargingReleaseMu.Unlock()
	smContext.chargingReleaseDone = false
}
