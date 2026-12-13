package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/free5gc/openapi"
	"github.com/free5gc/openapi/chf/ConvCharging"
	"github.com/free5gc/openapi/models"
	smf_context "github.com/free5gc/smf/internal/context"
	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/smf/internal/util"
	sbi_metrics "github.com/free5gc/util/metrics/sbi"
)

type nchfService struct {
	consumer *Consumer

	ConvergedChargingMu sync.RWMutex

	ConvergedChargingClients map[string]*ConvCharging.APIClient
}

func (s *nchfService) getConvergedChargingClient(uri string) *ConvCharging.APIClient {
	if uri == "" {
		return nil
	}
	s.ConvergedChargingMu.RLock()
	client, ok := s.ConvergedChargingClients[uri]
	if ok {
		s.ConvergedChargingMu.RUnlock()
		return client
	}

	configuration := ConvCharging.NewConfiguration()
	configuration.SetBasePath(uri)
	configuration.SetMetrics(sbi_metrics.SbiMetricHook)
	client = ConvCharging.NewAPIClient(configuration)

	s.ConvergedChargingMu.RUnlock()
	s.ConvergedChargingMu.Lock()
	defer s.ConvergedChargingMu.Unlock()
	s.ConvergedChargingClients[uri] = client
	return client
}

func (s *nchfService) buildConvergedChargingRequest(smContext *smf_context.SMContext,
	multipleUnitUsage []models.Chf_ConvCharging_MultipleUnitUsage,
) *models.Chf_ConvCharging_ChargingDataRequest {
	var triggers []models.Chf_ConvCharging_Trigger

	smfContext := s.consumer.Context()
	date := time.Now()

	for _, unitUsage := range multipleUnitUsage {
		for _, usedUnit := range unitUsage.UsedUnitContainer {
			triggers = append(triggers, usedUnit.Triggers...)
		}
	}

	req := &models.Chf_ConvCharging_ChargingDataRequest{
		ChargingId:           smContext.ChargingID,
		SubscriberIdentifier: smContext.Supi,
		NfConsumerIdentification: &models.Chf_ConvCharging_NFIdentification{
			NodeFunctionality: models.Chf_ConvCharging_NodeFunctionality_SMF,
			NFName:            smfContext.NfInstanceID,
			// not sure if NFIPv4Address is RegisterIPv4 or BindingIPv4
			NFIPv4Address: smfContext.RegisterIPv4,
		},
		InvocationTimeStamp: &date,
		Triggers:            triggers,
		PDUSessionChargingInformation: &models.Chf_ConvCharging_PDUSessionChargingInformation{
			ChargingId: smContext.ChargingID,
			UserInformation: &models.Chf_ConvCharging_UserInformation{
				ServedGPSI: smContext.Gpsi,
				ServedPEI:  smContext.Pei,
			},
			PduSessionInformation: &models.Chf_ConvCharging_PDUSessionInformation{
				PduSessionID: smContext.PDUSessionID,
				NetworkSlicingInfo: &models.Chf_ConvCharging_NetworkSlicingInfo{
					SNSSAI: smContext.SNssai,
				},

				PduType: smf_context.PDUSessionTypeToModels(smContext.SelectedPDUSessionType),
				ServingNetworkFunctionID: &models.Chf_ConvCharging_ServingNetworkFunctionID{
					ServingNetworkFunctionInformation: &models.Chf_ConvCharging_NFIdentification{
						NodeFunctionality: models.Chf_ConvCharging_NodeFunctionality_AMF,
					},
				},
				DnnId: smContext.Dnn,
			},
		},
		NotifyUri: fmt.Sprintf("%s://%s:%d/nsmf-callback/v1/notify_%s",
			smfContext.URIScheme,
			smfContext.RegisterIPv4,
			smfContext.SBIPort,
			smContext.Ref,
		),
		MultipleUnitUsage: multipleUnitUsage,
	}

	return req
}

// Prepare the next invocation without changing or sending the unresolved one.
func (s *nchfService) BuildFinalChargingRequest(sm *smf_context.SMContext, usage []models.Chf_ConvCharging_MultipleUnitUsage) (*smf_context.PendingChargingRequest, error) {
	sm.ChargingRequestMu.Lock()
	defer sm.ChargingRequestMu.Unlock()
	pending := sm.PendingCharging
	if pending == nil || pending.Kind == smf_context.CHARGING_RELEASE || pending.Body == nil || sm.ChargingSequence != int64(pending.Body.InvocationSequenceNumber)+1 || sm.ChargingSequence > math.MaxInt32 {
		return nil, fmt.Errorf("cannot queue final charging invocation")
	}
	body := s.buildConvergedChargingRequest(sm, usage)
	body.InvocationSequenceNumber = int32(sm.ChargingSequence)
	return &smf_context.PendingChargingRequest{Kind: smf_context.CHARGING_RELEASE, URI: pending.URI, DataRef: pending.DataRef, Body: body}, nil
}

func (s *nchfService) SendConvergedChargingRequest(
	smContext *smf_context.SMContext,
	requestType smf_context.RequestType,
	multipleUnitUsage []models.Chf_ConvCharging_MultipleUnitUsage,
) (
	*models.Chf_ConvCharging_ChargingDataResponse, *models.ProblemDetails, error,
) {
	return s.sendConvergedChargingRequest(smContext, requestType, multipleUnitUsage, false)
}

func (s *nchfService) RetryPendingChargingRequest(smContext *smf_context.SMContext) (*models.Chf_ConvCharging_ChargingDataResponse, *models.ProblemDetails, error) {
	return s.sendConvergedChargingRequest(smContext, 0, nil, true)
}

func (s *nchfService) sendConvergedChargingRequest(smContext *smf_context.SMContext, requestType smf_context.RequestType, multipleUnitUsage []models.Chf_ConvCharging_MultipleUnitUsage, retryOnly bool) (*models.Chf_ConvCharging_ChargingDataResponse, *models.ProblemDetails, error) {
	logger.ChargingLog.Info("Handle SendConvergedChargingRequest")
	end := smf_context.SMFHAActivity()
	defer end()
	smContext.ChargingRequestMu.Lock()
	defer smContext.ChargingRequestMu.Unlock()
	return s.sendLocked(smContext, requestType, multipleUnitUsage, retryOnly, false)
}

func (s *nchfService) newInvocation(smContext *smf_context.SMContext, requestType smf_context.RequestType, multipleUnitUsage []models.Chf_ConvCharging_MultipleUnitUsage, uri string) (*smf_context.PendingChargingRequest, error) {
	sequence, err := smContext.NextChargingSequence()
	if err != nil {
		return nil, err
	}
	req := s.buildConvergedChargingRequest(smContext, multipleUnitUsage)
	req.InvocationSequenceNumber = sequence
	// Detach caller-owned slices so later reports cannot mutate the replay body.
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var saved models.Chf_ConvCharging_ChargingDataRequest
	if err = json.Unmarshal(data, &saved); err != nil {
		return nil, err
	}
	return &smf_context.PendingChargingRequest{Kind: requestType, URI: uri, DataRef: smContext.ChargingDataRef, Body: &saved}, nil
}

// Both calls require the session and charging locks held by UsageTransaction.
func (s *nchfService) PrepareUsage(sm *smf_context.SMContext, usage []models.Chf_ConvCharging_MultipleUnitUsage) error {
	uri := util.SearchNFServiceUri(&sm.SelectedCHFProfile, models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, models.Nrf_NFMgmt_NFServiceStatus_REGISTERED)
	if uri == "" || sm.PendingCharging != nil {
		return fmt.Errorf("cannot stage charging update")
	}
	p, err := s.newInvocation(sm, smf_context.CHARGING_UPDATE, usage, uri)
	if err == nil {
		sm.PendingCharging = p
	}
	return err
}

func (s *nchfService) SendPreparedUsage(sm *smf_context.SMContext) (*models.Chf_ConvCharging_ChargingDataResponse, *models.ProblemDetails, error) {
	if sm.PendingCharging == nil || sm.PendingCharging.Kind != smf_context.CHARGING_UPDATE {
		return nil, nil, fmt.Errorf("missing charging update")
	}
	return s.sendLocked(sm, smf_context.CHARGING_UPDATE, nil, true, true)
}

func (s *nchfService) sendLocked(smContext *smf_context.SMContext, requestType smf_context.RequestType, multipleUnitUsage []models.Chf_ConvCharging_MultipleUnitUsage, retryOnly, preserve bool) (*models.Chf_ConvCharging_ChargingDataResponse, *models.ProblemDetails, error) {
	if requestType > smf_context.CHARGING_RELEASE {
		return nil, nil, fmt.Errorf("invalid charging request type")
	}
	pending := smContext.PendingCharging
	if retryOnly {
		if pending == nil {
			return nil, nil, nil
		}
		requestType = pending.Kind
	}
	if pending != nil && pending.Body == nil {
		return nil, nil, fmt.Errorf("invalid pending CHF request")
	}
	if pending != nil && (pending.Kind != requestType || multipleUnitUsage != nil) {
		return nil, nil, fmt.Errorf("previous CHF invocation is unresolved; retry it before new usage")
	}

	ctx, pd, err := smf_context.GetSelf().
		GetTokenCtx(models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, models.Nrf_NFMgmt_NFType_CHF)
	if err != nil {
		return nil, pd, err
	}

	uri := ""
	if pending != nil {
		uri = pending.URI
	} else {
		uri = util.SearchNFServiceUri(&smContext.SelectedCHFProfile, models.Nrf_NFMgmt_ServiceName_NCHF_CONVERGEDCHARGING, models.Nrf_NFMgmt_NFServiceStatus_REGISTERED)
	}
	client := s.getConvergedChargingClient(uri)
	if client == nil {
		return nil, openapi.ProblemDetailsDataNotFound("no CHF found"), fmt.Errorf("no CONVERGEDCHARGING-CHF found")
	}
	if pending == nil {
		pending, err = s.newInvocation(smContext, requestType, multipleUnitUsage, uri)
		if err != nil {
			return nil, nil, err
		}
		smContext.PendingCharging = pending
	}
	outcome, err := smf_context.SMFHAChargingPrepare(smContext)
	if err != nil {
		return nil, nil, fmt.Errorf("persist CHF intent: %w", err)
	}
	if outcome != nil {
		if !preserve {
			smContext.ChargingDataRef = outcome.DataRef
			smContext.PendingCharging = nil
		}
		return outcome.Response, nil, nil
	}
	req := pending.Body
	accepted := false
	defer func() {
		if accepted && !preserve {
			smContext.PendingCharging = nil
		}
	}()

	// select the appropriate converged charging service based on trigger type
	switch requestType {
	case smf_context.CHARGING_INIT:
		postChargingDataRequest := &ConvCharging.ChargingdataPostRequest{
			RequestBody: req,
		}
		rspPost, localErr := retryChargingTransport(ctx, func() (*ConvCharging.ChargingdataPostResponse, error) {
			return client.DefaultApi.ChargingdataPost(ctx, postChargingDataRequest)
		})

		switch err := localErr.(type) {
		case openapi.GenericOpenAPIError:
			switch errModel := err.Model().(type) {
			case ConvCharging.ChargingdataPostError:
				return nil, errModel.ProblemDetails, nil
			case error:
				return nil, openapi.ProblemDetailsSystemFailure(errModel.Error()), nil
			default:
				return nil, nil, openapi.ReportError("openapi error")
			}
		case error:
			return nil, openapi.ProblemDetailsSystemFailure(err.Error()), nil
		case nil:
			chargingDataRef := strings.Split(rspPost.Location, "/")
			ref := chargingDataRef[len(chargingDataRef)-1]
			if err := smf_context.SMFHAChargingAccept(smContext, ref, rspPost.Chf_ConvCharging_ChargingDataResponse); err != nil {
				return nil, nil, err
			}
			accepted = true
			smContext.ChargingDataRef = ref
			return rspPost.Chf_ConvCharging_ChargingDataResponse, nil, nil
		default:
			return nil, nil, openapi.ReportError("server no response")
		}
	case smf_context.CHARGING_UPDATE:
		updateChargingDataRequest := &ConvCharging.ChargingdataChargingDataRefUpdatePostRequest{
			ChargingDataRef: &pending.DataRef,
			RequestBody:     req,
		}
		rspUpdate, localErr := retryChargingTransport(ctx, func() (*ConvCharging.ChargingdataChargingDataRefUpdatePostResponse, error) {
			return client.DefaultApi.ChargingdataChargingDataRefUpdatePost(ctx, updateChargingDataRequest)
		})

		switch err := localErr.(type) {
		case openapi.GenericOpenAPIError:
			switch errModel := err.Model().(type) {
			case ConvCharging.ChargingdataChargingDataRefUpdatePostError:
				return nil, errModel.ProblemDetails, nil
			case error:
				return nil, openapi.ProblemDetailsSystemFailure(errModel.Error()), nil
			default:
				return nil, nil, openapi.ReportError("openapi error")
			}
		case error:
			return nil, openapi.ProblemDetailsSystemFailure(err.Error()), nil
		case nil:
			if err := smf_context.SMFHAChargingAccept(smContext, pending.DataRef, rspUpdate.Chf_ConvCharging_ChargingDataResponse); err != nil {
				return nil, nil, err
			}
			accepted = true
			return rspUpdate.Chf_ConvCharging_ChargingDataResponse, nil, nil
		default:
			return nil, nil, openapi.ReportError("server no response")
		}
	case smf_context.CHARGING_RELEASE:
		releaseChargingDataRequest := &ConvCharging.ChargingdataChargingDataRefReleasePostRequest{
			ChargingDataRef: &pending.DataRef,
			RequestBody:     req,
		}
		_, localErr := retryChargingTransport(ctx, func() (*ConvCharging.ChargingdataChargingDataRefReleasePostResponse, error) {
			return client.DefaultApi.ChargingdataChargingDataRefReleasePost(ctx, releaseChargingDataRequest)
		})

		switch err := localErr.(type) {
		case openapi.GenericOpenAPIError:
			switch errModel := err.Model().(type) {
			case ConvCharging.ChargingdataChargingDataRefReleasePostError:
				return nil, errModel.ProblemDetails, nil
			case error:
				return nil, openapi.ProblemDetailsSystemFailure(errModel.Error()), nil
			default:
				return nil, nil, openapi.ReportError("openapi error")
			}
		case error:
			return nil, openapi.ProblemDetailsSystemFailure(err.Error()), nil
		case nil:
			if err := smf_context.SMFHAChargingAccept(smContext, pending.DataRef, nil); err != nil {
				return nil, nil, err
			}
			accepted = true
			return nil, nil, nil
		default:
			return nil, nil, openapi.ReportError("server no response")
		}
	default:
		return nil, nil, openapi.ReportError("invalid request type")
	}
}

// Retry one transport failure with the same invocation, timestamp and body.
// shortcut: crash replay still needs startup journal reconciliation and durable CHF dedup state.
func retryChargingTransport[T any](ctx context.Context, send func() (T, error)) (T, error) {
	result, err := send()
	var networkError net.Error
	if err == nil || ctx.Err() != nil || !errors.As(err, &networkError) {
		return result, err
	}
	return send()
}
