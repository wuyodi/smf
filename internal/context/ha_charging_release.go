package context

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
)

type ChargingReleaseTask struct {
	Pending *PendingChargingRequest
	Final   *PendingChargingRequest
}

// Entries are detached immutable requests; workers must never edit a published entry.
var chargingReleases = struct {
	sync.Mutex
	requests map[string]*ChargingReleaseTask
}{requests: map[string]*ChargingReleaseTask{}}

func validateChargingInvocation(ref string, request *PendingChargingRequest) error {
	if ref == "" || request == nil || request.Kind > CHARGING_RELEASE || request.Body == nil || request.Body.InvocationSequenceNumber < 0 || (request.Kind != CHARGING_INIT && request.DataRef == "") {
		return fmt.Errorf("invalid charging release outbox entry")
	}
	uri, err := url.Parse(request.URI)
	if err != nil || uri.Host == "" || (uri.Scheme != "http" && uri.Scheme != "https") || uri.User != nil || uri.Fragment != "" {
		return fmt.Errorf("invalid charging release outbox endpoint")
	}
	return nil
}

func validateChargingRelease(ref string, request *PendingChargingRequest) error {
	if request == nil || request.Kind != CHARGING_RELEASE {
		return fmt.Errorf("invalid charging termination")
	}
	return validateChargingInvocation(ref, request)
}

func cloneChargingRelease(request *PendingChargingRequest) (*PendingChargingRequest, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	var copy PendingChargingRequest
	if err = json.Unmarshal(data, &copy); err != nil {
		return nil, err
	}
	return &copy, nil
}

// The caller holds the Session lock through removal, so its HA activity commits
// Session deletion and the retained termination request in one checkpoint.
func retainChargingRelease(sm *SMContext) error {
	if smfHA == nil {
		return nil
	}
	sm.ChargingRequestMu.Lock()
	defer sm.ChargingRequestMu.Unlock()
	if len(sm.UrrReports) != 0 {
		return fmt.Errorf("queued usage still pending")
	}
	if sm.PendingCharging == nil {
		sm.chargingReleaseMu.Lock()
		completed := sm.chargingReleaseDone
		sm.chargingReleaseMu.Unlock()
		if sm.ChargingDataRef != "" && !completed {
			return fmt.Errorf("charging termination has not completed or been queued")
		}
		return nil
	}
	task := &ChargingReleaseTask{Pending: sm.PendingCharging, Final: sm.chargingReleaseNext}
	if err := validateChargingReleaseTask(sm.Ref, task); err != nil {
		return err
	}
	if sm.ChargingSequence != int64(sm.PendingCharging.Body.InvocationSequenceNumber)+1 || sm.ChargingDataRef != sm.PendingCharging.DataRef {
		return fmt.Errorf("charging release Session identity mismatch")
	}
	request, err := cloneChargingRelease(sm.PendingCharging)
	if err != nil {
		return err
	}
	task = &ChargingReleaseTask{Pending: request}
	if sm.chargingReleaseNext != nil {
		task.Final, err = cloneChargingRelease(sm.chargingReleaseNext)
		if err != nil {
			return err
		}
	}
	chargingReleases.Lock()
	defer chargingReleases.Unlock()
	if old := chargingReleases.requests[sm.Ref]; old != nil {
		a, _ := json.Marshal(old)
		b, _ := json.Marshal(task)
		if string(a) != string(b) {
			return fmt.Errorf("conflicting charging release outbox entry")
		}
	}
	chargingReleases.requests[sm.Ref] = task
	return nil
}

func snapshotChargingReleases() map[string]*ChargingReleaseTask {
	chargingReleases.Lock()
	defer chargingReleases.Unlock()
	copy := make(map[string]*ChargingReleaseTask, len(chargingReleases.requests))
	for ref, request := range chargingReleases.requests {
		copy[ref] = request
	}
	return copy
}

// Only the single lifecycle-owned retry worker consumes these detached copies.
func SMFHAChargingReleases() ([]*SMContext, error) {
	if smfHA == nil {
		return nil, nil
	}
	var tasks []*SMContext
	for ref, task := range snapshotChargingReleases() {
		if _, live := smContextPool.Load(ref); live {
			continue
		}
		copy, err := cloneChargingRelease(task.Pending)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, &SMContext{Ref: ref, PendingCharging: copy, ChargingDataRef: copy.DataRef, ChargingSequence: int64(copy.Body.InvocationSequenceNumber) + 1})
	}
	return tasks, nil
}

// The caller keeps its HA activity open through the successful retry and removal.
func SMFHACompleteChargingRelease(sm *SMContext) error {
	if sm == nil || sm.PendingCharging != nil {
		return fmt.Errorf("charging release is not complete")
	}
	chargingReleases.Lock()
	task := chargingReleases.requests[sm.Ref]
	chargingReleases.Unlock()
	if task == nil || int64(task.Pending.Body.InvocationSequenceNumber)+1 != sm.ChargingSequence || sm.ChargingDataRef == "" || (task.Pending.Kind != CHARGING_INIT && task.Pending.DataRef != sm.ChargingDataRef) {
		return fmt.Errorf("charging release outbox completion mismatch")
	}
	var next *ChargingReleaseTask
	if task.Final != nil {
		request, err := cloneChargingRelease(task.Final)
		if err != nil {
			return err
		}
		request.DataRef = sm.ChargingDataRef
		if _, err = SMFHAChargingPrepare(&SMContext{Ref: sm.Ref, PendingCharging: request}); err != nil {
			return err
		}
		next = &ChargingReleaseTask{Pending: request}
	}
	chargingReleases.Lock()
	defer chargingReleases.Unlock()
	if chargingReleases.requests[sm.Ref] != task {
		return fmt.Errorf("charging release outbox changed during completion")
	}
	if next == nil {
		delete(chargingReleases.requests, sm.Ref)
	} else {
		chargingReleases.requests[sm.Ref] = next
	}
	return nil
}

// Called under the Session lock immediately before removal; no mutable queued
// request is published until retainChargingRelease detaches the whole task.
func (sm *SMContext) SetChargingReleaseNext(request *PendingChargingRequest) error {
	sm.ChargingRequestMu.Lock()
	defer sm.ChargingRequestMu.Unlock()
	task := &ChargingReleaseTask{Pending: sm.PendingCharging, Final: request}
	if err := validateChargingReleaseTask(sm.Ref, task); err != nil {
		return err
	}
	if task.Pending.Kind == CHARGING_RELEASE || int64(request.Body.InvocationSequenceNumber) != sm.ChargingSequence {
		return fmt.Errorf("invalid final charging sequence")
	}
	copy, err := cloneChargingRelease(request)
	if err != nil {
		return err
	}
	sm.chargingReleaseNext = copy
	return nil
}

func validateChargingReleaseTask(ref string, task *ChargingReleaseTask) error {
	if task == nil || task.Pending == nil {
		return fmt.Errorf("missing charging release task")
	}
	request := task.Pending
	if request.Kind == CHARGING_RELEASE {
		if task.Final != nil {
			return fmt.Errorf("termination cannot have a subsequent request")
		}
		return validateChargingRelease(ref, request)
	}
	if request.Kind != CHARGING_INIT && request.Kind != CHARGING_UPDATE {
		return fmt.Errorf("invalid preceding charging invocation")
	}
	if err := validateChargingInvocation(ref, request); err != nil {
		return err
	}
	final := task.Final
	if final == nil || final.Body == nil || final.Kind != CHARGING_RELEASE || final.URI != request.URI || final.DataRef != request.DataRef || int64(final.Body.InvocationSequenceNumber) != int64(request.Body.InvocationSequenceNumber)+1 {
		return fmt.Errorf("invalid ordered final charging request")
	}
	return nil
}

func validateHAChargingReleases(cp *haCheckpoint) error {
	if cp.Version < 5 {
		if len(cp.ChargingReleases) != 0 {
			return fmt.Errorf("legacy checkpoint contains charging release outbox")
		}
		cp.ChargingReleases = map[string]*ChargingReleaseTask{}
	} else if cp.ChargingReleases == nil {
		return fmt.Errorf("missing charging release outbox")
	}
	for ref, task := range cp.ChargingReleases {
		if err := validateChargingReleaseTask(ref, task); err != nil {
			return err
		}
	}
	return nil
}
