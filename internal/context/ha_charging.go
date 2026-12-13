package context

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/free5gc/openapi/models"
)

// Retained until a durable checkpoint covers the result and its local application.
type ChargingOutcome struct {
	DataRef  string
	Response *models.Chf_ConvCharging_ChargingDataResponse
}

type chargingJournal struct {
	Version         int
	SessionRef      string
	Request         *PendingChargingRequest
	Outcome         *ChargingOutcome
	UsageCheckpoint string `json:",omitempty"`
}

// The caller holds ChargingRequestMu and an HA activity throughout the request.
func SMFHAChargingPrepare(sm *SMContext) (*ChargingOutcome, error) {
	if smfHA == nil {
		return nil, nil
	}
	smfHA.mu.Lock()
	defer smfHA.mu.Unlock()
	dir, name, err := smfHA.chargingJournalPath(sm)
	if err != nil {
		return nil, err
	}
	record, err := readChargingJournal(dir, name)
	if err == nil {
		if err = matchingChargingIntent(record, sm); err != nil {
			return nil, err
		}
		return record.Outcome, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	record = &chargingJournal{Version: 1, SessionRef: sm.Ref, Request: sm.PendingCharging}
	return nil, writeChargingJournal(dir, name, record)
}

func SMFHAChargingAccept(sm *SMContext, dataRef string, response *models.Chf_ConvCharging_ChargingDataResponse) error {
	if smfHA == nil {
		return nil
	}
	smfHA.mu.Lock()
	defer smfHA.mu.Unlock()
	dir, name, err := smfHA.chargingJournalPath(sm)
	if err != nil {
		return err
	}
	record, err := readChargingJournal(dir, name)
	if err != nil {
		return err
	}
	if err = matchingChargingIntent(record, sm); err != nil {
		return err
	}
	outcome := &ChargingOutcome{DataRef: dataRef, Response: response}
	if record.Outcome != nil {
		old, _ := json.Marshal(record.Outcome)
		next, err := json.Marshal(outcome)
		if err != nil {
			return err
		}
		if !bytes.Equal(old, next) {
			return fmt.Errorf("CHF outcome conflicts with durable result")
		}
		return nil
	}
	record.Outcome = outcome
	return writeChargingJournal(dir, name, record)
}

func (s *haStore) chargingJournalPath(sm *SMContext) (string, string, error) {
	if sm == nil || sm.Ref == "" || sm.PendingCharging == nil || sm.PendingCharging.Body == nil ||
		sm.PendingCharging.Kind > CHARGING_RELEASE || sm.PendingCharging.Body.InvocationSequenceNumber < 0 {
		return "", "", fmt.Errorf("invalid charging journal intent")
	}
	dir := filepath.Join(s.dir, "charging")
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", "", err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return "", "", err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		return "", "", fmt.Errorf("charging journal must be a private directory")
	}
	if err = haSyncDirectory(s.dir); err != nil {
		return "", "", err
	}
	key := fmt.Sprintf("%s\x00%d", sm.Ref, sm.PendingCharging.Body.InvocationSequenceNumber)
	return dir, fmt.Sprintf("%x.json", sha256.Sum256([]byte(key))), nil
}

func matchingChargingIntent(record *chargingJournal, sm *SMContext) error {
	old, err := json.Marshal(record.Request)
	if err != nil {
		return err
	}
	next, err := json.Marshal(sm.PendingCharging)
	if err != nil {
		return err
	}
	if record.Version != 1 || record.SessionRef != sm.Ref || !bytes.Equal(old, next) {
		return fmt.Errorf("CHF invocation conflicts with durable intent")
	}
	return nil
}

func readChargingJournal(dir, name string) (*chargingJournal, error) {
	path := filepath.Join(dir, name)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return nil, fmt.Errorf("charging journal record must be a private regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var envelope haEnvelope
	if err = json.Unmarshal(data, &envelope); err != nil {
		return nil, err
	}
	if envelope.SHA256 != fmt.Sprintf("%x", sha256.Sum256(envelope.Payload)) {
		return nil, fmt.Errorf("charging journal checksum mismatch")
	}
	var record chargingJournal
	if err = json.Unmarshal(envelope.Payload, &record); err != nil {
		return nil, err
	}
	return &record, nil
}

func writeChargingJournal(dir, name string, record *chargingJournal) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	data, err := json.Marshal(haEnvelope{Payload: payload, SHA256: fmt.Sprintf("%x", sha256.Sum256(payload))})
	if err != nil {
		return err
	}
	return haWrite(dir, name, data)
}

// Validate against the checkpoint before publishing any restored Session.
// An unresolved orphan needs outbox recovery, not silent deletion or a new sequence.
func (s *haStore) validateChargingJournal(payload []byte) error {
	return s.inspectChargingJournal(payload, nil)
}

// Collect candidates only; the caller must commit this checkpoint before removal.
func (s *haStore) inspectChargingJournal(payload []byte, completed *[]string) error {
	var cp haCheckpoint
	if err := json.Unmarshal(payload, &cp); err != nil {
		return err
	}
	sessions := map[string]*SMContext{}
	pending := map[string]bool{}
	for _, saved := range cp.Sessions {
		if saved == nil {
			return fmt.Errorf("nil checkpoint Session")
		}
		var sm SMContext
		for key, dst := range map[string]any{"Ref": &sm.Ref, "ChargingSequence": &sm.ChargingSequence, "PendingCharging": &sm.PendingCharging} {
			if raw, ok := saved.Fields[key]; ok {
				if err := json.Unmarshal(raw, dst); err != nil {
					return err
				}
			}
		}
		if sm.Ref == "" || sessions[sm.Ref] != nil {
			return fmt.Errorf("invalid checkpoint Session reference")
		}
		sessions[sm.Ref] = &sm
		if sm.PendingCharging != nil {
			pending[sm.Ref] = true
		}
	}
	if err := validateHAChargingReleases(&cp); err != nil {
		return err
	}
	for ref, task := range cp.ChargingReleases {
		request := task.Pending
		if sessions[ref] != nil {
			return fmt.Errorf("charging release outbox conflicts with live Session")
		}
		sessions[ref] = &SMContext{Ref: ref, PendingCharging: request, ChargingSequence: int64(request.Body.InvocationSequenceNumber) + 1}
		pending[ref] = true
	}
	dir := filepath.Join(s.dir, "charging")
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) && len(pending) == 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("missing charging journal: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		return fmt.Errorf("charging journal must be a private directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		// A crash before rename can leave an unpublished temp file; it never authorized HTTP.
		if strings.HasPrefix(entry.Name(), ".ha-") {
			continue
		}
		record, err := readChargingJournal(dir, entry.Name())
		if err != nil {
			return err
		}
		if record.Version != 1 || record.SessionRef == "" || record.Request == nil || record.Request.Body == nil || record.Request.Body.InvocationSequenceNumber < 0 || record.Request.Kind > CHARGING_RELEASE {
			return fmt.Errorf("invalid charging journal record")
		}
		sequence := record.Request.Body.InvocationSequenceNumber
		key := fmt.Sprintf("%s\x00%d", record.SessionRef, sequence)
		if entry.Name() != fmt.Sprintf("%x.json", sha256.Sum256([]byte(key))) {
			return fmt.Errorf("charging journal filename mismatch")
		}
		sm := sessions[record.SessionRef]
		if sm == nil {
			if record.Outcome == nil {
				return fmt.Errorf("unresolved charging invocation has no checkpoint Session")
			}
			if completed != nil {
				*completed = append(*completed, entry.Name())
			}
			continue
		}
		if int64(sequence) >= sm.ChargingSequence {
			return fmt.Errorf("charging journal is ahead of checkpoint sequence")
		}
		if sm.PendingCharging != nil && sm.PendingCharging.Body != nil && sm.PendingCharging.Body.InvocationSequenceNumber == sequence {
			if err = matchingChargingIntent(record, sm); err != nil {
				return err
			}
			delete(pending, sm.Ref)
		} else if record.Outcome == nil {
			return fmt.Errorf("unresolved charging invocation is absent from checkpoint")
		} else if completed != nil {
			*completed = append(*completed, entry.Name())
		}
	}
	// A crash between checkpoint publication and journal promotion can
	// leave exactly one matching staged update. Unpublished stages are
	// ignored. Never repair a different invocation or corrupt canonical file.
	if len(pending) == 1 {
		for ref := range pending {
			sm := sessions[ref]
			staged, e := readChargingJournal(dir, usageStage)
			if e == nil && cp.ChargingReleases[ref] == nil && staged.Outcome == nil &&
				staged.UsageCheckpoint == fmt.Sprintf("%x", sha256.Sum256(payload)) &&
				sm.PendingCharging.Kind == CHARGING_UPDATE && matchingChargingIntent(staged, sm) == nil {
				_, name, e := s.chargingJournalPath(sm)
				if e != nil {
					return e
				}
				if completed == nil {
					return promoteUsage(dir, name)
				}
				return nil
			}
		}
	}
	if len(pending) != 0 {
		return fmt.Errorf("checkpoint pending invocation is missing its durable intent")
	}
	return nil
}
