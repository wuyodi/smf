package context

import (
	stdctx "context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/free5gc/smf/internal/logger"
)

// shortcut: interrupted PFCP reports are not replayed; completed report replies
// only cover the configured response-cache interval after a clean checkpoint.
type haStore struct {
	mu            sync.Mutex
	dir           string
	active        int
	recovery      time.Time
	restored      int
	blockedReason string
	trace         *haTrace
}

var smfHA *haStore
var haOwnedDirectory string

// Retain the lease until process exit, including late shutdown callbacks.
var haOwnerFile *os.File

// The owner lock is acquired before NewApp, NRF registration, or any socket.
// shortcut: flock fences processes on one local filesystem only, not VM failures.
func AcquireSMFHAOwner(ctx stdctx.Context, dir string) (*os.File, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("SMF HA state directory must be private")
	}
	fd, err := syscall.Open(filepath.Join(dir, "owner.lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), "SMF HA owner")
	waiting := false
	for {
		if err = ctx.Err(); err != nil {
			f.Close()
			return nil, err
		}
		err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			haOwnedDirectory = dir
			haOwnerFile = f
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			f.Close()
			return nil, err
		}
		if !waiting {
			logger.MainLog.Info("SMF HA backup waiting for local owner")
			waiting = true
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type haEnvelope struct {
	Payload     json.RawMessage
	SHA256      string
	CommitToken string `json:",omitempty"`
}

func haWrite(dir, name string, data []byte) error {
	f, err := os.CreateTemp(dir, ".ha-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return haSyncDirectory(dir)
}

func haSyncDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func InitializeSMFHA() error {
	dir := os.Getenv("SMF_HA_STATE_DIR")
	if dir == "" {
		return nil
	}
	if os.Getenv("SMF_HA_RELEASE_REPLAY") == "1" {
		return fmt.Errorf("SMF HA checkpoint does not yet persist the AMF release replay cache")
	}
	if haOwnedDirectory != dir || os.Getenv("SMF_NF_INSTANCE_ID") == "" {
		return fmt.Errorf("SMF HA requires local ownership and a fixed NF instance ID")
	}
	s := &haStore{dir: dir, recovery: time.Now().UTC().Truncate(time.Second), trace: newHATrace()}
	dirty, dirtyErr := os.ReadFile(filepath.Join(dir, "dirty"))
	if dirtyErr != nil && !errors.Is(dirtyErr, os.ErrNotExist) {
		return dirtyErr
	}
	if dirtyErr == nil {
		s.traceMarker(string(dirty))
	}
	if dirtyErr == nil && !validHACommitToken(strings.TrimSpace(string(dirty))) {
		s.traceEvent("refused", 0, "")
		return fmt.Errorf("SMF HA refuses checkpoint with unfinished transaction")
	}
	data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
	if dirtyErr == nil && (err != nil || !matchesHACommit(data, strings.TrimSpace(string(dirty)))) {
		s.traceEvent("refused", 0, "")
		return fmt.Errorf("SMF HA refuses checkpoint with unfinished transaction")
	}
	if errors.Is(err, os.ErrNotExist) {
		if _, e := os.Stat(filepath.Join(dir, "initialized")); !errors.Is(e, os.ErrNotExist) {
			return fmt.Errorf("SMF HA checkpoint is missing")
		}
		payload, e := snapshotHACheckpoint(s.recovery)
		if e != nil {
			return e
		}
		if e = s.validateChargingJournal(payload); e != nil {
			return e
		}
		if e = s.save(payload); e != nil {
			return e
		}
	} else if err != nil {
		return err
	} else {
		var envelope haEnvelope
		if err = json.Unmarshal(data, &envelope); err != nil {
			return err
		}
		if envelope.SHA256 != fmt.Sprintf("%x", sha256.Sum256(envelope.Payload)) {
			return fmt.Errorf("SMF HA checkpoint checksum mismatch")
		}
		if err = s.validateChargingJournal(envelope.Payload); err != nil {
			return fmt.Errorf("validate charging journal: %w", err)
		}
		s.recovery, s.restored, err = restoreHACheckpoint(envelope.Payload)
		if err != nil {
			return fmt.Errorf("restore SMF HA checkpoint: %w", err)
		}
	}
	if dirtyErr == nil {
		// Full graph and journal validation above must precede clearing a committed marker.
		if err = haSyncDirectory(dir); err != nil {
			return err
		}
		if err = os.Remove(filepath.Join(dir, "dirty")); err != nil {
			return err
		}
		if err = haSyncDirectory(dir); err != nil {
			return err
		}
		logger.MainLog.Info("SMF HA recovered committed checkpoint before dirty cleanup")
	}
	if err = haWrite(dir, "initialized", []byte("1\n")); err != nil {
		return err
	}
	smfHA = s
	s.traceEvent("ready", 0, "")
	logger.MainLog.Infof("SMF HA owner ready: restored sessions=%d", s.restored)
	return nil
}

func validHACommitToken(token string) bool {
	id, err := uuid.Parse(token)
	return err == nil && id.Version() == 4 && id.String() == token
}

func matchesHACommit(data []byte, token string) bool {
	var envelope haEnvelope
	return validHACommitToken(token) && json.Unmarshal(data, &envelope) == nil && envelope.CommitToken == token &&
		envelope.SHA256 == fmt.Sprintf("%x", sha256.Sum256(envelope.Payload))
}

// This durable boundary precedes marker cleanup. A matching unique token proves
// the snapshot covers the last activity; a new activity always replaces it first.
func (s *haStore) writeCheckpoint(payload []byte) ([]string, error) {
	if s.active != 0 {
		return nil, fmt.Errorf("cannot checkpoint active transactions")
	}
	var completed []string
	if err := s.inspectChargingJournal(payload, &completed); err != nil {
		return nil, err
	}
	dirty, err := os.ReadFile(filepath.Join(s.dir, "dirty"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	token := strings.TrimSpace(string(dirty))
	if !validHACommitToken(token) {
		token = ""
	}
	data, err := json.Marshal(haEnvelope{Payload: payload, SHA256: fmt.Sprintf("%x", sha256.Sum256(payload)), CommitToken: token})
	if err != nil {
		return nil, err
	}
	if err = haWrite(s.dir, "checkpoint.json", data); err != nil {
		return nil, err
	}
	s.traceEvent("commit", 0, "")
	return completed, nil
}

func (s *haStore) save(payload []byte) error {
	completed, err := s.writeCheckpoint(payload)
	if err != nil {
		return err
	}
	if err = os.Remove(filepath.Join(s.dir, "dirty")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = haSyncDirectory(s.dir); err != nil {
		return err
	}
	// The durable checkpoint now supersedes these outcomes. A crash during
	// cleanup merely leaves redundant records; pending invocations stay intact.
	for _, name := range completed {
		if err = os.Remove(filepath.Join(s.dir, "charging", name)); err != nil {
			return err
		}
	}
	if len(completed) != 0 {
		return haSyncDirectory(filepath.Join(s.dir, "charging"))
	}
	return nil
}

// Every mutating SBI request and every session lock participates. Overlapping
// work keeps the checkpoint dirty until the last writer leaves a stable graph.
func SMFHAActivity() func() {
	s := smfHA
	if s == nil {
		return func() {}
	}
	s.mu.Lock()
	if s.active == 0 {
		token := uuid.NewString()
		s.traceMarker(token)
		s.traceEvent("marking", 0, "")
		if err := haWrite(s.dir, "dirty", []byte(token+"\n")); err != nil {
			logger.MainLog.Fatalf("SMF HA cannot mark transaction dirty: %v", err)
		}
	}
	s.active++
	activity := s.traceBegin()
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.active--
		s.traceEvent("end", activity, "")
		if s.active != 0 {
			return
		}
		payload, err := snapshotHACheckpoint(s.recovery)
		if err != nil {
			event := "snapshot_blocked"
			if errors.Is(err, errHAUnstableSession) {
				event = "unstable_session"
			}
			s.traceEvent(event, 0, "")
			if s.blockedReason != err.Error() {
				logger.MainLog.Warnf("SMF HA checkpoint remains dirty: %v", err)
				s.blockedReason = err.Error()
			}
			return
		}
		s.blockedReason = ""
		s.traceEvent("saving", 0, "")
		if err = s.save(payload); err != nil {
			s.traceEvent("save_failed", 0, "")
			logger.MainLog.Fatalf("SMF HA checkpoint commit failed: %v", err)
		}
	}
}

// A lock may be handed to an asynchronous worker by the create-session path.
// Keep its HA activity paired with the mutex rather than with a goroutine ID.
type SessionMutex struct {
	mu  sync.Mutex
	end func()
}

func (m *SessionMutex) Lock()   { end := SMFHAActivity(); m.mu.Lock(); m.end = end }
func (m *SessionMutex) Unlock() { end := m.end; m.end = nil; m.mu.Unlock(); end() }
func (m *SessionMutex) TryLock() bool {
	end := SMFHAActivity()
	if !m.mu.TryLock() {
		end()
		return false
	}
	m.end = end
	return true
}

func SMFHARecoveryTime() (time.Time, bool) {
	if smfHA == nil {
		return time.Time{}, false
	}
	return smfHA.recovery, true
}
func SMFHAHasRestoredSessions() bool { return smfHA != nil && smfHA.restored > 0 }

// Startup must not expose SBI after a replay whose graph could not be committed.
var ErrSMFHACheckpointBusy = errors.New("SMF HA checkpoint has active transactions")

func SMFHARequireCleanCheckpoint() error {
	s := smfHA
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != 0 {
		return ErrSMFHACheckpointBusy
	}
	if s.blockedReason != "" {
		return fmt.Errorf("SMF HA checkpoint is not settled")
	}
	if _, err := os.Stat(filepath.Join(s.dir, "dirty")); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return fmt.Errorf("SMF HA checkpoint is still dirty")
	}
	return nil
}
