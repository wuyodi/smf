package pfcp

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const sequenceBlockSize uint32 = 4096

type sequenceStore struct {
	dir   string
	lock  *os.File
	limit uint32 // Exclusive high-water mark, committed before issuing any ID.
	err   error
}

// OpenDurableSeqAllocator exclusively owns a local directory until Close. It
// skips the previous owner's entire reserved block, including unissued IDs.
// shortcut: exhaustion fails closed; safe wrap needs a peer-cache quarantine protocol.
func OpenDurableSeqAllocator(dir string) (*SeqAllocator, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("PFCP sequence directory must be a private directory")
	}
	lockPath := filepath.Join(dir, "owner.lock")
	fd, err := syscall.Open(lockPath, syscall.O_RDWR|syscall.O_CREAT|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	lock := os.NewFile(uintptr(fd), lockPath)
	if err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("PFCP sequence directory already owned: %w", err)
	}
	s := &sequenceStore{dir: dir, lock: lock}
	fail := func(err error) (*SeqAllocator, error) { lock.Close(); return nil, err }
	path := filepath.Join(dir, "sequence")
	if state, err := os.Lstat(path); err == nil {
		if !state.Mode().IsRegular() || state.Mode().Perm()&0077 != 0 {
			return fail(fmt.Errorf("PFCP sequence state must be a private regular file"))
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fail(err)
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		// An initialized lock survives deliberate or accidental state deletion.
		stat, statErr := lock.Stat()
		if statErr != nil {
			return fail(statErr)
		}
		if stat.Size() != 0 {
			return fail(fmt.Errorf("PFCP sequence state is missing; refusing reuse"))
		}
		if err = s.commit(0); err != nil {
			return fail(err)
		}
	} else if err != nil {
		return fail(err)
	} else {
		s.limit, err = decodeSequenceLimit(data)
		if err != nil {
			return fail(err)
		}
	}
	if _, err = lock.WriteAt([]byte("initialized\n"), 0); err != nil {
		return fail(err)
	}
	if err = lock.Sync(); err != nil {
		return fail(err)
	}
	a := NewSeqAllocator()
	a.next, a.store = s.limit, s
	return a, nil
}

func decodeSequenceLimit(data []byte) (uint32, error) {
	if len(data) != 44 || string(data[:8]) != "PFCPSEQ1" {
		return 0, fmt.Errorf("invalid PFCP sequence state")
	}
	digest := sha256.Sum256(data[:12])
	limit := binary.BigEndian.Uint32(data[8:12])
	if !bytes.Equal(digest[:], data[12:]) || limit > maxPFCPSequenceNumber+1 {
		return 0, fmt.Errorf("corrupt PFCP sequence state")
	}
	return limit, nil
}

func (s *sequenceStore) commit(limit uint32) error {
	data := make([]byte, 12, 44)
	copy(data, "PFCPSEQ1")
	binary.BigEndian.PutUint32(data[8:], limit)
	digest := sha256.Sum256(data)
	data = append(data, digest[:]...)
	tmp, err := os.CreateTemp(s.dir, ".sequence-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), filepath.Join(s.dir, "sequence")); err != nil {
		return err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (a *SeqAllocator) allocateDurable() (uint32, error) {
	s := a.store
	if s.err != nil {
		return 0, s.err
	}
	if a.next > maxPFCPSequenceNumber {
		return 0, fmt.Errorf("durable PFCP sequence space exhausted; refusing wrap")
	}
	if a.next == s.limit {
		limit := min(s.limit+sequenceBlockSize, maxPFCPSequenceNumber+1)
		if err := s.commit(limit); err != nil {
			s.err = fmt.Errorf("persist PFCP sequence reservation: %w", err)
			return 0, s.err
		}
		s.limit = limit
	}
	seq := a.next
	a.next++
	a.inUse[seq] = struct{}{}
	return seq, nil
}

// Close must run after all PFCP workers have stopped. Subsequent allocations fail.
func (a *SeqAllocator) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.store == nil || a.store.lock == nil {
		return nil
	}
	a.store.err = fmt.Errorf("PFCP sequence allocator is closed")
	err := a.store.lock.Close()
	a.store.lock = nil
	return err
}
