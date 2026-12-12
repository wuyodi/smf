package pfcp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func TestPFCPRestartDoesNotReusePeerCachedSequence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	seen := make(map[uint32]bool)
	for generation := 0; generation < 2; generation++ {
		a, err := OpenDurableSeqAllocator(dir)
		if err != nil {
			t.Fatal(err)
		}
		s := NewPfcpServer(nil, "127.0.0.1")
		s.port = 0
		if err := s.SetSequenceAllocator(a); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		if err := s.Run(&wg); err != nil {
			a.Close()
			t.Fatal(err)
		}
		peerAddr, done := startHeartbeatResponsePeer(t, func(req *message.HeartbeatRequest) (message.Message, error) {
			if seen[req.Sequence()] {
				return nil, fmt.Errorf("reused cached transaction %d", req.Sequence())
			}
			seen[req.Sequence()] = true
			return message.NewHeartbeatResponse(req.Sequence(), ie.NewRecoveryTimeStamp(time.Now())), nil
		})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err = s.SendHeartbeatRequest(ctx, peerAddr)
		cancel()
		s.Stop()
		wg.Wait()
		a.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if !seen[0] || !seen[sequenceBlockSize] {
		t.Fatalf("wire sequences: %v", seen)
	}
}

func TestDurableSequencesSurviveAbruptProcessExit(t *testing.T) {
	if dir := os.Getenv("PFCP_SEQUENCE_CRASH_TEST"); dir != "" {
		a, err := OpenDurableSeqAllocator(dir)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			seq, err := a.Allocate()
			if err != nil || seq != uint32(i) {
				t.Fatalf("allocate: %d %v", seq, err)
			}
		}
		// No Close or Go defers: only the kernel releases the file lock.
		os.Exit(0)
	}
	dir := filepath.Join(t.TempDir(), "state")
	cmd := exec.Command(os.Args[0], "-test.run=^TestDurableSequencesSurviveAbruptProcessExit$")
	cmd.Env = append(os.Environ(), "PFCP_SEQUENCE_CRASH_TEST="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v %s", err, out)
	}
	a, err := OpenDurableSeqAllocator(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	seq, err := a.Allocate()
	if err != nil || seq != sequenceBlockSize {
		t.Fatalf("reused crashed block: %d %v", seq, err)
	}
	if other, err := OpenDurableSeqAllocator(dir); err == nil {
		other.Close()
		t.Fatal("two owners acquired the same store")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Allocate(); err == nil {
		t.Fatal("allocation after Close succeeded")
	}
}

func TestDurableSequenceBlocksAndConcurrentAllocation(t *testing.T) {
	a, err := OpenDurableSeqAllocator(filepath.Join(t.TempDir(), "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	const workers, count = 8, 1025
	results := make(chan uint32, workers*count)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < count; j++ {
				seq, err := a.Allocate()
				if err != nil {
					t.Error(err)
					return
				}
				a.Free(seq)
				results <- seq
			}
		}()
	}
	wg.Wait()
	close(results)
	seen := make(map[uint32]bool)
	for seq := range results {
		if seen[seq] {
			t.Fatalf("sequence %d reused despite durable mode", seq)
		}
		seen[seq] = true
	}
	if len(seen) != workers*count {
		t.Fatal("allocations missing")
	}
	data, err := os.ReadFile(filepath.Join(a.store.dir, "sequence"))
	if err != nil {
		t.Fatal(err)
	}
	limit, err := decodeSequenceLimit(data)
	if err != nil || limit != 3*sequenceBlockSize {
		t.Fatalf("limit: %d %v", limit, err)
	}
}

func TestDurableSequenceRejectsLostOrCorruptState(t *testing.T) {
	for _, kind := range []string{"missing", "truncated", "checksum", "version", "public", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "state")
			a, err := OpenDurableSeqAllocator(dir)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.Allocate(); err != nil {
				t.Fatal(err)
			}
			a.Close()
			path := filepath.Join(dir, "sequence")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "public":
				err = os.Chmod(path, 0644)
			case "symlink":
				err = os.Rename(path, path+".saved")
				if err == nil {
					err = os.Symlink(path+".saved", path)
				}
			case "missing":
				err = os.Remove(path)
			case "truncated":
				err = os.WriteFile(path, data[:8], 0600)
			case "checksum":
				data[11] ^= 1
				err = os.WriteFile(path, data, 0600)
			case "version":
				data[7] = '2'
				err = os.WriteFile(path, data, 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if reopened, err := OpenDurableSeqAllocator(dir); err == nil {
				reopened.Close()
				t.Fatal("unsafe state accepted")
			}
		})
	}
}

func TestDurableSequenceExhaustionAndWriteFailure(t *testing.T) {
	t.Run("exhaustion", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "state")
		a, err := OpenDurableSeqAllocator(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.store.commit(maxPFCPSequenceNumber); err != nil {
			t.Fatal(err)
		}
		a.Close()
		a, err = OpenDurableSeqAllocator(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		seq, err := a.Allocate()
		if err != nil || seq != maxPFCPSequenceNumber {
			t.Fatalf("last: %d %v", seq, err)
		}
		a.Free(seq)
		if _, err := a.Allocate(); err == nil {
			t.Fatal("wrapped durable sequence")
		}
	})
	t.Run("write failure", func(t *testing.T) {
		a, err := OpenDurableSeqAllocator(filepath.Join(t.TempDir(), "state"))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		path := filepath.Join(a.store.dir, "sequence")
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Allocate(); err == nil {
			t.Fatal("issued uncommitted sequence")
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Allocate(); err == nil {
			t.Fatal("continued after ambiguous persistence failure")
		}
	})
}
