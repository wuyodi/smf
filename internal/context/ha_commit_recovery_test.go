package context

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/free5gc/smf/internal/idgenerator"
	"github.com/free5gc/smf/pkg/factory"
	"github.com/stretchr/testify/require"
	"math"
)

func TestHACommitBoundaryProcessRecovery(t *testing.T) {
	mode := os.Getenv("SMF_COMMIT_TEST_MODE")
	if mode != "" {
		dir := os.Getenv("SMF_COMMIT_TEST_DIR")
		topology, topologyErr := NewUserPlaneInformation(&factory.UserPlaneInformation{UPNodes: map[string]*factory.UPNode{"upf": {Type: "UPF", NodeID: "192.0.2.1", Addr: "192.0.2.1"}}})
		require.NoError(t, topologyErr)
		self := GetSelf()
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
		self.NfInstanceID = "commit-fixture"
		TeidGenerator = idgenerator.NewGenerator(1, math.MaxUint32)
		self.ChargingIDGenerator = idgenerator.NewGenerator(1, math.MaxUint32)
		factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
		t.Setenv("SMF_HA_STATE_DIR", dir)
		t.Setenv("SMF_NF_INSTANCE_ID", "commit-fixture")
		t.Setenv("SMF_HA_RELEASE_REPLAY", "0")
		lease, err := AcquireSMFHAOwner(context.Background(), dir)
		require.NoError(t, err)
		defer lease.Close()
		scenario := os.Getenv("SMF_COMMIT_TEST_SCENARIO")
		if mode == "read" {
			err = InitializeSMFHA()
			if scenario == "committed" {
				require.NoError(t, err)
				require.NoError(t, SMFHARequireCleanCheckpoint())
				require.NoFileExists(t, filepath.Join(dir, "dirty"))
			} else {
				require.Error(t, err)
				require.FileExists(t, filepath.Join(dir, "dirty"), "uncertain state must remain fenced")
			}
			return
		}
		require.NoError(t, InitializeSMFHA())
		finish := SMFHAActivity()
		if scenario != "uncommitted" && scenario != "new-transaction" {
			// Mirror the activity end boundary, but stop before marker cleanup.
			smfHA.mu.Lock()
			smfHA.active--
			payload, err := snapshotHACheckpoint(smfHA.recovery)
			require.NoError(t, err)
			if scenario == "invalid-graph" {
				var cp haCheckpoint
				require.NoError(t, json.Unmarshal(payload, &cp))
				cp.Version = 99
				payload, err = json.Marshal(cp)
				require.NoError(t, err)
			}
			_, err = smfHA.writeCheckpoint(payload)
			require.NoError(t, err)
			smfHA.mu.Unlock()
		}
		if scenario == "new-transaction" {
			finish()
			SMFHAActivity()
		}
		if scenario == "invalid-journal" {
			require.NoError(t, os.WriteFile(filepath.Join(dir, "charging"), []byte("invalid"), 0600))
		}
		if scenario == "bad-checksum" {
			path := filepath.Join(dir, "checkpoint.json")
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var cp haEnvelope
			require.NoError(t, json.Unmarshal(raw, &cp))
			cp.SHA256 = "bad"
			raw, err = json.Marshal(cp)
			require.NoError(t, err)
			require.NoError(t, haWrite(dir, "checkpoint.json", raw))
		}
		fmt.Println("HA_COMMIT_READY")
		// Parent SIGKILLs this actual writer before the production cleanup phase.
		<-time.After(time.Hour)
	}
	for _, scenario := range []string{"committed", "uncommitted", "new-transaction", "invalid-graph", "invalid-journal", "bad-checksum"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.Chmod(dir, 0700))
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			env := append(os.Environ(), "SMF_COMMIT_TEST_DIR="+dir, "SMF_COMMIT_TEST_SCENARIO="+scenario)
			writer := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHACommitBoundaryProcessRecovery$")
			writer.Env = append(env, "SMF_COMMIT_TEST_MODE=write")
			pipe, err := writer.StdoutPipe()
			require.NoError(t, err)
			writer.Stderr = writer.Stdout
			require.NoError(t, writer.Start())
			t.Cleanup(func() {
				if writer.ProcessState == nil {
					_ = writer.Process.Kill()
					_ = writer.Wait()
				}
			})
			scanner := bufio.NewScanner(pipe)
			ready := false
			var transcript strings.Builder
			for scanner.Scan() {
				transcript.WriteString(scanner.Text() + "\n")
				if strings.TrimSpace(scanner.Text()) == "HA_COMMIT_READY" {
					ready = true
					break
				}
			}
			require.True(t, ready, "writer did not reach boundary: %s", transcript.String())
			require.NoError(t, writer.Process.Kill())
			require.Error(t, writer.Wait())
			require.Equal(t, syscall.SIGKILL, writer.ProcessState.Sys().(syscall.WaitStatus).Signal())
			reader := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHACommitBoundaryProcessRecovery$")
			reader.Env = append(env, "SMF_COMMIT_TEST_MODE=read")
			output, err := reader.CombinedOutput()
			require.NoError(t, err, "%s", output)
			if scenario == "committed" {
				require.Contains(t, string(output), "recovered committed checkpoint")
			}
		})
	}
}

func TestHAActiveTransactionCannotPublishCommitToken(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, haWrite(dir, "dirty", []byte("unfinished")))
	store := &haStore{dir: dir, active: 1}
	require.ErrorContains(t, store.save([]byte(`{"Version":4}`)), "active transactions")
	require.NoFileExists(t, filepath.Join(dir, "checkpoint.json"))
	require.FileExists(t, filepath.Join(dir, "dirty"))
}
