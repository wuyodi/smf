package context

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/free5gc/smf/pkg/factory"
)

func TestHAWriteFailureStopsBeforeBusinessOperation(t *testing.T) {
	if directory := os.Getenv("SMF_HA_TEST_WRITE_FAILURE_DIR"); directory != "" {
		smfHA = &haStore{dir: directory}
		SMFHAActivity()
		if err := os.WriteFile(filepath.Join(directory, "business-started"), []byte("1"), 0600); err != nil {
			t.Fatal(err)
		}
		return
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "dirty"), 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHAWriteFailureStopsBeforeBusinessOperation$")
	cmd.Env = append(os.Environ(), "SMF_HA_TEST_WRITE_FAILURE_DIR="+dir)
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "SMF HA cannot mark transaction dirty") {
		t.Fatalf("unexpected outcome: %v %s", err, output)
	}
	if _, err := os.Stat(filepath.Join(dir, "business-started")); !os.IsNotExist(err) {
		t.Fatal("business operation ran without durable dirty marker")
	}
}

func TestHAFailedCommitKeepsDirtyAndStopsProcess(t *testing.T) {
	if directory := os.Getenv("SMF_HA_TEST_COMMIT_FAILURE_DIR"); directory != "" {
		_, topology := haSessionFixture(t)
		self := GetSelf()
		self.UserPlaneInformation, self.Ues, self.ULCLSupport = topology, InitSmfUeData(), false
		factory.SmfConfig = &factory.Config{Configuration: &factory.Configuration{}}
		smfHA = &haStore{dir: directory, recovery: time.Now()}
		end := SMFHAActivity()
		end()
		return
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "checkpoint.json"), 0700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHAFailedCommitKeepsDirtyAndStopsProcess$")
	cmd.Env = append(os.Environ(), "SMF_HA_TEST_COMMIT_FAILURE_DIR="+dir)
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "SMF HA checkpoint commit failed") {
		t.Fatalf("unexpected outcome: %v %s", err, output)
	}
	if _, err := os.Stat(filepath.Join(dir, "dirty")); err != nil {
		t.Fatal("failed commit cleared dirty", err)
	}
}
