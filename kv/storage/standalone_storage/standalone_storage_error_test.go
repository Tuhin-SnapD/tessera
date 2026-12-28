package standalone_storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/config"
)

func TestNewStandAloneStorageReturnsErrorForBadPath(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	conf := &config.Config{DBPath: filepath.Join(blocker, "db")}
	s, err := NewStandAloneStorage(conf)
	if err == nil {
		if s != nil {
			_ = s.Stop()
		}
		t.Fatal("NewStandAloneStorage unexpectedly succeeded for a path under a file")
	}
}
