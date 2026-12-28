package standalone_storage

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/config"
)

func TestNewStandAloneStorageReturnsErrorForBadPath(t *testing.T) {
	dir, err := ioutil.TempDir("", "standalone_storage_error")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	blocker := filepath.Join(dir, "not-a-directory")
	if err := ioutil.WriteFile(blocker, []byte("x"), 0o644); err != nil {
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
