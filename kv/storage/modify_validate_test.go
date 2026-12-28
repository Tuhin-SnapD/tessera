package storage

import (
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
)

type unsupportedModify struct{}

func TestMemStorageWriteRejectsUnsupportedModifyBeforeWriting(t *testing.T) {
	s := NewMemStorage()
	err := s.Write(nil, []Modify{
		{Data: Put{Key: []byte("k"), Value: []byte("v"), Cf: engine_util.CfDefault}},
		{Data: unsupportedModify{}},
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported modify type") {
		t.Fatalf("expected unsupported modify type error, got %v", err)
	}
	if got := s.Get(engine_util.CfDefault, []byte("k")); got != nil {
		t.Fatalf("entry before the invalid modify was written: %q", got)
	}
}

func TestMemStorageWriteRejectsUnknownColumnFamilyBeforeWriting(t *testing.T) {
	s := NewMemStorage()
	err := s.Write(nil, []Modify{
		{Data: Put{Key: []byte("k"), Value: []byte("v"), Cf: engine_util.CfDefault}},
		{Data: Put{Key: []byte("x"), Value: []byte("y"), Cf: "bogus"}},
	})
	if err == nil || !strings.Contains(err.Error(), "bogus") {
		t.Fatalf("expected unknown column family error, got %v", err)
	}
	if got := s.Get(engine_util.CfDefault, []byte("k")); got != nil {
		t.Fatalf("entry before the invalid modify was written: %q", got)
	}
}
