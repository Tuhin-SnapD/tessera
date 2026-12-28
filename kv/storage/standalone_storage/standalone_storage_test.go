package standalone_storage

import (
	"io/ioutil"
	"os"
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/config"
	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
)

type unsupportedModify struct{}

func TestWriteRejectsInvalidModifyBeforeWriting(t *testing.T) {
	dir, err := ioutil.TempDir("", "standalone_storage")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	s, err := NewStandAloneStorage(&config.Config{DBPath: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()

	for _, batch := range [][]storage.Modify{
		{
			{Data: storage.Put{Key: []byte("k"), Value: []byte("v"), Cf: engine_util.CfDefault}},
			{Data: unsupportedModify{}},
		},
		{
			{Data: storage.Put{Key: []byte("k"), Value: []byte("v"), Cf: engine_util.CfDefault}},
			{Data: storage.Put{Key: []byte("x"), Value: []byte("y"), Cf: "bogus"}},
		},
	} {
		err := s.Write(nil, batch)
		if err == nil {
			t.Fatal("expected an invalid modify error")
		}
		if !strings.Contains(err.Error(), "unsupported") && !strings.Contains(err.Error(), "bogus") {
			t.Fatalf("unexpected error: %v", err)
		}
		reader, rerr := s.Reader(nil)
		if rerr != nil {
			t.Fatal(rerr)
		}
		got, geterr := reader.GetCF(engine_util.CfDefault, []byte("k"))
		reader.Close()
		if geterr != nil || got != nil {
			t.Fatalf("invalid write was partially applied: value=%q err=%v", got, geterr)
		}
	}
}
