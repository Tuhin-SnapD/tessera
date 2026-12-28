package server

import (
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRawAPIRejectsUnknownColumnFamily(t *testing.T) {
	server := NewServer(nil)
	cf := "bogus"
	calls := []struct {
		name string
		call func() error
	}{
		{"get", func() error {
			_, err := server.RawGet(nil, &kvrpcpb.RawGetRequest{Key: []byte("k"), Cf: cf})
			return err
		}},
		{"put", func() error {
			_, err := server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("k"), Value: []byte("v"), Cf: cf})
			return err
		}},
		{"delete", func() error {
			_, err := server.RawDelete(nil, &kvrpcpb.RawDeleteRequest{Key: []byte("k"), Cf: cf})
			return err
		}},
		{"scan", func() error {
			_, err := server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("k"), Limit: 1, Cf: cf})
			return err
		}},
	}
	for _, tt := range calls {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("error = %v (code %v), want InvalidArgument", err, status.Code(err))
			}
			msg := status.Convert(err).Message()
			for _, accepted := range engine_util.CFs {
				if !strings.Contains(msg, accepted) {
					t.Fatalf("error message %q does not name accepted CF %q", msg, accepted)
				}
			}
		})
	}
}
