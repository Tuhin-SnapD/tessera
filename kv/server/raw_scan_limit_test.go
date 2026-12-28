package server

import (
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRawScanRejectsLimitsAboveMaximum(t *testing.T) {
	s := storage.NewMemStorage()
	server := NewServer(s)
	cf := engine_util.CfDefault
	_, err := server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("k"), Value: []byte("v"), Cf: cf})
	require.NoError(t, err)

	_, err = server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("k"), Limit: MaxRawScanPairs + 1, Cf: cf})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "limit")
	assert.Contains(t, err.Error(), "10000")

	_, err = server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("k"), Limit: 4000000000, Cf: cf})
	require.Error(t, err)
}

func TestRawScanZeroLimitMeansServerMaximum(t *testing.T) {
	s := storage.NewMemStorage()
	server := NewServer(s)
	cf := engine_util.CfDefault
	_, err := server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("a"), Value: []byte("1"), Cf: cf})
	require.NoError(t, err)
	_, err = server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("b"), Value: []byte("2"), Cf: cf})
	require.NoError(t, err)

	resp, err := server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("a"), Limit: 0, Cf: cf})
	require.NoError(t, err)
	assert.Len(t, resp.Kvs, 2)
}

func TestRawScanRejectsResponseOverByteMaximum(t *testing.T) {
	s := storage.NewMemStorage()
	server := NewServer(s)
	cf := engine_util.CfDefault
	_, err := server.RawPut(nil, &kvrpcpb.RawPutRequest{
		Key: []byte("big"), Value: make([]byte, MaxRawScanBytes+1), Cf: cf,
	})
	require.NoError(t, err)

	_, err = server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("big"), Limit: 1, Cf: cf})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "8388608")
}
