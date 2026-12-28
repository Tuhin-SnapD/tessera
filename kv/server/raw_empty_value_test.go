package server

import (
	"testing"

	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"github.com/stretchr/testify/assert"
)

func TestRawPutEmptyValueStoresAndScans(t *testing.T) {
	s := storage.NewMemStorage()
	server := NewServer(s)

	cf := engine_util.CfDefault
	_, err := server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("existing"), Value: []byte("value"), Cf: cf})
	assert.Nil(t, err)
	_, err = server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("existing"), Value: []byte{}, Cf: cf})
	assert.Nil(t, err)
	resp, err := server.RawGet(nil, &kvrpcpb.RawGetRequest{Key: []byte("existing"), Cf: cf})
	assert.Nil(t, err)
	assert.False(t, resp.NotFound)
	assert.Len(t, resp.Value, 0)

	_, err = server.RawPut(nil, &kvrpcpb.RawPutRequest{Key: []byte("new"), Value: []byte{}, Cf: cf})
	assert.Nil(t, err)
	resp, err = server.RawGet(nil, &kvrpcpb.RawGetRequest{Key: []byte("new"), Cf: cf})
	assert.Nil(t, err)
	assert.False(t, resp.NotFound)

	scan, err := server.RawScan(nil, &kvrpcpb.RawScanRequest{StartKey: []byte("existing"), Limit: 10, Cf: cf})
	assert.Nil(t, err)
	assert.GreaterOrEqual(t, len(scan.Kvs), 1)
	assert.Equal(t, []byte("existing"), scan.Kvs[0].Key)
	assert.Len(t, scan.Kvs[0].Value, 0)

	_, err = server.RawDelete(nil, &kvrpcpb.RawDeleteRequest{Key: []byte("existing"), Cf: cf})
	assert.Nil(t, err)
	resp, err = server.RawGet(nil, &kvrpcpb.RawGetRequest{Key: []byte("existing"), Cf: cf})
	assert.Nil(t, err)
	assert.True(t, resp.NotFound)
}
