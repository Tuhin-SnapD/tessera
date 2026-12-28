package server

import (
	"context"
	"strings"

	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The functions below are Server's Raw API. (implements TinyKvServer).
// Some helper methods can be found in sever.go in the current directory

// RawGet return the corresponding Get response based on RawGetRequest's CF and Key fields
func (server *Server) RawGet(_ context.Context, req *kvrpcpb.RawGetRequest) (*kvrpcpb.RawGetResponse, error) {
	if err := validateCF(req.Cf); err != nil {
		return nil, err
	}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	val, err := reader.GetCF(req.Cf, req.Key)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return &kvrpcpb.RawGetResponse{NotFound: true}, nil
	}
	return &kvrpcpb.RawGetResponse{Value: val}, nil
}

// RawPut puts the target data into storage and returns the corresponding response
func (server *Server) RawPut(_ context.Context, req *kvrpcpb.RawPutRequest) (*kvrpcpb.RawPutResponse, error) {
	if err := validateCF(req.Cf); err != nil {
		return nil, err
	}
	batch := []storage.Modify{{
		Data: storage.Put{Key: req.Key, Value: req.Value, Cf: req.Cf},
	}}
	if err := server.storage.Write(req.Context, batch); err != nil {
		return nil, err
	}
	return &kvrpcpb.RawPutResponse{}, nil
}

// RawDelete delete the target data from storage and returns the corresponding response
func (server *Server) RawDelete(_ context.Context, req *kvrpcpb.RawDeleteRequest) (*kvrpcpb.RawDeleteResponse, error) {
	if err := validateCF(req.Cf); err != nil {
		return nil, err
	}
	batch := []storage.Modify{{
		Data: storage.Delete{Key: req.Key, Cf: req.Cf},
	}}
	if err := server.storage.Write(req.Context, batch); err != nil {
		return nil, err
	}
	return &kvrpcpb.RawDeleteResponse{}, nil
}

// RawScan scan the data starting from the start key up to limit. and return the corresponding result
func (server *Server) RawScan(_ context.Context, req *kvrpcpb.RawScanRequest) (*kvrpcpb.RawScanResponse, error) {
	if err := validateCF(req.Cf); err != nil {
		return nil, err
	}
	reader, err := server.storage.Reader(req.Context)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	var pairs []*kvrpcpb.KvPair
	iter := reader.IterCF(req.Cf)
	defer iter.Close()
	for iter.Seek(req.StartKey); iter.Valid(); iter.Next() {
		if uint32(len(pairs)) >= req.Limit {
			break
		}
		item := iter.Item()
		val, err := item.Value()
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, &kvrpcpb.KvPair{Key: item.KeyCopy(nil), Value: val})
	}
	return &kvrpcpb.RawScanResponse{Kvs: pairs}, nil
}

func validateCF(cf string) error {
	for _, known := range engine_util.CFs {
		if cf == known {
			return nil
		}
	}
	return status.Errorf(codes.InvalidArgument,
		"invalid column family %q; accepted values: %s",
		cf, strings.Join(engine_util.CFs[:], ", "))
}
