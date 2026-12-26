package server

import (
	"context"
	"errors"

	"github.com/Tuhin-SnapD/tessera/kv/storage"
	coppb "github.com/Tuhin-SnapD/tessera/proto/pkg/coprocessor"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/tinykvpb"
)

var _ tinykvpb.TinyKvServer = new(Server)

// ErrNotImplemented is what every call this build does not serve answers with,
// so a client learns the boundary from the server instead of from a nil reply
// that looks like an empty result.
var ErrNotImplemented = errors.New("not implemented in this build")

// Server serves the raw key-value API over gRPC on top of a Storage.
type Server struct {
	storage storage.Storage
}

func NewServer(storage storage.Storage) *Server {
	return &Server{storage: storage}
}

// The transactional API, the node-to-node raft stream and the coprocessor are
// not part of this build. See the README for what that costs and what would
// come next.

func (server *Server) KvGet(_ context.Context, _ *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvScan(_ context.Context, _ *kvrpcpb.ScanRequest) (*kvrpcpb.ScanResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvPrewrite(_ context.Context, _ *kvrpcpb.PrewriteRequest) (*kvrpcpb.PrewriteResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvCommit(_ context.Context, _ *kvrpcpb.CommitRequest) (*kvrpcpb.CommitResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvCheckTxnStatus(_ context.Context, _ *kvrpcpb.CheckTxnStatusRequest) (*kvrpcpb.CheckTxnStatusResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvBatchRollback(_ context.Context, _ *kvrpcpb.BatchRollbackRequest) (*kvrpcpb.BatchRollbackResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) KvResolveLock(_ context.Context, _ *kvrpcpb.ResolveLockRequest) (*kvrpcpb.ResolveLockResponse, error) {
	return nil, ErrNotImplemented
}

func (server *Server) Raft(_ tinykvpb.TinyKv_RaftServer) error {
	return ErrNotImplemented
}

func (server *Server) Snapshot(_ tinykvpb.TinyKv_SnapshotServer) error {
	return ErrNotImplemented
}

func (server *Server) Coprocessor(_ context.Context, _ *coppb.Request) (*coppb.Response, error) {
	return nil, ErrNotImplemented
}
