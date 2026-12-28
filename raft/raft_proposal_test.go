package raft

import (
	"errors"
	"testing"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

func TestProposeOnNonLeaderReturnsErrProposalDropped(t *testing.T) {
	for _, tt := range []struct {
		name string
		init func(*Raft)
	}{
		{"follower", func(r *Raft) { r.becomeFollower(1, 2) }},
		{"candidate", func(r *Raft) { r.becomeCandidate() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newTestRaft(1, []uint64{1, 2}, 10, 1, NewMemoryStorage())
			tt.init(r)
			err := r.Step(pb.Message{
				MsgType: pb.MessageType_MsgPropose,
				Entries: []*pb.Entry{{Data: []byte("proposal")}},
			})
			if !errors.Is(err, ErrProposalDropped) {
				t.Fatalf("Propose error = %v, want ErrProposalDropped", err)
			}
		})
	}
}

func TestProposeOnLeaderAppendsEntryAndEmptyProposalIsDropped(t *testing.T) {
	r := newTestRaft(1, []uint64{1, 2}, 10, 1, NewMemoryStorage())
	r.becomeCandidate()
	r.becomeLeader()
	before := r.RaftLog.LastIndex()

	if err := r.Step(pb.Message{
		MsgType: pb.MessageType_MsgPropose,
		Entries: []*pb.Entry{{Data: []byte("proposal")}},
	}); err != nil {
		t.Fatalf("Propose on leader: %v", err)
	}
	if got := r.RaftLog.LastIndex(); got != before+1 {
		t.Fatalf("LastIndex = %d, want %d", got, before+1)
	}

	before = r.RaftLog.LastIndex()
	if err := r.Step(pb.Message{MsgType: pb.MessageType_MsgPropose}); !errors.Is(err, ErrProposalDropped) {
		t.Fatalf("empty Propose error = %v, want ErrProposalDropped", err)
	}
	if got := r.RaftLog.LastIndex(); got != before {
		t.Fatalf("empty proposal changed LastIndex: %d -> %d", before, got)
	}
}
