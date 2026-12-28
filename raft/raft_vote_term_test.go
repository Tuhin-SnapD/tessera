package raft

import (
	"testing"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

func TestRequestVoteFromOlderTermDoesNotConsumeVote(t *testing.T) {
	r := newTestRaft(1, []uint64{1, 2}, 10, 1, NewMemoryStorage())
	r.becomeFollower(3, None)
	r.Vote = None

	if err := r.Step(pb.Message{
		From: 2, To: 1, Term: 2, MsgType: pb.MessageType_MsgRequestVote,
	}); err != nil {
		t.Fatal(err)
	}
	msgs := r.readMessages()
	if len(msgs) != 1 || !msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("stale vote reply = %+v, want rejection at term 3", msgs)
	}
	if r.Vote != None {
		t.Fatalf("stale RequestVote consumed vote: Vote = %d", r.Vote)
	}

	if err := r.Step(pb.Message{
		From: 3, To: 1, Term: 3, MsgType: pb.MessageType_MsgRequestVote,
	}); err != nil {
		t.Fatal(err)
	}
	msgs = r.readMessages()
	if len(msgs) != 1 || msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("current-term vote reply = %+v, want grant", msgs)
	}
	if r.Vote != 3 {
		t.Fatalf("Vote = %d, want 3", r.Vote)
	}
}
