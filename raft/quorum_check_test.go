package raft

import (
	"testing"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

func electTestLeader(t *testing.T) *Raft {
	t.Helper()
	r := mustNewRaft(newTestConfig(1, []uint64{1, 2, 3}, 10, 1, NewMemoryStorage()))
	if err := r.Step(pb.Message{MsgType: pb.MessageType_MsgHup, From: 1, To: 1}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uint64{2, 3} {
		if err := r.Step(pb.Message{
			MsgType: pb.MessageType_MsgRequestVoteResponse,
			From:    id,
			To:      1,
			Term:    r.Term,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if r.State != StateLeader {
		t.Fatalf("state = %v, want leader", r.State)
	}
	return r
}

func TestIsolatedLeaderStepsDownAfterElectionTimeout(t *testing.T) {
	r := electTestLeader(t)
	for i := 0; i < 2*r.electionTimeout+1; i++ {
		r.tick()
	}
	if r.State != StateFollower {
		t.Fatalf("isolated leader state = %v, want follower", r.State)
	}
	if r.Lead != None {
		t.Fatalf("isolated leader Lead = %d, want None", r.Lead)
	}
}

func TestHealthyLeaderKeepsLeadership(t *testing.T) {
	r := electTestLeader(t)
	for i := 0; i < 2*r.electionTimeout+1; i++ {
		r.tick()
		if err := r.Step(pb.Message{
			MsgType: pb.MessageType_MsgHeartbeatResponse,
			From:    2,
			To:      1,
			Term:    r.Term,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if r.State != StateLeader {
		t.Fatalf("healthy leader state = %v, want leader", r.State)
	}
}
