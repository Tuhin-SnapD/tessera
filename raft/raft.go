// Copyright 2015 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

// None is a placeholder node ID used when there is no leader.
const None uint64 = 0

// StateType represents the role of a node in a cluster.
type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
)

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
}

func (st StateType) String() string {
	return stmap[uint64(st)]
}

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// peers contains the IDs of all nodes (including self) in the raft cluster. It
	// should only be set when starting a new raft cluster. Restarting raft from
	// previous configuration will panic if peers is set. peer is private and only
	// used for testing right now.
	peers []uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	return nil
}

// Progress represents a follower’s progress in the view of the leader. Leader maintains
// progresses of all followers, and sends entries to the follower based on its progress.
type Progress struct {
	Match, Next uint64
}

type Raft struct {
	id uint64

	Term uint64
	Vote uint64

	// the log
	RaftLog *RaftLog

	// log replication progress of each peers
	Prs map[uint64]*Progress

	// this peer's role
	State StateType

	// votes records
	votes map[uint64]bool

	// msgs need to send
	msgs []pb.Message

	// the leader id
	Lead uint64

	// heartbeat interval, should send
	heartbeatTimeout int
	// baseline of election interval
	electionTimeout int
	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int
	// Ticks since it reached last electionTimeout when it is leader or candidate.
	// Number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// randomizedElectionTimeout is the election timeout for this round, drawn
	// fresh so that two nodes do not campaign at the same tick.
	randomizedElectionTimeout int

	// quorumAcks records peers that answered an append or heartbeat in the
	// current leader election-timeout window.
	quorumAcks map[uint64]bool

	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in section 3.10 of Raft phd thesis.
	// (https://web.stanford.edu/~ouster/cgi-bin/papers/OngaroPhD.pdf)
	// (Used in 3A leader transfer)
	leadTransferee uint64

	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via PendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	// (Used in 3A conf change)
	PendingConfIndex uint64
}

// newRaft return a raft peer with the given config
func newRaft(c *Config) (*Raft, error) {
	if err := c.validate(); err != nil {
		return nil, fmt.Errorf("raft: invalid config: %w", err)
	}
	raftlog, err := newLog(c.Storage)
	if err != nil {
		return nil, fmt.Errorf("raft: load log: %w", err)
	}
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		return nil, fmt.Errorf("raft: initial state: %w", err)
	}
	r := &Raft{
		id:                        c.ID,
		Term:                      hs.Term,
		Vote:                      hs.Vote,
		RaftLog:                   raftlog,
		Prs:                       make(map[uint64]*Progress),
		State:                     StateFollower,
		votes:                     make(map[uint64]bool),
		heartbeatTimeout:          c.HeartbeatTick,
		electionTimeout:           c.ElectionTick,
		randomizedElectionTimeout: c.ElectionTick + rand.Intn(c.ElectionTick),
	}
	peers := c.peers
	if len(peers) == 0 {
		peers = cs.Nodes
	}
	for _, id := range peers {
		r.Prs[id] = &Progress{}
	}
	if !IsEmptyHardState(hs) && hs.Commit > raftlog.committed {
		raftlog.committed = min(hs.Commit, raftlog.LastIndex())
	}
	if c.Applied > 0 {
		raftlog.applied = c.Applied
	}
	for id := range r.Prs {
		r.Prs[id].Next = raftlog.LastIndex() + 1
	}
	return r, nil
}

// softState is the volatile part of this node's state.
func (r *Raft) softState() *SoftState {
	return &SoftState{Lead: r.Lead, RaftState: r.State}
}

// hardState is the part of this node's state that has to survive a restart.
func (r *Raft) hardState() pb.HardState {
	return pb.HardState{Term: r.Term, Vote: r.Vote, Commit: r.RaftLog.committed}
}

// resetElectionTimer restarts the election clock with a fresh random timeout.
func (r *Raft) resetElectionTimer() {
	r.electionElapsed = 0
	if r.electionTimeout > 0 {
		r.randomizedElectionTimeout = r.electionTimeout + rand.Intn(r.electionTimeout)
	}
}

// appendEntry proposes one entry on the current term, as leader.
func (r *Raft) appendEntry(ent pb.Entry) {
	ent.Term = r.Term
	ent.Index = r.RaftLog.LastIndex() + 1
	r.RaftLog.append(ent)
	r.Prs[r.id].Match = ent.Index
	r.Prs[r.id].Next = ent.Index + 1
}

// sendAppend replicates the leader's log to one peer, starting where that peer
// is believed to be.
func (r *Raft) sendAppend(to uint64) bool {
	pr := r.Prs[to]
	prevIndex := pr.Next - 1
	prevTerm, err := r.RaftLog.Term(prevIndex)
	if err != nil {
		// The entry the follower would need is compacted away. Sending a
		// snapshot instead is not built here, so the follower waits for the
		// next append it can use.
		return false
	}
	ents := make([]*pb.Entry, 0, r.RaftLog.LastIndex()+1-pr.Next)
	for _, e := range r.RaftLog.slice(pr.Next, r.RaftLog.LastIndex()+1) {
		ent := e
		ents = append(ents, &ent)
	}
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppend,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		LogTerm: prevTerm,
		Index:   prevIndex,
		Entries: ents,
		Commit:  min(r.RaftLog.committed, prevIndex+uint64(len(ents))),
	})
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *Raft) sendHeartbeat(to uint64) {
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgHeartbeat,
		To:      to,
		From:    r.id,
		Term:    r.Term,
		Commit:  min(r.RaftLog.committed, r.Prs[to].Match),
	})
}

// tick advances the internal logical clock by a single tick.
func (r *Raft) tick() {
	switch r.State {
	case StateLeader:
		r.electionElapsed++
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.heartbeatTimeout {
			r.heartbeatElapsed = 0
			_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgBeat, From: r.id, To: r.id})
		}
		if r.electionElapsed >= r.electionTimeout {
			r.electionElapsed = 0
			// The leader itself counts toward quorum; peers must have answered
			// within the window for it to keep leadership.
			if (len(r.quorumAcks)+1)*2 <= len(r.Prs) {
				r.becomeFollower(r.Term, None)
				return
			}
			r.quorumAcks = make(map[uint64]bool)
		}
	case StateCandidate, StateFollower:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			_ = r.Step(pb.Message{MsgType: pb.MessageType_MsgHup, From: r.id, To: r.id})
		}
	}
}

// becomeFollower transform this peer's state to Follower
func (r *Raft) becomeFollower(term uint64, lead uint64) {
	r.State = StateFollower
	r.Term = term
	r.Lead = lead
	r.Vote = None
	r.resetElectionTimer()
	r.heartbeatElapsed = 0
	r.votes = make(map[uint64]bool)
	r.quorumAcks = make(map[uint64]bool)
}

// becomeCandidate transform this peer's state to candidate
func (r *Raft) becomeCandidate() {
	r.State = StateCandidate
	r.Term++
	r.Vote = r.id
	r.Lead = None
	r.resetElectionTimer()
	r.heartbeatElapsed = 0
	r.votes = map[uint64]bool{r.id: true}
	r.quorumAcks = make(map[uint64]bool)
}

// campaign starts an election: this node becomes a candidate, votes for
// itself, and asks every other node for its vote.
func (r *Raft) campaign() {
	r.becomeCandidate()
	lastIndex := r.RaftLog.LastIndex()
	lastTerm, _ := r.RaftLog.Term(lastIndex)
	for id := range r.Prs {
		if id == r.id {
			continue
		}
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgRequestVote,
			To:      id,
			From:    r.id,
			Term:    r.Term,
			Index:   lastIndex,
			LogTerm: lastTerm,
		})
	}
	r.maybeCommit()
}

// becomeLeader transform this peer's state to leader
func (r *Raft) becomeLeader() {
	r.State = StateLeader
	r.Lead = r.id
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.quorumAcks = make(map[uint64]bool)
	last := r.RaftLog.LastIndex()
	for id := range r.Prs {
		r.Prs[id] = &Progress{Next: last + 1}
	}
	r.Prs[r.id].Match = last
	// A no-op on the new term commits everything before it, which is what makes
	// an earlier term's entries safe to apply.
	r.appendEntry(pb.Entry{})
	// A single-node cluster has a quorum of one, so its no-op commits here.
	r.maybeCommit()
	for id := range r.Prs {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

// Step the entrance of handle message, see `MessageType`
// on `eraftpb.proto` for what msgs should be handled
func (r *Raft) Step(m pb.Message) error {
	if m.Term > r.Term {
		lead := None
		if m.MsgType == pb.MessageType_MsgAppend || m.MsgType == pb.MessageType_MsgHeartbeat ||
			m.MsgType == pb.MessageType_MsgSnapshot {
			lead = m.From
		}
		r.becomeFollower(m.Term, lead)
	}
	switch m.MsgType {
	case pb.MessageType_MsgHup:
		if r.State != StateLeader {
			r.campaign()
		}
	case pb.MessageType_MsgBeat:
		if r.State == StateLeader {
			for id := range r.Prs {
				if id != r.id {
					r.sendHeartbeat(id)
				}
			}
		}
	case pb.MessageType_MsgPropose:
		if r.State != StateLeader || len(m.Entries) == 0 {
			return ErrProposalDropped
		}
		for _, ent := range m.Entries {
			r.appendEntry(*ent)
		}
		r.maybeCommit()
		for id := range r.Prs {
			if id != r.id {
				r.sendAppend(id)
			}
		}
	case pb.MessageType_MsgRequestVote:
		r.handleVote(m)
	case pb.MessageType_MsgRequestVoteResponse:
		if r.State == StateCandidate && m.Term == r.Term {
			r.votes[m.From] = !m.Reject
			if !r.maybeCommit() {
				r.abandonElectionIfLost()
			}
		}
	case pb.MessageType_MsgAppend:
		if m.Term < r.Term {
			r.rejectAppend(m)
			return nil
		}
		if r.State != StateFollower {
			r.becomeFollower(m.Term, m.From)
		}
		r.handleAppendEntries(m)
	case pb.MessageType_MsgHeartbeat:
		if m.Term < r.Term {
			r.msgs = append(r.msgs, pb.Message{
				MsgType: pb.MessageType_MsgHeartbeatResponse,
				To:      m.From,
				From:    r.id,
				Term:    r.Term,
				Reject:  true,
			})
			return nil
		}
		if r.State != StateFollower {
			r.becomeFollower(m.Term, m.From)
		}
		r.handleHeartbeat(m)
	case pb.MessageType_MsgAppendResponse:
		if r.State != StateLeader || m.Term < r.Term {
			return nil
		}
		if m.Term == r.Term {
			r.quorumAcks[m.From] = true
		}
		r.handleAppendResponse(m)
	case pb.MessageType_MsgHeartbeatResponse:
		if r.State != StateLeader || m.Term < r.Term {
			return nil
		}
		if m.Term == r.Term {
			r.quorumAcks[m.From] = true
		}
		if m.Reject || r.Prs[m.From].Match < r.RaftLog.LastIndex() {
			r.sendAppend(m.From)
		}
	}
	return nil
}

// abandonElectionIfLost steps a candidate back down once enough peers have
// refused it that it cannot reach a quorum, so the cluster settles instead of
// retrying an election it has already lost.
func (r *Raft) abandonElectionIfLost() {
	if r.State != StateCandidate {
		return
	}
	rejections := 0
	for _, granted := range r.votes {
		if !granted {
			rejections++
		}
	}
	if rejections*2 > len(r.Prs) {
		r.becomeFollower(r.Term, None)
	}
}

// handleVote grants a vote to a candidate whose log is at least as up to date
// as this node's, and only once per term.
func (r *Raft) handleVote(m pb.Message) {
	grant := false
	if m.Term == r.Term && r.State != StateLeader {
		lastIndex := r.RaftLog.LastIndex()
		lastTerm, _ := r.RaftLog.Term(lastIndex)
		upToDate := m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= lastIndex)
		if (r.Vote == None || r.Vote == m.From) && upToDate {
			r.Vote = m.From
			r.electionElapsed = 0
			grant = true
		}
	}
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgRequestVoteResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Reject:  !grant,
	})
}

// rejectAppend tells a stale leader that this node is on a newer term.
func (r *Raft) rejectAppend(m pb.Message) {
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Index:   m.Index,
		Reject:  true,
	})
}

// maybeCommit advances the commit index to the highest entry a quorum has, and
// only for an entry of the current term.
func (r *Raft) maybeCommit() bool {
	if r.State == StateCandidate {
		votes := 0
		for _, v := range r.votes {
			if v {
				votes++
			}
		}
		if votes*2 > len(r.Prs) {
			r.becomeLeader()
		}
		return false
	}
	if r.State != StateLeader {
		return false
	}
	matches := make([]uint64, 0, len(r.Prs))
	for _, pr := range r.Prs {
		matches = append(matches, pr.Match)
	}
	// Sort ascending and take the entry half the cluster has: for 2 peers that
	// is the second-highest, for 3 the middle, for 4 the third-highest.
	sort.Slice(matches, func(i, j int) bool { return matches[i] < matches[j] })
	n := matches[(len(matches)-1)/2]
	if n > r.RaftLog.committed {
		if term, err := r.RaftLog.Term(n); err == nil && term == r.Term {
			r.RaftLog.committed = n
			return true
		}
	}
	return false
}

// bcastAppend tells every follower where the leader's log now ends, and what
// the leader has committed, so their commit index moves with it.
func (r *Raft) bcastAppend() {
	for id := range r.Prs {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

// handleAppendResponse moves a follower's progress forward, or backs it up one
// entry at a time when the follower rejected the append.
func (r *Raft) handleAppendResponse(m pb.Message) {
	pr := r.Prs[m.From]
	if pr == nil {
		return
	}
	if m.Reject {
		if m.Index+1 < pr.Next {
			pr.Next = m.Index + 1
		} else if pr.Next > 1 {
			pr.Next--
		}
		r.sendAppend(m.From)
		return
	}
	// A follower cannot have accepted entries the leader does not have.
	ack := min(m.Index, r.RaftLog.LastIndex())
	if ack > pr.Match {
		pr.Match = ack
	}
	if m.Index+1 > pr.Next {
		pr.Next = m.Index + 1
	}
	if r.maybeCommit() {
		r.bcastAppend()
	}
}

// handleAppendEntries handle AppendEntries RPC request
func (r *Raft) handleAppendEntries(m pb.Message) {
	r.electionElapsed = 0
	r.Lead = m.From
	r.resetElectionTimer()
	if m.Index < r.RaftLog.committed {
		// Already committed past this point, so the leader is behind.
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Index:   r.RaftLog.committed,
		})
		return
	}
	term, err := r.RaftLog.Term(m.Index)
	if err != nil || term != m.LogTerm {
		r.msgs = append(r.msgs, pb.Message{
			MsgType: pb.MessageType_MsgAppendResponse,
			To:      m.From,
			From:    r.id,
			Term:    r.Term,
			Index:   m.Index,
			Reject:  true,
		})
		return
	}
	for _, e := range m.Entries {
		r.RaftLog.append(*e)
	}
	last := m.Index + uint64(len(m.Entries))
	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, last)
	}
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgAppendResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
		Index:   last,
	})
}

// handleHeartbeat handle Heartbeat RPC request
func (r *Raft) handleHeartbeat(m pb.Message) {
	r.resetElectionTimer()
	r.Lead = m.From
	if m.Commit > r.RaftLog.committed {
		r.RaftLog.committed = min(m.Commit, r.RaftLog.LastIndex())
	}
	r.msgs = append(r.msgs, pb.Message{
		MsgType: pb.MessageType_MsgHeartbeatResponse,
		To:      m.From,
		From:    r.id,
		Term:    r.Term,
	})
}

// handleSnapshot handle Snapshot RPC request
func (r *Raft) handleSnapshot(m pb.Message) {
	// Your Code Here (2C).
}

// addNode add a new node to raft group
func (r *Raft) addNode(id uint64) {
	if _, ok := r.Prs[id]; ok {
		return
	}
	r.Prs[id] = &Progress{Next: r.RaftLog.LastIndex() + 1}
}

// removeNode remove a node from raft group
func (r *Raft) removeNode(id uint64) {
	if _, ok := r.Prs[id]; !ok {
		return
	}
	delete(r.Prs, id)
	if r.State == StateLeader {
		if r.maybeCommit() {
			r.bcastAppend()
		}
	}
}
