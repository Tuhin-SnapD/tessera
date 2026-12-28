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
	"fmt"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

// RaftLog manage the log entries, its struct look like:
//
//	snapshot/first.....applied....committed....stabled.....last
//	--------|------------------------------------------------|
//	                          log entries
//
// for simplify the RaftLog implement should manage all log entries
// that not truncated
type RaftLog struct {
	// storage contains all stable entries since the last snapshot.
	storage Storage

	// committed is the highest log position that is known to be in
	// stable storage on a quorum of nodes.
	committed uint64

	// applied is the highest log position that the application has
	// been instructed to apply to its state machine.
	// Invariant: applied <= committed
	applied uint64

	// log entries with index <= stabled are persisted to storage.
	// It is used to record the logs that are not persisted by storage yet.
	// Everytime handling `Ready`, the unstabled logs will be included.
	stabled uint64

	// all entries that have not yet compact.
	entries []pb.Entry

	// the incoming unstable snapshot, if any.
	// (Used in 2C)
	pendingSnapshot *pb.Snapshot

	// Your Data Here (2A).
	// firstIndex is the index of entries[0], which is a dummy entry standing
	// for the last entry of the snapshot (or index 0 when there is none).
	firstIndex uint64
}

// newLog returns log using the given storage. It recovers the log
// to the state that it just commits and applies the latest snapshot.
func newLog(storage Storage) (*RaftLog, error) {
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		return nil, fmt.Errorf("raft: first index: %w", err)
	}
	lastIndex, err := storage.LastIndex()
	if err != nil {
		return nil, fmt.Errorf("raft: last index: %w", err)
	}
	ents, err := storage.Entries(firstIndex, lastIndex+1)
	if err != nil {
		return nil, fmt.Errorf("raft: entries: %w", err)
	}
	// The dummy entry carries the term of the entry just before the first one
	// in storage, which is the snapshot's last entry (or term 0 at the start).
	term, err := storage.Term(firstIndex - 1)
	if err != nil {
		return nil, fmt.Errorf("raft: term: %w", err)
	}
	entries := make([]pb.Entry, 0, len(ents)+1)
	entries = append(entries, pb.Entry{Index: firstIndex - 1, Term: term})
	entries = append(entries, ents...)
	return &RaftLog{
		storage:    storage,
		entries:    entries,
		firstIndex: firstIndex - 1,
		stabled:    lastIndex,
		committed:  firstIndex - 1,
		applied:    firstIndex - 1,
	}, nil
}

// first returns the index of the dummy entry, one before the oldest live entry.
func (l *RaftLog) first() uint64 { return l.entries[0].Index }

// last returns the index of the newest entry in memory.
func (l *RaftLog) last() uint64 { return l.entries[len(l.entries)-1].Index }

// slice returns the entries with lo <= index < hi. Callers keep the range
// inside what is in memory.
func (l *RaftLog) slice(lo, hi uint64) []pb.Entry {
	if lo >= hi {
		return nil
	}
	return l.entries[lo-l.first() : hi-l.first()]
}

// append adds entries, truncating any suffix that conflicts with them, which
// is how a follower repairs a log that diverged from the leader's.
func (l *RaftLog) append(ents ...pb.Entry) {
	for _, e := range ents {
		if e.Index <= l.last() {
			if t, err := l.Term(e.Index); err == nil && t != e.Term {
				l.entries = l.entries[:e.Index-l.first()]
				// Entries from here on were persisted, but they are being
				// replaced, so they have to be reported as unstable again.
				if l.stabled >= e.Index {
					l.stabled = e.Index - 1
				}
			}
		}
		if e.Index > l.last() {
			l.entries = append(l.entries, e)
		}
	}
}

// We need to compact the log entries in some point of time like
// storage compact stabled log entries prevent the log entries
// grow unlimitedly in memory
func (l *RaftLog) maybeCompact() {
	// Compaction needs snapshots, which this build does not implement yet.
}

// allEntries return all the entries not compacted.
// note, exclude any dummy entries from the return value.
// note, this is one of the test stub functions you need to implement.
func (l *RaftLog) allEntries() []pb.Entry {
	return l.entries[1:]
}

// unstableEntries return all the unstable entries
func (l *RaftLog) unstableEntries() []pb.Entry {
	lo := l.stabled + 1
	if lo < l.first()+1 {
		lo = l.first() + 1
	}
	if lo > l.last()+1 {
		lo = l.last() + 1
	}
	return l.entries[lo-l.first():]
}

// nextEnts returns all the committed but not applied entries
func (l *RaftLog) nextEnts() (ents []pb.Entry) {
	lo := max(l.applied+1, l.first()+1)
	if lo > l.committed {
		return nil
	}
	return l.slice(lo, l.committed+1)
}

// LastIndex return the last index of the log entries
func (l *RaftLog) LastIndex() uint64 {
	return l.last()
}

// Term return the term of the entry in the given index
func (l *RaftLog) Term(i uint64) (uint64, error) {
	if i == l.first() {
		return l.entries[0].Term, nil
	}
	if i < l.first() {
		return l.storage.Term(i)
	}
	if i > l.last() {
		return 0, ErrUnavailable
	}
	return l.entries[i-l.first()].Term, nil
}
