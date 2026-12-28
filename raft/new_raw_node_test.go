package raft

import (
	"errors"
	"testing"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
)

func mustNewLog(s Storage) *RaftLog {
	l, err := newLog(s)
	if err != nil {
		panic(err)
	}
	return l
}

func mustNewRaft(c *Config) *Raft {
	r, err := newRaft(c)
	if err != nil {
		panic(err)
	}
	return r
}

type entriesErrorStorage struct {
	*MemoryStorage
}

func (s *entriesErrorStorage) Entries(lo, hi uint64) ([]pb.Entry, error) {
	return nil, errors.New("entries read failed")
}

func TestNewRawNodeReturnsConfigAndStorageErrors(t *testing.T) {
	tests := []struct {
		name   string
		config *Config
	}{
		{
			name: "nil storage",
			config: &Config{
				ID:            1,
				ElectionTick:  10,
				HeartbeatTick: 1,
			},
		},
		{
			name: "zero id",
			config: &Config{
				ID:            0,
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       NewMemoryStorage(),
			},
		},
		{
			name: "election tick not greater than heartbeat",
			config: &Config{
				ID:            1,
				ElectionTick:  1,
				HeartbeatTick: 1,
				Storage:       NewMemoryStorage(),
			},
		},
		{
			name: "storage entries error",
			config: &Config{
				ID:            1,
				ElectionTick:  10,
				HeartbeatTick: 1,
				Storage:       &entriesErrorStorage{NewMemoryStorage()},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rn, err := NewRawNode(tt.config)
			if err == nil {
				t.Fatal("NewRawNode returned nil error")
			}
			if rn != nil {
				t.Fatalf("NewRawNode returned %#v alongside error", rn)
			}
		})
	}
}
