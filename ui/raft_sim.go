package main

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	pb "github.com/Tuhin-SnapD/tessera/proto/pkg/eraftpb"
	"github.com/Tuhin-SnapD/tessera/raft"
)

// peerStorage wraps raft.MemoryStorage so InitialState supplies the peer list
// without modifying the raft package (Config.peers is unexported).
type peerStorage struct {
	*raft.MemoryStorage
	peers []uint64
}

func (s *peerStorage) InitialState() (pb.HardState, pb.ConfState, error) {
	hs, _, err := s.MemoryStorage.InitialState()
	return hs, pb.ConfState{Nodes: s.peers}, err
}

func isEmptyHS(hs pb.HardState) bool {
	return hs.Term == 0 && hs.Vote == 0 && hs.Commit == 0
}

func shortMsgType(t pb.MessageType) string {
	switch t {
	case pb.MessageType_MsgHup:
		return "MsgHup"
	case pb.MessageType_MsgBeat:
		return "MsgBeat"
	case pb.MessageType_MsgPropose:
		return "MsgPropose"
	case pb.MessageType_MsgAppend:
		return "MsgApp"
	case pb.MessageType_MsgAppendResponse:
		return "MsgAppResp"
	case pb.MessageType_MsgRequestVote:
		return "MsgVote"
	case pb.MessageType_MsgRequestVoteResponse:
		return "MsgVoteResp"
	case pb.MessageType_MsgHeartbeat:
		return "MsgHB"
	case pb.MessageType_MsgHeartbeatResponse:
		return "MsgHBResp"
	case pb.MessageType_MsgSnapshot:
		return "MsgSnap"
	case pb.MessageType_MsgTransferLeader:
		return "MsgTransfer"
	case pb.MessageType_MsgTimeoutNow:
		return "MsgTimeoutNow"
	default:
		return t.String()
	}
}

func shortState(st raft.StateType) string {
	switch st {
	case raft.StateLeader:
		return "Leader"
	case raft.StateCandidate:
		return "Candidate"
	default:
		return "Follower"
	}
}

// LogEntryView represents one Raft log entry for the UI.
type LogEntryView struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	EntryType string `json:"entryType"`
	Data      string `json:"data"`
	Committed bool   `json:"committed"`
	Applied   bool   `json:"applied"`
	Divergent bool   `json:"divergent"`
}

// ProgressView mirrors raft.Progress for the leader's tracking table.
type ProgressView struct {
	ID    uint64 `json:"id"`
	Match uint64 `json:"match"`
	Next  uint64 `json:"next"`
}

// NodeView is the serialized state of one simulated node powered by raft.RawNode.
type NodeView struct {
	ID              uint64            `json:"id"`
	Alive           bool              `json:"alive"`
	State           string            `json:"state"`
	Term            uint64            `json:"term"`
	Vote            uint64            `json:"vote"`
	Lead            uint64            `json:"lead"`
	Commit          uint64            `json:"commit"`
	Applied         uint64            `json:"applied"`
	LastIndex       uint64            `json:"lastIndex"`
	Log             []LogEntryView    `json:"log"`
	Progress        []ProgressView    `json:"progress"`
	KVState         map[string]string `json:"kvState"`
	TicksSinceStart int               `json:"ticksSinceStart"`
}

// WireMessage is an eraftpb.Message moving through the virtual network.
type WireMessage struct {
	ID         uint64  `json:"id"`
	Tick       uint64  `json:"tick"`
	Timestamp  string  `json:"timestamp"`
	From       uint64  `json:"from"`
	To         uint64  `json:"to"`
	Type       string  `json:"type"`
	Term       uint64  `json:"term"`
	Index      uint64  `json:"index"`
	LogTerm    uint64  `json:"logTerm"`
	Commit     uint64  `json:"commit"`
	EntryCount int     `json:"entryCount"`
	Reject     bool    `json:"reject"`
	Status     string  `json:"status"` // "in-flight", "delivered", "dropped", "partitioned", "target-down"
	Progress   float64 `json:"progress"`
	raw        pb.Message
}

// ReadyRecord captures one real RawNode.Ready() / Advance() cycle.
type ReadyRecord struct {
	ID               uint64   `json:"id"`
	Tick             uint64   `json:"tick"`
	NodeID           uint64   `json:"nodeId"`
	SoftState        string   `json:"softState,omitempty"`
	HardState        string   `json:"hardState,omitempty"`
	Entries          []string `json:"entries,omitempty"`
	CommittedEntries []string `json:"committedEntries,omitempty"`
	Messages         []string `json:"messages,omitempty"`
}

type simNode struct {
	id      uint64
	alive   bool
	rn      *raft.RawNode
	storage *peerStorage
	hs      pb.HardState
	applied uint64
	kvState map[string]string
}

// RaftSim hosts a real multi-node cluster of tessera raft.RawNode instances
// connected over an inspectable virtual network.
type RaftSim struct {
	mu            sync.Mutex
	peers         []uint64
	nodes         map[uint64]*simNode
	partitions    map[string]bool // "a-b" where a < b means link severed
	inFlight      []*WireMessage
	msgLog        []WireMessage
	readyLog      []ReadyRecord
	tickCount     uint64
	nextMsgID     uint64
	nextReadyID   uint64
	autoRunning   bool
	autoDeliver   bool
	tickMs        int
	dropRate      int // 0..50 percent
	syncToLiveKV  bool
	kvClient      *KVClient
	syncedApplied uint64
	rng           *rand.Rand
	stopCh        chan struct{}
}

func NewRaftSim(nodeCount int, kv *KVClient) (*RaftSim, error) {
	s := &RaftSim{
		kvClient:    kv,
		autoRunning: true,
		autoDeliver: true,
		tickMs:      350,
		dropRate:    0,
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
		stopCh:      make(chan struct{}),
	}
	if err := s.resetLocked(nodeCount); err != nil {
		return nil, err
	}
	go s.loop()
	return s, nil
}

func linkKey(a, b uint64) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("%d-%d", a, b)
}

func (s *RaftSim) newNode(id uint64, peers []uint64, storage *peerStorage, applied uint64, kvState map[string]string) (*simNode, error) {
	if storage == nil {
		pCopy := make([]uint64, len(peers))
		copy(pCopy, peers)
		storage = &peerStorage{
			MemoryStorage: raft.NewMemoryStorage(),
			peers:         pCopy,
		}
	}
	cfg := &raft.Config{
		ID:            id,
		ElectionTick:  10,
		HeartbeatTick: 3,
		Storage:       storage,
		Applied:       applied,
	}
	rn, err := raft.NewRawNode(cfg)
	if err != nil {
		return nil, fmt.Errorf("node %d: %w", id, err)
	}
	hs, _, _ := storage.InitialState()
	if kvState == nil {
		kvState = make(map[string]string)
	}
	return &simNode{
		id:      id,
		alive:   true,
		rn:      rn,
		storage: storage,
		hs:      hs,
		applied: applied,
		kvState: kvState,
	}, nil
}

func (s *RaftSim) resetLocked(nodeCount int) error {
	if nodeCount != 3 && nodeCount != 5 {
		nodeCount = 5
	}
	s.peers = make([]uint64, 0, nodeCount)
	for i := 1; i <= nodeCount; i++ {
		s.peers = append(s.peers, uint64(i))
	}
	s.nodes = make(map[uint64]*simNode, nodeCount)
	s.partitions = make(map[string]bool)
	s.inFlight = nil
	s.msgLog = make([]WireMessage, 0, 200)
	s.readyLog = make([]ReadyRecord, 0, 120)
	s.tickCount = 0
	s.syncedApplied = 0
	for _, id := range s.peers {
		n, err := s.newNode(id, s.peers, nil, 0, nil)
		if err != nil {
			return err
		}
		s.nodes[id] = n
	}
	return nil
}

func (s *RaftSim) Reset(nodeCount int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resetLocked(nodeCount)
}

func (s *RaftSim) Close() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
}

func (s *RaftSim) loop() {
	for {
		s.mu.Lock()
		running := s.autoRunning
		interval := s.tickMs
		s.mu.Unlock()

		if interval < 80 {
			interval = 80
		}
		select {
		case <-s.stopCh:
			return
		case <-time.After(time.Duration(interval) * time.Millisecond):
			if running {
				s.mu.Lock()
				s.tickLocked()
				if s.autoDeliver {
					s.deliverAllLocked()
				}
				s.mu.Unlock()
			}
		}
	}
}

func (s *RaftSim) drainReadyLocked(n *simNode) {
	if !n.alive || !n.rn.HasReady() {
		return
	}
	rd := n.rn.Ready()

	rec := ReadyRecord{
		Tick:   s.tickCount,
		NodeID: n.id,
	}
	if rd.SoftState != nil {
		rec.SoftState = fmt.Sprintf("Lead=%d State=%s", rd.SoftState.Lead, shortState(rd.SoftState.RaftState))
	}
	if !isEmptyHS(rd.HardState) {
		n.hs = rd.HardState
		_ = n.storage.SetHardState(rd.HardState)
		rec.HardState = fmt.Sprintf("Term=%d Vote=%d Commit=%d", rd.HardState.Term, rd.HardState.Vote, rd.HardState.Commit)
	}
	if len(rd.Entries) > 0 {
		if err := n.storage.Append(rd.Entries); err != nil {
			// Guard against any unexpected index jump in demo mode.
			rec.Entries = append(rec.Entries, fmt.Sprintf("append-err: %v", err))
		} else {
			for _, e := range rd.Entries {
				label := "noop"
				if len(e.Data) > 0 {
					label = string(e.Data)
				}
				rec.Entries = append(rec.Entries, fmt.Sprintf("#%d T%d %s", e.Index, e.Term, label))
			}
		}
	}
	if len(rd.CommittedEntries) > 0 {
		for _, e := range rd.CommittedEntries {
			label := "noop"
			if len(e.Data) > 0 {
				label = string(e.Data)
				s.applyToKV(n, label)
			}
			n.applied = e.Index
			rec.CommittedEntries = append(rec.CommittedEntries, fmt.Sprintf("#%d T%d %s", e.Index, e.Term, label))
			if s.syncToLiveKV && len(e.Data) > 0 && e.Index > s.syncedApplied && s.kvClient != nil {
				s.syncedApplied = e.Index
				s.mirrorCommandAsync(label)
			}
		}
	}
	for _, m := range rd.Messages {
		s.enqueueMessageLocked(m)
		rec.Messages = append(rec.Messages, fmt.Sprintf("%s %d→%d T%d idx=%d", shortMsgType(m.MsgType), m.From, m.To, m.Term, m.Index))
	}

	n.rn.Advance(rd)

	s.nextReadyID++
	rec.ID = s.nextReadyID
	s.readyLog = append(s.readyLog, rec)
	if len(s.readyLog) > 120 {
		s.readyLog = s.readyLog[len(s.readyLog)-120:]
	}
}

func (s *RaftSim) applyToKV(n *simNode, cmd string) {
	parts := strings.Fields(cmd)
	if len(parts) == 0 {
		return
	}
	switch strings.ToUpper(parts[0]) {
	case "PUT", "SET":
		rest := strings.TrimSpace(cmd[len(parts[0]):])
		if eq := strings.IndexByte(rest, '='); eq > 0 {
			n.kvState[strings.TrimSpace(rest[:eq])] = strings.TrimSpace(rest[eq+1:])
		} else if len(parts) >= 3 {
			n.kvState[parts[1]] = strings.Join(parts[2:], " ")
		}
	case "DEL", "DELETE":
		if len(parts) >= 2 {
			delete(n.kvState, parts[1])
		}
	}
}

func (s *RaftSim) mirrorCommandAsync(cmd string) {
	go func() {
		parts := strings.Fields(cmd)
		if len(parts) == 0 {
			return
		}
		switch strings.ToUpper(parts[0]) {
		case "PUT", "SET":
			rest := strings.TrimSpace(cmd[len(parts[0]):])
			if eq := strings.IndexByte(rest, '='); eq > 0 {
				k := strings.TrimSpace(rest[:eq])
				v := strings.TrimSpace(rest[eq+1:])
				_, _, _ = s.kvClient.RawPut("default", []byte(k), []byte(v))
			} else if len(parts) >= 3 {
				_, _, _ = s.kvClient.RawPut("default", []byte(parts[1]), []byte(strings.Join(parts[2:], " ")))
			}
		case "DEL", "DELETE":
			if len(parts) >= 2 {
				_, _, _ = s.kvClient.RawDelete("default", []byte(parts[1]))
			}
		}
	}()
}

func (s *RaftSim) enqueueMessageLocked(m pb.Message) {
	s.nextMsgID++
	wm := &WireMessage{
		ID:         s.nextMsgID,
		Tick:       s.tickCount,
		Timestamp:  time.Now().Format("15:04:05.000"),
		From:       m.From,
		To:         m.To,
		Type:       shortMsgType(m.MsgType),
		Term:       m.Term,
		Index:      m.Index,
		LogTerm:    m.LogTerm,
		Commit:     m.Commit,
		EntryCount: len(m.Entries),
		Reject:     m.Reject,
		Status:     "in-flight",
		raw:        m,
	}
	s.inFlight = append(s.inFlight, wm)
}

func (s *RaftSim) recordMsgLocked(wm WireMessage) {
	s.msgLog = append(s.msgLog, wm)
	if len(s.msgLog) > 200 {
		s.msgLog = s.msgLog[len(s.msgLog)-200:]
	}
}

func (s *RaftSim) deliverOneLocked() bool {
	if len(s.inFlight) == 0 {
		return false
	}
	wm := s.inFlight[0]
	s.inFlight = s.inFlight[1:]

	target := s.nodes[wm.To]
	if target == nil || !target.alive {
		wm.Status = "target-down"
		s.recordMsgLocked(*wm)
		return true
	}
	if s.partitions[linkKey(wm.From, wm.To)] {
		wm.Status = "partitioned"
		s.recordMsgLocked(*wm)
		return true
	}
	if s.dropRate > 0 && s.rng.Intn(100) < s.dropRate {
		wm.Status = "dropped"
		s.recordMsgLocked(*wm)
		return true
	}

	_ = target.rn.Step(wm.raw)
	wm.Status = "delivered"
	s.recordMsgLocked(*wm)
	s.drainReadyLocked(target)
	return true
}

func (s *RaftSim) deliverAllLocked() {
	// Bound cascade iterations so a bad loop cannot freeze the server.
	for i := 0; i < 64 && len(s.inFlight) > 0; i++ {
		s.deliverOneLocked()
	}
}

func (s *RaftSim) tickLocked() {
	s.tickCount++
	for _, id := range s.peers {
		n := s.nodes[id]
		if !n.alive {
			continue
		}
		n.rn.Tick()
		s.drainReadyLocked(n)
	}
}

func (s *RaftSim) Tick(steps int) {
	if steps <= 0 {
		steps = 1
	}
	if steps > 20 {
		steps = 20
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i < steps; i++ {
		s.tickLocked()
		if s.autoDeliver {
			s.deliverAllLocked()
		}
	}
}

func (s *RaftSim) DeliverNext() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deliverOneLocked()
}

func (s *RaftSim) DeliverAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliverAllLocked()
}

func (s *RaftSim) Campaign(nodeID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[nodeID]
	if !ok {
		return fmt.Errorf("unknown node %d", nodeID)
	}
	if !n.alive {
		return fmt.Errorf("node %d is down", nodeID)
	}
	if err := n.rn.Campaign(); err != nil {
		return err
	}
	s.drainReadyLocked(n)
	if s.autoDeliver {
		s.deliverAllLocked()
	}
	return nil
}

func (s *RaftSim) Propose(nodeID uint64, cmd string) error {
	cmd = strings.TrimSpace(cmd)
	if cmd == "" {
		return fmt.Errorf("command cannot be empty")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if nodeID == 0 {
		// Default to highest-term leader.
		var bestTerm uint64
		for _, id := range s.peers {
			n := s.nodes[id]
			if n.alive && n.rn.Raft.State == raft.StateLeader && n.rn.Raft.Term >= bestTerm {
				bestTerm = n.rn.Raft.Term
				nodeID = id
			}
		}
	}
	n, ok := s.nodes[nodeID]
	if !ok {
		return fmt.Errorf("no leader available (pick a node explicitly or wait for election)")
	}
	if !n.alive {
		return fmt.Errorf("node %d is down", nodeID)
	}
	err := n.rn.Propose([]byte(cmd))
	s.drainReadyLocked(n)
	if s.autoDeliver {
		s.deliverAllLocked()
	}
	return err
}

func (s *RaftSim) TransferLeader(targetID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range s.peers {
		n := s.nodes[id]
		if n.alive && n.rn.Raft.State == raft.StateLeader {
			n.rn.TransferLeader(targetID)
			s.drainReadyLocked(n)
			if s.autoDeliver {
				s.deliverAllLocked()
			}
			return nil
		}
	}
	return fmt.Errorf("no active leader")
}

func (s *RaftSim) ToggleAlive(nodeID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[nodeID]
	if !ok {
		return fmt.Errorf("unknown node %d", nodeID)
	}
	if n.alive {
		n.alive = false
	} else {
		// Restart the RawNode from its persisted MemoryStorage + Applied index.
		restarted, err := s.newNode(n.id, s.peers, n.storage, n.applied, n.kvState)
		if err != nil {
			return err
		}
		s.nodes[nodeID] = restarted
	}
	return nil
}

func (s *RaftSim) ToggleLink(a, b uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := linkKey(a, b)
	if s.partitions[k] {
		delete(s.partitions, k)
	} else {
		s.partitions[k] = true
	}
}

func (s *RaftSim) IsolateNode(nodeID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	allCut := true
	for _, p := range s.peers {
		if p != nodeID && !s.partitions[linkKey(nodeID, p)] {
			allCut = false
			break
		}
	}
	for _, p := range s.peers {
		if p == nodeID {
			continue
		}
		k := linkKey(nodeID, p)
		if allCut {
			delete(s.partitions, k)
		} else {
			s.partitions[k] = true
		}
	}
}

func (s *RaftSim) HealAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.partitions = make(map[string]bool)
}

func (s *RaftSim) SetOptions(autoRunning, autoDeliver *bool, tickMs, dropRate *int, syncKV *bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if autoRunning != nil {
		s.autoRunning = *autoRunning
	}
	if autoDeliver != nil {
		s.autoDeliver = *autoDeliver
	}
	if tickMs != nil {
		if *tickMs < 80 {
			*tickMs = 80
		}
		if *tickMs > 2000 {
			*tickMs = 2000
		}
		s.tickMs = *tickMs
	}
	if dropRate != nil {
		if *dropRate < 0 {
			*dropRate = 0
		}
		if *dropRate > 50 {
			*dropRate = 50
		}
		s.dropRate = *dropRate
	}
	if syncKV != nil {
		s.syncToLiveKV = *syncKV
	}
}

// RunScenario triggers one of the README's signature consensus scenarios on the real RawNodes.
func (s *RaftSim) RunScenario(name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch name {
	case "split-brain":
		// Ensure we have a leader first.
		var leaderID uint64
		for _, id := range s.peers {
			if s.nodes[id].alive && s.nodes[id].rn.Raft.State == raft.StateLeader {
				leaderID = id
				break
			}
		}
		if leaderID == 0 {
			// Elect node 1 cleanly.
			_ = s.nodes[1].rn.Campaign()
			s.drainReadyLocked(s.nodes[1])
			s.deliverAllLocked()
			leaderID = 1
		}
		// Form minority group [leaderID, partner] vs majority rest.
		var minority []uint64
		minority = append(minority, leaderID)
		if len(s.peers) >= 5 {
			for _, id := range s.peers {
				if id != leaderID {
					minority = append(minority, id)
					break
				}
			}
		}
		inMinority := map[uint64]bool{}
		for _, id := range minority {
			inMinority[id] = true
		}
		s.partitions = make(map[string]bool)
		for _, a := range s.peers {
			for _, b := range s.peers {
				if a < b && inMinority[a] != inMinority[b] {
					s.partitions[linkKey(a, b)] = true
				}
			}
		}
		// Propose a stale write on the minority leader (cannot reach quorum!).
		_ = s.nodes[leaderID].rn.Propose([]byte("PUT stale=minority"))
		s.drainReadyLocked(s.nodes[leaderID])
		s.deliverAllLocked()
		return fmt.Sprintf("Partitioned minority %v from majority; proposed 'PUT stale=minority' on old leader N%d. Wait for majority to elect a new leader, propose there, then click Heal All to watch log repair!", minority, leaderID), nil

	case "leader-crash":
		for _, id := range s.peers {
			if s.nodes[id].alive && s.nodes[id].rn.Raft.State == raft.StateLeader {
				s.nodes[id].alive = false
				return fmt.Sprintf("Crashed leader N%d. Remaining %d nodes will elect a new leader automatically.", id, len(s.peers)-1), nil
			}
		}
		return "No leader active right now — wait a few ticks or click Campaign on a node.", nil

	case "packet-loss":
		if s.dropRate == 0 {
			s.dropRate = 20
			return "Packet loss enabled (20% random drops). Watch elections & replication recover under unreliable links.", nil
		}
		s.dropRate = 0
		return "Packet loss disabled (0%).", nil

	default:
		return "", fmt.Errorf("unknown scenario: %s", name)
	}
}

func (s *RaftSim) Snapshot() map[string]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Determine reference log (highest-term live leader, else highest committed index)
	// strictly for highlighting divergent uncommitted entries in the UI.
	var refNode *simNode
	for _, id := range s.peers {
		n := s.nodes[id]
		if n.alive && n.rn.Raft.State == raft.StateLeader {
			if refNode == nil || n.rn.Raft.Term > refNode.rn.Raft.Term {
				refNode = n
			}
		}
	}
	if refNode == nil {
		for _, id := range s.peers {
			n := s.nodes[id]
			if refNode == nil || n.hs.Commit > refNode.hs.Commit {
				refNode = n
			}
		}
	}
	refTerms := map[uint64]uint64{}
	if refNode != nil {
		first, _ := refNode.storage.FirstIndex()
		last, _ := refNode.storage.LastIndex()
		if last >= first {
			ents, _ := refNode.storage.Entries(first, last+1)
			for _, e := range ents {
				refTerms[e.Index] = e.Term
			}
		}
	}

	nodes := make([]NodeView, 0, len(s.peers))
	var currentLeader uint64
	var maxTerm uint64
	for _, id := range s.peers {
		n := s.nodes[id]
		first, _ := n.storage.FirstIndex()
		last, _ := n.storage.LastIndex()
		logViews := make([]LogEntryView, 0)
		if last >= first {
			ents, _ := n.storage.Entries(first, last+1)
			for _, e := range ents {
				data := string(e.Data)
				entryType := "data"
				if len(e.Data) == 0 {
					entryType = "noop"
					data = "no-op"
				}
				if e.EntryType == pb.EntryType_EntryConfChange {
					entryType = "conf"
				}
				refT, hasRef := refTerms[e.Index]
				divergent := hasRef && refT != e.Term
				logViews = append(logViews, LogEntryView{
					Index:     e.Index,
					Term:      e.Term,
					EntryType: entryType,
					Data:      data,
					Committed: e.Index <= n.hs.Commit,
					Applied:   e.Index <= n.applied,
					Divergent: divergent,
				})
			}
		}

		prs := make([]ProgressView, 0)
		if n.alive && n.rn.Raft.State == raft.StateLeader {
			currentLeader = id
			for pid, pr := range n.rn.GetProgress() {
				prs = append(prs, ProgressView{ID: pid, Match: pr.Match, Next: pr.Next})
			}
			sort.Slice(prs, func(i, j int) bool { return prs[i].ID < prs[j].ID })
		}
		if n.rn.Raft.Term > maxTerm {
			maxTerm = n.rn.Raft.Term
		}

		kvCopy := make(map[string]string, len(n.kvState))
		for k, v := range n.kvState {
			kvCopy[k] = v
		}

		nodes = append(nodes, NodeView{
			ID:        id,
			Alive:     n.alive,
			State:     shortState(n.rn.Raft.State),
			Term:      n.rn.Raft.Term,
			Vote:      n.rn.Raft.Vote,
			Lead:      n.rn.Raft.Lead,
			Commit:    n.hs.Commit,
			Applied:   n.applied,
			LastIndex: last,
			Log:       logViews,
			Progress:  prs,
			KVState:   kvCopy,
		})
	}

	linksCut := make([]string, 0, len(s.partitions))
	for k := range s.partitions {
		linksCut = append(linksCut, k)
	}
	sort.Strings(linksCut)

	inFlightView := make([]WireMessage, 0, len(s.inFlight))
	for _, wm := range s.inFlight {
		inFlightView = append(inFlightView, *wm)
	}

	msgLogRev := make([]WireMessage, len(s.msgLog))
	for i := range s.msgLog {
		msgLogRev[len(s.msgLog)-1-i] = s.msgLog[i]
	}
	if len(msgLogRev) > 60 {
		msgLogRev = msgLogRev[:60]
	}

	readyRev := make([]ReadyRecord, len(s.readyLog))
	for i := range s.readyLog {
		readyRev[len(s.readyLog)-1-i] = s.readyLog[i]
	}
	if len(readyRev) > 40 {
		readyRev = readyRev[:40]
	}

	return map[string]interface{}{
		"tick":         s.tickCount,
		"nodeCount":    len(s.peers),
		"leader":       currentLeader,
		"term":         maxTerm,
		"autoRunning":  s.autoRunning,
		"autoDeliver":  s.autoDeliver,
		"tickMs":       s.tickMs,
		"dropRate":     s.dropRate,
		"syncToLiveKV": s.syncToLiveKV,
		"linksCut":     linksCut,
		"nodes":        nodes,
		"inFlight":     inFlightView,
		"messages":     msgLogRev,
		"readyLog":     readyRev,
	}
}
