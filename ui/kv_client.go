package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Tuhin-SnapD/tessera/kv/util/engine_util"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/coprocessor"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/kvrpcpb"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/tinykvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// RPCEvent records a single live gRPC call sent to the tessera server.
type RPCEvent struct {
	ID        uint64  `json:"id"`
	Timestamp string  `json:"timestamp"`
	Method    string  `json:"method"`
	CF        string  `json:"cf,omitempty"`
	Key       string  `json:"key,omitempty"`
	Status    string  `json:"status"`
	LatencyMs float64 `json:"latencyMs"`
	Bytes     int     `json:"bytes"`
	Detail    string  `json:"detail,omitempty"`
	Grpcurl   string  `json:"grpcurl,omitempty"`
}

// KVEntry is a decoded key-value pair returned from RawScan/RawGet.
type KVEntry struct {
	CF        string `json:"cf"`
	KeyUTF8   string `json:"keyUtf8"`
	KeyHex    string `json:"keyHex"`
	KeyB64    string `json:"keyB64"`
	ValUTF8   string `json:"valUtf8"`
	ValHex    string `json:"valHex"`
	ValB64    string `json:"valB64"`
	KeyValid  bool   `json:"keyValid"`
	ValValid  bool   `json:"valValid"`
	KeyBytes  int    `json:"keyBytes"`
	ValBytes  int    `json:"valBytes"`
	BadgerKey string `json:"badgerKey"`
}

// KVClient wraps a live gRPC connection to tinykvpb.TinyKvClient.
type KVClient struct {
	mu      sync.Mutex
	addr    string
	conn    *grpc.ClientConn
	client  tinykvpb.TinyKvClient
	nextID  uint64
	history []RPCEvent
}

func NewKVClient(addr string) *KVClient {
	c := &KVClient{
		addr:    addr,
		history: make([]RPCEvent, 0, 100),
	}
	_ = c.connect(addr)
	return c
}

func (c *KVClient) connect(addr string) error {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
		c.client = nil
	}
	c.addr = addr
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, addr, grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		// Fall back to non-blocking dial so the UI can come up even if the server starts later.
		conn2, err2 := grpc.Dial(addr, grpc.WithInsecure())
		if err2 != nil {
			return err2
		}
		c.conn = conn2
		c.client = tinykvpb.NewTinyKvClient(conn2)
		return err
	}
	c.conn = conn
	c.client = tinykvpb.NewTinyKvClient(conn)
	return nil
}

func (c *KVClient) Reconnect(addr string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connect(addr)
}

func (c *KVClient) ensureClient() (tinykvpb.TinyKvClient, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client == nil {
		if err := c.connect(c.addr); err != nil {
			return nil, c.addr, err
		}
	}
	return c.client, c.addr, nil
}

func (c *KVClient) record(ev RPCEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	ev.ID = c.nextID
	ev.Timestamp = time.Now().Format("15:04:05.000")
	c.history = append(c.history, ev)
	if len(c.history) > 120 {
		c.history = c.history[len(c.history)-120:]
	}
}

func (c *KVClient) Status() map[string]interface{} {
	c.mu.Lock()
	addr := c.addr
	conn := c.conn
	client := c.client
	histCount := len(c.history)
	c.mu.Unlock()

	connected := false
	state := "DISCONNECTED"
	var latencyMs float64
	if conn != nil {
		state = conn.GetState().String()
		if conn.GetState() == connectivity.Ready || conn.GetState() == connectivity.Idle {
			if client != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				start := time.Now()
				_, err := client.RawGet(ctx, &kvrpcpb.RawGetRequest{
					Cf:  engine_util.CfDefault,
					Key: []byte("__tessera_ui_ping__"),
				})
				latencyMs = float64(time.Since(start).Microseconds()) / 1000.0
				cancel()
				if err == nil {
					connected = true
					state = "READY"
				} else {
					state = "UNAVAILABLE"
				}
			}
		}
	}

	return map[string]interface{}{
		"addr":      addr,
		"connected": connected,
		"state":     state,
		"latencyMs": latencyMs,
		"rpcCount":  histCount,
		"cfs":       engine_util.CFs,
	}
}

func (c *KVClient) History() []RPCEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]RPCEvent, len(c.history))
	for i := range c.history {
		out[len(c.history)-1-i] = c.history[i]
	}
	return out
}

func (c *KVClient) ClearHistory() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.history = c.history[:0]
}

func (c *KVClient) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
		c.client = nil
	}
}

func decodeBytes(s, encoding string) ([]byte, error) {
	switch encoding {
	case "hex":
		return hex.DecodeString(s)
	case "base64":
		return base64.StdEncoding.DecodeString(s)
	default:
		return []byte(s), nil
	}
}

func toKVEntry(cf string, key, val []byte) KVEntry {
	return KVEntry{
		CF:        cf,
		KeyUTF8:   string(key),
		KeyHex:    hex.EncodeToString(key),
		KeyB64:    base64.StdEncoding.EncodeToString(key),
		ValUTF8:   string(val),
		ValHex:    hex.EncodeToString(val),
		ValB64:    base64.StdEncoding.EncodeToString(val),
		KeyValid:  utf8.Valid(key),
		ValValid:  utf8.Valid(val),
		KeyBytes:  len(key),
		ValBytes:  len(val),
		BadgerKey: cf + "_" + string(key),
	}
}

func validCF(cf string) string {
	for _, allowed := range engine_util.CFs {
		if cf == allowed {
			return cf
		}
	}
	return engine_util.CfDefault
}

func (c *KVClient) RawGet(cf string, key []byte) (KVEntry, bool, float64, string, error) {
	cf = validCF(cf)
	client, addr, err := c.ensureClient()
	if err != nil {
		return KVEntry{}, false, 0, "", err
	}
	grpcurl := fmt.Sprintf(`grpcurl -plaintext -d '{"cf":"%s","key":"%s"}' %s tinykvpb.TinyKv/RawGet`,
		cf, base64.StdEncoding.EncodeToString(key), addr)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := client.RawGet(ctx, &kvrpcpb.RawGetRequest{Cf: cf, Key: key})
	lat := float64(time.Since(start).Microseconds()) / 1000.0

	if err != nil {
		c.record(RPCEvent{Method: "RawGet", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: err.Error(), Grpcurl: grpcurl})
		return KVEntry{}, false, lat, grpcurl, err
	}
	if resp.GetError() != "" {
		c.record(RPCEvent{Method: "RawGet", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: resp.GetError(), Grpcurl: grpcurl})
		return KVEntry{}, false, lat, grpcurl, fmt.Errorf(resp.GetError())
	}
	if resp.GetNotFound() {
		c.record(RPCEvent{Method: "RawGet", CF: cf, Key: string(key), Status: "NOT_FOUND", LatencyMs: lat, Bytes: len(key), Grpcurl: grpcurl})
		return KVEntry{}, true, lat, grpcurl, nil
	}
	val := resp.GetValue()
	c.record(RPCEvent{Method: "RawGet", CF: cf, Key: string(key), Status: "OK", LatencyMs: lat, Bytes: len(key) + len(val), Grpcurl: grpcurl})
	return toKVEntry(cf, key, val), false, lat, grpcurl, nil
}

func (c *KVClient) RawPut(cf string, key, val []byte) (float64, string, error) {
	cf = validCF(cf)
	client, addr, err := c.ensureClient()
	if err != nil {
		return 0, "", err
	}
	grpcurl := fmt.Sprintf(`grpcurl -plaintext -d '{"cf":"%s","key":"%s","value":"%s"}' %s tinykvpb.TinyKv/RawPut`,
		cf, base64.StdEncoding.EncodeToString(key), base64.StdEncoding.EncodeToString(val), addr)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := client.RawPut(ctx, &kvrpcpb.RawPutRequest{Cf: cf, Key: key, Value: val})
	lat := float64(time.Since(start).Microseconds()) / 1000.0

	if err != nil {
		c.record(RPCEvent{Method: "RawPut", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: err.Error(), Grpcurl: grpcurl})
		return lat, grpcurl, err
	}
	if resp.GetError() != "" {
		c.record(RPCEvent{Method: "RawPut", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: resp.GetError(), Grpcurl: grpcurl})
		return lat, grpcurl, fmt.Errorf(resp.GetError())
	}
	c.record(RPCEvent{Method: "RawPut", CF: cf, Key: string(key), Status: "OK", LatencyMs: lat, Bytes: len(key) + len(val), Detail: fmt.Sprintf("%dB value", len(val)), Grpcurl: grpcurl})
	return lat, grpcurl, nil
}

func (c *KVClient) RawDelete(cf string, key []byte) (float64, string, error) {
	cf = validCF(cf)
	client, addr, err := c.ensureClient()
	if err != nil {
		return 0, "", err
	}
	grpcurl := fmt.Sprintf(`grpcurl -plaintext -d '{"cf":"%s","key":"%s"}' %s tinykvpb.TinyKv/RawDelete`,
		cf, base64.StdEncoding.EncodeToString(key), addr)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := client.RawDelete(ctx, &kvrpcpb.RawDeleteRequest{Cf: cf, Key: key})
	lat := float64(time.Since(start).Microseconds()) / 1000.0

	if err != nil {
		c.record(RPCEvent{Method: "RawDelete", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: err.Error(), Grpcurl: grpcurl})
		return lat, grpcurl, err
	}
	if resp.GetError() != "" {
		c.record(RPCEvent{Method: "RawDelete", CF: cf, Key: string(key), Status: "ERR", LatencyMs: lat, Detail: resp.GetError(), Grpcurl: grpcurl})
		return lat, grpcurl, fmt.Errorf(resp.GetError())
	}
	c.record(RPCEvent{Method: "RawDelete", CF: cf, Key: string(key), Status: "OK", LatencyMs: lat, Bytes: len(key), Grpcurl: grpcurl})
	return lat, grpcurl, nil
}

func (c *KVClient) RawScan(cf string, startKey []byte, limit uint32) ([]KVEntry, float64, string, error) {
	cf = validCF(cf)
	if limit == 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	client, addr, err := c.ensureClient()
	if err != nil {
		return nil, 0, "", err
	}
	grpcurl := fmt.Sprintf(`grpcurl -plaintext -d '{"cf":"%s","start_key":"%s","limit":%d}' %s tinykvpb.TinyKv/RawScan`,
		cf, base64.StdEncoding.EncodeToString(startKey), limit, addr)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	resp, err := client.RawScan(ctx, &kvrpcpb.RawScanRequest{Cf: cf, StartKey: startKey, Limit: limit})
	lat := float64(time.Since(start).Microseconds()) / 1000.0

	if err != nil {
		c.record(RPCEvent{Method: "RawScan", CF: cf, Key: string(startKey), Status: "ERR", LatencyMs: lat, Detail: err.Error(), Grpcurl: grpcurl})
		return nil, lat, grpcurl, err
	}
	if resp.GetError() != "" {
		c.record(RPCEvent{Method: "RawScan", CF: cf, Key: string(startKey), Status: "ERR", LatencyMs: lat, Detail: resp.GetError(), Grpcurl: grpcurl})
		return nil, lat, grpcurl, fmt.Errorf(resp.GetError())
	}
	entries := make([]KVEntry, 0, len(resp.GetKvs()))
	totalBytes := 0
	for _, pair := range resp.GetKvs() {
		totalBytes += len(pair.GetKey()) + len(pair.GetValue())
		entries = append(entries, toKVEntry(cf, pair.GetKey(), pair.GetValue()))
	}
	c.record(RPCEvent{
		Method:    "RawScan",
		CF:        cf,
		Key:       string(startKey),
		Status:    "OK",
		LatencyMs: lat,
		Bytes:     totalBytes,
		Detail:    fmt.Sprintf("%d kv(s), limit=%d", len(entries), limit),
		Grpcurl:   grpcurl,
	})
	return entries, lat, grpcurl, nil
}

// SeedSampleData populates representative keys across all three column families.
func (c *KVClient) SeedSampleData() (int, error) {
	samples := []struct {
		cf, key, val string
	}{
		{engine_util.CfDefault, "cluster:name", "tessera"},
		{engine_util.CfDefault, "config:consensus", "raft-rawnode-2A"},
		{engine_util.CfDefault, "config:storage", "badger-v1.5.1"},
		{engine_util.CfDefault, "node:1", "127.0.0.1:20160"},
		{engine_util.CfDefault, "user:1001", `{"name":"Ada","role":"admin"}`},
		{engine_util.CfDefault, "user:1002", `{"name":"Grace","role":"operator"}`},
		{engine_util.CfDefault, "user:1003", `{"name":"Leslie","role":"architect"}`},
		{engine_util.CfWrite, "demo:key_a", "commit_ts=104 (Put)"},
		{engine_util.CfWrite, "demo:key_b", "commit_ts=108 (Delete)"},
		{engine_util.CfLock, "demo:locked_key", "primary=demo:key_a (example only — MVCC not built)"},
	}
	count := 0
	for _, s := range samples {
		if _, _, err := c.RawPut(s.cf, []byte(s.key), []byte(s.val)); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

// ProbeResult describes the outcome of calling one RPC endpoint on the live server.
type ProbeResult struct {
	Method      string  `json:"method"`
	Category    string  `json:"category"`
	Implemented bool    `json:"implemented"`
	Status      string  `json:"status"`
	LatencyMs   float64 `json:"latencyMs"`
	Message     string  `json:"message"`
}

// ProbeEndpoint invokes a single API endpoint (including unimplemented ones) to reveal the live boundary.
func (c *KVClient) ProbeEndpoint(method string) ProbeResult {
	client, addr, err := c.ensureClient()
	if err != nil {
		return ProbeResult{Method: method, Status: "ERR", Message: err.Error()}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	var callErr error
	cat := "transaction"
	impl := false
	msg := ""

	switch method {
	case "RawGet":
		cat, impl = "raw", true
		resp, e := client.RawGet(ctx, &kvrpcpb.RawGetRequest{Cf: engine_util.CfDefault, Key: []byte("__probe__")})
		callErr = e
		if e == nil {
			msg = fmt.Sprintf("OK (not_found=%v)", resp.GetNotFound())
		}
	case "KvGet":
		_, callErr = client.KvGet(ctx, &kvrpcpb.GetRequest{Key: []byte("__probe__")})
	case "KvScan":
		_, callErr = client.KvScan(ctx, &kvrpcpb.ScanRequest{StartKey: []byte("a"), Limit: 1})
	case "KvPrewrite":
		_, callErr = client.KvPrewrite(ctx, &kvrpcpb.PrewriteRequest{})
	case "KvCommit":
		_, callErr = client.KvCommit(ctx, &kvrpcpb.CommitRequest{})
	case "KvCheckTxnStatus":
		_, callErr = client.KvCheckTxnStatus(ctx, &kvrpcpb.CheckTxnStatusRequest{})
	case "KvBatchRollback":
		_, callErr = client.KvBatchRollback(ctx, &kvrpcpb.BatchRollbackRequest{})
	case "KvResolveLock":
		_, callErr = client.KvResolveLock(ctx, &kvrpcpb.ResolveLockRequest{})
	case "Coprocessor":
		cat = "coprocessor"
		_, callErr = client.Coprocessor(ctx, &coprocessor.Request{})
	case "Raft":
		cat = "raft-stream"
		stream, e := client.Raft(ctx)
		if e != nil {
			callErr = e
		} else {
			_, callErr = stream.CloseAndRecv()
		}
	case "Snapshot":
		cat = "raft-stream"
		stream, e := client.Snapshot(ctx)
		if e != nil {
			callErr = e
		} else {
			_, callErr = stream.CloseAndRecv()
		}
	default:
		return ProbeResult{Method: method, Status: "UNKNOWN", Message: "unknown method"}
	}

	lat := float64(time.Since(start).Microseconds()) / 1000.0
	status := "OK"
	if callErr != nil {
		status = "ERR"
		msg = callErr.Error()
	}
	c.record(RPCEvent{
		Method:    method,
		Status:    status,
		LatencyMs: lat,
		Detail:    msg,
		Grpcurl:   fmt.Sprintf("grpcurl -plaintext -d '{}' %s tinykvpb.TinyKv/%s", addr, method),
	})
	return ProbeResult{
		Method:      method,
		Category:    cat,
		Implemented: impl,
		Status:      status,
		LatencyMs:   lat,
		Message:     msg,
	}
}

func (c *KVClient) ProbeAll() []ProbeResult {
	methods := []string{
		"RawGet",
		"KvGet",
		"KvScan",
		"KvPrewrite",
		"KvCommit",
		"KvCheckTxnStatus",
		"KvBatchRollback",
		"KvResolveLock",
		"Raft",
		"Snapshot",
		"Coprocessor",
	}
	results := make([]ProbeResult, 0, len(methods))
	for _, m := range methods {
		results = append(results, c.ProbeEndpoint(m))
	}
	return results
}
