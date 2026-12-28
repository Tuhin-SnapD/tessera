package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
)

func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func findStaticDir(explicit string) string {
	candidates := []string{
		explicit,
		filepath.Join("ui", "static"),
		"static",
	}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		candidates = append(candidates,
			filepath.Join(dir, "static"),
			filepath.Join(dir, "..", "ui", "static"),
		)
	}
	for _, c := range candidates {
		if c == "" {
			continue
		}
		if fi, err := os.Stat(filepath.Join(c, "index.html")); err == nil && !fi.IsDir() {
			return c
		}
	}
	return filepath.Join("ui", "static")
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP address for the tessera UI")
	kvAddr := flag.String("kv-addr", "127.0.0.1:20160", "gRPC address of the running tessera server")
	staticFlag := flag.String("static", "", "path to static web assets")
	flag.Parse()

	kv := NewKVClient(*kvAddr)
	defer kv.Close()

	sim, err := NewRaftSim(5, kv)
	if err != nil {
		log.Fatalf("raft simulator: %v", err)
	}
	defer sim.Close()

	mux := http.NewServeMux()

	// --- Overview & Status ---
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"kv":   kv.Status(),
			"raft": sim.Snapshot(),
		})
	})

	// --- Live KV gRPC Workbench ---
	mux.HandleFunc("/api/kv/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, kv.Status())
	})

	mux.HandleFunc("/api/kv/reconnect", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Addr string `json:"addr"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		err := kv.Reconnect(req.Addr)
		st := kv.Status()
		if err != nil {
			st["connectError"] = err.Error()
		}
		writeJSON(w, http.StatusOK, st)
	})

	mux.HandleFunc("/api/kv/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			CF       string `json:"cf"`
			Key      string `json:"key"`
			Encoding string `json:"encoding"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		kBytes, err := decodeBytes(req.Key, req.Encoding)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		entry, notFound, lat, cmd, err := kv.RawGet(req.CF, kBytes)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]interface{}{"error": err.Error(), "latencyMs": lat, "grpcurl": cmd})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"notFound":  notFound,
			"entry":     entry,
			"latencyMs": lat,
			"grpcurl":   cmd,
		})
	})

	mux.HandleFunc("/api/kv/put", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			CF       string `json:"cf"`
			Key      string `json:"key"`
			Value    string `json:"value"`
			Encoding string `json:"encoding"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		kBytes, err := decodeBytes(req.Key, req.Encoding)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		vBytes, err := decodeBytes(req.Value, req.Encoding)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		lat, cmd, err := kv.RawPut(req.CF, kBytes, vBytes)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]interface{}{"error": err.Error(), "latencyMs": lat, "grpcurl": cmd})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "latencyMs": lat, "grpcurl": cmd})
	})

	mux.HandleFunc("/api/kv/delete", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			CF       string `json:"cf"`
			Key      string `json:"key"`
			Encoding string `json:"encoding"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		kBytes, err := decodeBytes(req.Key, req.Encoding)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		lat, cmd, err := kv.RawDelete(req.CF, kBytes)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]interface{}{"error": err.Error(), "latencyMs": lat, "grpcurl": cmd})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"ok": true, "latencyMs": lat, "grpcurl": cmd})
	})

	mux.HandleFunc("/api/kv/scan", func(w http.ResponseWriter, r *http.Request) {
		cf := r.URL.Query().Get("cf")
		startKey := r.URL.Query().Get("startKey")
		encoding := r.URL.Query().Get("encoding")
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = 100
		}
		skBytes, err := decodeBytes(startKey, encoding)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		entries, lat, cmd, err := kv.RawScan(cf, skBytes, uint32(limit))
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]interface{}{"error": err.Error(), "latencyMs": lat, "grpcurl": cmd})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"entries":   entries,
			"count":     len(entries),
			"latencyMs": lat,
			"grpcurl":   cmd,
		})
	})

	mux.HandleFunc("/api/kv/seed", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		n, err := kv.SeedSampleData()
		if err != nil {
			writeErr(w, http.StatusBadGateway, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"seeded": n})
	})

	mux.HandleFunc("/api/kv/history", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			kv.ClearHistory()
			writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{"events": kv.History()})
	})

	mux.HandleFunc("/api/kv/probe", func(w http.ResponseWriter, r *http.Request) {
		method := r.URL.Query().Get("method")
		if method == "" || method == "all" {
			writeJSON(w, http.StatusOK, map[string]interface{}{"results": kv.ProbeAll()})
			return
		}
		writeJSON(w, http.StatusOK, kv.ProbeEndpoint(method))
	})

	// --- Real In-Process Raft RawNode Cluster ---
	mux.HandleFunc("/api/raft/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/options", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			AutoRunning  *bool `json:"autoRunning"`
			AutoDeliver  *bool `json:"autoDeliver"`
			TickMs       *int  `json:"tickMs"`
			DropRate     *int  `json:"dropRate"`
			SyncToLiveKV *bool `json:"syncToLiveKV"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		sim.SetOptions(req.AutoRunning, req.AutoDeliver, req.TickMs, req.DropRate, req.SyncToLiveKV)
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/tick", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Steps int `json:"steps"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sim.Tick(req.Steps)
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/deliver", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			All bool `json:"all"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.All {
			sim.DeliverAll()
		} else {
			sim.DeliverNext()
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/propose", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			NodeID  uint64 `json:"nodeId"`
			Command string `json:"command"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := sim.Propose(req.NodeID, req.Command); err != nil {
			writeJSON(w, http.StatusConflict, map[string]interface{}{"error": err.Error(), "state": sim.Snapshot()})
			return
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/campaign", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			NodeID uint64 `json:"nodeId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := sim.Campaign(req.NodeID); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/transfer", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			TargetID uint64 `json:"targetId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := sim.TransferLeader(req.TargetID); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/node/toggle", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			NodeID uint64 `json:"nodeId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := sim.ToggleAlive(req.NodeID); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/node/isolate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			NodeID uint64 `json:"nodeId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		sim.IsolateNode(req.NodeID)
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/link/toggle", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			A uint64 `json:"a"`
			B uint64 `json:"b"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		sim.ToggleLink(req.A, req.B)
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/heal", func(w http.ResponseWriter, r *http.Request) {
		sim.HealAll()
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/reset", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Nodes int `json:"nodes"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if err := sim.Reset(req.Nodes); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, sim.Snapshot())
	})

	mux.HandleFunc("/api/raft/scenario", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		msg, err := sim.RunScenario(req.Name)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		snap := sim.Snapshot()
		snap["notice"] = msg
		writeJSON(w, http.StatusOK, snap)
	})

	// --- Static Assets ---
	staticDir := findStaticDir(*staticFlag)
	fs := http.FileServer(http.Dir(staticDir))
	mux.Handle("/", fs)

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		_ = srv.Close()
	}()

	log.Printf("tessera UI listening on http://%s (kv-addr=%s, static=%s)", *addr, *kvAddr, staticDir)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
