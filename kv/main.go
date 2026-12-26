package main

import (
	"flag"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Tuhin-SnapD/tessera/kv/config"
	"github.com/Tuhin-SnapD/tessera/kv/server"
	"github.com/Tuhin-SnapD/tessera/kv/storage"
	"github.com/Tuhin-SnapD/tessera/kv/storage/standalone_storage"
	"github.com/Tuhin-SnapD/tessera/log"
	"github.com/Tuhin-SnapD/tessera/proto/pkg/tinykvpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

var (
	storeAddr = flag.String("addr", "127.0.0.1:20160", "address the server listens on")
	dbPath    = flag.String("path", "/tmp/tessera", "directory the data file lives in")
	logLevel  = flag.String("loglevel", "info", "log level: debug, info, warn, error")
)

func main() {
	flag.Parse()
	conf := config.NewDefaultConfig()
	if *storeAddr != "" {
		conf.StoreAddr = *storeAddr
	}
	if *dbPath != "" {
		conf.DBPath = *dbPath
	}
	if *logLevel != "" {
		conf.LogLevel = *logLevel
	}

	log.SetLevelByString(conf.LogLevel)
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.Lshortfile)
	log.Infof("Server started with conf %+v", conf)

	var store storage.Storage = standalone_storage.NewStandAloneStorage(conf)
	if err := store.Start(); err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := store.Stop(); err != nil {
			log.Errorf("closing the store: %v", err)
		}
	}()

	alivePolicy := keepalive.EnforcementPolicy{
		MinTime:             2 * time.Second,
		PermitWithoutStream: true,
	}
	grpcServer := grpc.NewServer(
		grpc.KeepaliveEnforcementPolicy(alivePolicy),
		grpc.InitialWindowSize(1<<30),
		grpc.InitialConnWindowSize(1<<30),
		grpc.MaxRecvMsgSize(10*1024*1024),
	)
	tinykvpb.RegisterTinyKvServer(grpcServer, server.NewServer(store))

	addr := conf.StoreAddr[strings.IndexByte(conf.StoreAddr, ':'):]
	l, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	handleSignal(grpcServer)

	if err := grpcServer.Serve(l); err != nil {
		log.Fatal(err)
	}
	log.Info("Server stopped.")
}

func handleSignal(grpcServer *grpc.Server) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)
	go func() {
		sig := <-sigCh
		log.Infof("Got signal [%s] to exit.", sig)
		grpcServer.Stop()
	}()
}
