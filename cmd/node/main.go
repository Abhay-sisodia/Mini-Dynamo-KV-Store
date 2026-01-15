package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mini-dynamo-kv/internal/config"
	"mini-dynamo-kv/internal/antientropy"
	"mini-dynamo-kv/internal/coordinator"
	"mini-dynamo-kv/internal/handoff"
	"mini-dynamo-kv/internal/ring"
	"mini-dynamo-kv/internal/replication"
	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/internal/wal"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}

	store, err := storage.NewBadgerStore(cfg.DataDir)
	if err != nil {
		log.Fatalf("storage error: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("storage close error: %v", err)
		}
	}()

	walLog, err := wal.New(cfg.DataDir, cfg.WALFsyncMode)
	if err != nil {
		log.Fatalf("wal error: %v", err)
	}
	defer func() {
		if err := walLog.Close(); err != nil {
			log.Printf("wal close error: %v", err)
		}
	}()

	if err := walLog.Replay(store); err != nil {
		log.Fatalf("wal replay error: %v", err)
	}

	ringNodes := make([]ring.Node, 0, len(cfg.Peers))
	for _, peer := range cfg.Peers {
		ringNodes = append(ringNodes, ring.Node{ID: peer})
	}
	ringObj, err := ring.New(ringNodes, cfg.VNodeCount)
	if err != nil {
		log.Fatalf("ring error: %v", err)
	}

	replicaClient := replication.New(time.Duration(cfg.TimeoutMS) * time.Millisecond)
	handoffMgr := handoff.New(replicaClient, time.Duration(cfg.HandoffRetryMS)*time.Millisecond)
	if err := handoffMgr.Start(); err != nil {
		log.Fatalf("handoff error: %v", err)
	}
	defer handoffMgr.Stop()

	coord, err := coordinator.New(cfg, ringObj, store, walLog, replicaClient, handoffMgr)
	if err != nil {
		log.Fatalf("coordinator error: %v", err)
	}

	entropyMgr, err := antientropy.New(store, walLog, replicaClient, cfg.SelfPeer, cfg.Peers, time.Duration(cfg.AntiEntropyIntervalMS)*time.Millisecond)
	if err != nil {
		log.Fatalf("anti-entropy error: %v", err)
	}
	entropyMgr.Start()
	defer entropyMgr.Stop()

	srv := &http.Server{
		Addr:         addr,
		Handler:      buildHandler(cfg, store, walLog, coord, ringObj, entropyMgr),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-stop
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	log.Printf("starting node %s on %s", cfg.NodeID, addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}
