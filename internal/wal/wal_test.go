package wal

import (
	"os"
	"path/filepath"
	"testing"

	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/pkg/api"
)

func TestWALReplay(t *testing.T) {
	dir := t.TempDir()
	log, err := New(dir, "always")
	if err != nil {
		t.Fatalf("failed to create wal: %v", err)
	}
	defer log.Close()

	putPayload := api.ValuePayload{
		Value: "hello",
		Version: api.Version{
			TimestampMS: 1,
			NodeID:      "n1",
		},
	}
	if err := log.AppendPut("k1", putPayload); err != nil {
		t.Fatalf("append put: %v", err)
	}
	delPayload := api.ValuePayload{
		Value: "",
		Version: api.Version{
			TimestampMS: 2,
			NodeID:      "n1",
		},
		Tombstone: true,
	}
	if err := log.AppendDelete("k2", delPayload); err != nil {
		t.Fatalf("append delete: %v", err)
	}

	store := storage.NewMemoryStore()
	if err := log.Replay(store); err != nil {
		t.Fatalf("replay: %v", err)
	}

	got, ok, err := store.Get("k1")
	if err != nil || !ok {
		t.Fatalf("expected k1 to exist")
	}
	if got.Value != "hello" {
		t.Fatalf("unexpected value: %q", got.Value)
	}

	got, ok, err = store.Get("k2")
	if err != nil || !ok {
		t.Fatalf("expected k2 to exist")
	}
	if !got.Tombstone {
		t.Fatalf("expected tombstone for k2")
	}

	if _, err := os.Stat(filepath.Join(dir, walFileName)); err != nil {
		t.Fatalf("expected wal file: %v", err)
	}
}
