package storage

import (
	"testing"

	"mini-dynamo-kv/pkg/api"
)

func TestBadgerStorePutGetDelete(t *testing.T) {
	store, err := NewBadgerStoreInMemory()
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	defer store.Close()

	payload := api.ValuePayload{
		Value: "v1",
		Version: api.Version{
			TimestampMS: 1,
			NodeID:      "n1",
		},
	}
	created, err := store.Put("k1", payload)
	if err != nil {
		t.Fatalf("put error: %v", err)
	}
	if !created {
		t.Fatalf("expected created=true")
	}

	got, ok, err := store.Get("k1")
	if err != nil || !ok {
		t.Fatalf("expected k1 to exist")
	}
	if got.Value != "v1" {
		t.Fatalf("unexpected value: %q", got.Value)
	}

	delPayload := api.ValuePayload{
		Value: "",
		Version: api.Version{
			TimestampMS: 2,
			NodeID:      "n1",
		},
		Tombstone: true,
	}
	existed, err := store.Delete("k1", delPayload)
	if err != nil {
		t.Fatalf("delete error: %v", err)
	}
	if !existed {
		t.Fatalf("expected existed=true")
	}
}
