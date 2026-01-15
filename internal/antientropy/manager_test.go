package antientropy

import (
	"context"
	"testing"

	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/pkg/api"
)

type fakeClient struct {
	remote map[string]api.ValuePayload
}

func (f *fakeClient) Keys(ctx context.Context, peer string, start string, limit int) ([]string, string, error) {
	keys := make([]string, 0, len(f.remote))
	for k := range f.remote {
		keys = append(keys, k)
	}
	return keys, "", nil
}

func (f *fakeClient) Fetch(ctx context.Context, peer string, key string) (api.ValuePayload, bool, error) {
	val, ok := f.remote[key]
	return val, ok, nil
}

func (f *fakeClient) Replicate(ctx context.Context, peer string, req api.ReplicateRequest) error {
	f.remote[req.Key] = req.ValuePayload
	return nil
}

func TestSyncOncePullsRemote(t *testing.T) {
	client := &fakeClient{
		remote: map[string]api.ValuePayload{
			"k1": {
				Value: "remote",
				Version: api.Version{
					TimestampMS: 2,
					NodeID:      "n2",
				},
			},
		},
	}
	store := storage.NewMemoryStore()
	mgr, err := New(store, nil, client, "self", []string{"peer"}, 0)
	if err != nil {
		t.Fatalf("manager: %v", err)
	}

	synced, _, err := mgr.SyncOnce("peer")
	if err != nil {
		t.Fatalf("sync error: %v", err)
	}
	if synced != 1 {
		t.Fatalf("expected synced=1, got %d", synced)
	}
	got, ok, _ := store.Get("k1")
	if !ok || got.Value != "remote" {
		t.Fatalf("expected remote value applied")
	}
}
