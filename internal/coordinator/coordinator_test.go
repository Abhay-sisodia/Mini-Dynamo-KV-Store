package coordinator

import (
	"context"
	"errors"
	"testing"
	"time"

	"mini-dynamo-kv/internal/config"
	"mini-dynamo-kv/internal/ring"
	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/pkg/api"
)

type fakeClient struct {
	peers map[string]api.ValuePayload
	errs  map[string]error
}

func (f *fakeClient) Replicate(ctx context.Context, peer string, req api.ReplicateRequest) error {
	if err, ok := f.errs[peer]; ok {
		return err
	}
	return nil
}

func (f *fakeClient) Fetch(ctx context.Context, peer string, key string) (api.ValuePayload, bool, error) {
	if err, ok := f.errs[peer]; ok {
		return api.ValuePayload{}, false, err
	}
	payload, ok := f.peers[peer]
	return payload, ok, nil
}

func TestCoordinatorPutQuorum(t *testing.T) {
	cfg := config.Config{
		Peers:     []string{"n1", "n2", "n3"},
		SelfPeer:  "n1",
		RF:        3,
		W:         2,
		TimeoutMS: 50,
	}
	ringObj, err := ring.New([]ring.Node{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}, 4)
	if err != nil {
		t.Fatalf("ring error: %v", err)
	}
	store := storage.NewMemoryStore()
	client := &fakeClient{errs: map[string]error{"n3": errors.New("down")}}
	coord, err := New(cfg, ringObj, store, nil, client, nil)
	if err != nil {
		t.Fatalf("coord error: %v", err)
	}

	payload := api.ValuePayload{
		Value: "v1",
		Version: api.Version{
			TimestampMS: 1,
			NodeID:      "n1",
		},
	}
	if _, err := coord.Put("k1", payload); err != nil {
		t.Fatalf("expected quorum write success, got %v", err)
	}
}

func TestCoordinatorGetQuorum(t *testing.T) {
	cfg := config.Config{
		Peers:     []string{"n1", "n2", "n3"},
		SelfPeer:  "n1",
		RF:        3,
		R:         2,
		TimeoutMS: 50,
	}
	ringObj, err := ring.New([]ring.Node{{ID: "n1"}, {ID: "n2"}, {ID: "n3"}}, 4)
	if err != nil {
		t.Fatalf("ring error: %v", err)
	}
	store := storage.NewMemoryStore()
	_, _ = store.Put("k1", api.ValuePayload{
		Value: "local",
		Version: api.Version{
			TimestampMS: 2,
			NodeID:      "n1",
		},
	})
	client := &fakeClient{
		peers: map[string]api.ValuePayload{
			"n2": {
				Value: "remote",
				Version: api.Version{
					TimestampMS: 1,
					NodeID:      "n2",
				},
			},
		},
	}
	coord, err := New(cfg, ringObj, store, nil, client, nil)
	if err != nil {
		t.Fatalf("coord error: %v", err)
	}

	got, ok, err := coord.Get("k1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !ok {
		t.Fatalf("expected key to be found")
	}
	if got.Value != "local" {
		t.Fatalf("expected local winner, got %q", got.Value)
	}
}

func TestCoordinatorReadQuorumFailure(t *testing.T) {
	cfg := config.Config{
		Peers:     []string{"n1", "n2"},
		SelfPeer:  "n1",
		RF:        2,
		R:         2,
		TimeoutMS: 10,
	}
	ringObj, err := ring.New([]ring.Node{{ID: "n1"}, {ID: "n2"}}, 4)
	if err != nil {
		t.Fatalf("ring error: %v", err)
	}
	store := storage.NewMemoryStore()
	client := &fakeClient{errs: map[string]error{"n2": errors.New("down")}}
	coord, err := New(cfg, ringObj, store, nil, client, nil)
	if err != nil {
		t.Fatalf("coord error: %v", err)
	}

	_, _, err = coord.Get("k1")
	if err == nil {
		t.Fatalf("expected quorum failure")
	}
}

func TestCoordinatorTimeout(t *testing.T) {
	cfg := config.Config{
		Peers:     []string{"n1", "n2"},
		SelfPeer:  "n1",
		RF:        2,
		W:         2,
		TimeoutMS: 1,
	}
	ringObj, err := ring.New([]ring.Node{{ID: "n1"}, {ID: "n2"}}, 4)
	if err != nil {
		t.Fatalf("ring error: %v", err)
	}
	store := storage.NewMemoryStore()
	client := &fakeClient{
		errs: map[string]error{"n2": context.DeadlineExceeded},
	}
	coord, err := New(cfg, ringObj, store, nil, client, nil)
	if err != nil {
		t.Fatalf("coord error: %v", err)
	}

	payload := api.ValuePayload{
		Value: "v1",
		Version: api.Version{
			TimestampMS: time.Now().UnixMilli(),
			NodeID:      "n1",
		},
	}
	_, err = coord.Put("k1", payload)
	if err == nil {
		t.Fatalf("expected quorum failure")
	}
}
