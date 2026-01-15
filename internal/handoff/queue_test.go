package handoff

import (
	"context"
	"errors"
	"testing"

	"mini-dynamo-kv/pkg/api"
)

type fakeClient struct {
	fail bool
}

func (f *fakeClient) Handoff(ctx context.Context, peer string, req api.HandoffRequest) error {
	if f.fail {
		return errors.New("fail")
	}
	return nil
}

func TestManagerEnqueueAndFlush(t *testing.T) {
	client := &fakeClient{fail: true}
	mgr := New(client, 0)

	mgr.Enqueue("peer1", api.HandoffItem{Key: "k1"})
	mgr.ProcessOnce()

	mgr.mu.Lock()
	if len(mgr.queues["peer1"]) != 1 {
		mgr.mu.Unlock()
		t.Fatalf("expected queue to retain item on failure")
	}
	mgr.mu.Unlock()

	client.fail = false
	mgr.ProcessOnce()

	mgr.mu.Lock()
	if len(mgr.queues["peer1"]) != 0 {
		mgr.mu.Unlock()
		t.Fatalf("expected queue to drain on success")
	}
	mgr.mu.Unlock()
}
