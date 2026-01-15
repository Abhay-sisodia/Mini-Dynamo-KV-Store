package coordinator

import (
	"context"
	"errors"
	"sync"
	"time"

	"mini-dynamo-kv/internal/config"
	"mini-dynamo-kv/internal/ring"
	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/internal/version"
	"mini-dynamo-kv/internal/wal"
	"mini-dynamo-kv/pkg/api"
)

// ReplicaClient abstracts node-to-node operations.
type ReplicaClient interface {
	Replicate(ctx context.Context, peer string, req api.ReplicateRequest) error
	Fetch(ctx context.Context, peer string, key string) (api.ValuePayload, bool, error)
}

// Coordinator handles quorum-based reads and writes.
type Coordinator struct {
	cfg    config.Config
	ring   *ring.Ring
	store  storage.Store
	walLog *wal.Log
	client ReplicaClient
	handoff HandoffQueue
}

// HandoffQueue records failed writes for later delivery.
type HandoffQueue interface {
	Enqueue(peer string, item api.HandoffItem)
}

// New constructs a Coordinator using ring and storage.
func New(cfg config.Config, ringObj *ring.Ring, store storage.Store, walLog *wal.Log, client ReplicaClient, handoffQueue HandoffQueue) (*Coordinator, error) {
	if ringObj == nil {
		return nil, errors.New("ring required")
	}
	if store == nil {
		return nil, errors.New("store required")
	}
	if client == nil {
		return nil, errors.New("client required")
	}
	return &Coordinator{
		cfg:    cfg,
		ring:   ringObj,
		store:  store,
		walLog: walLog,
		client: client,
		handoff: handoffQueue,
	}, nil
}

// Put performs a quorum write.
func (c *Coordinator) Put(key string, payload api.ValuePayload) (api.ValuePayload, error) {
	replicas := c.ring.ReplicaSet(key, c.cfg.RF)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.cfg.TimeoutMS)*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	ackCh := make(chan error, len(replicas))

	for _, node := range replicas {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			if peer == c.cfg.SelfPeer {
				if err := c.applyLocal(key, payload); err != nil {
					ackCh <- err
					return
				}
				ackCh <- nil
				return
			}
			err := c.client.Replicate(ctx, peer, api.ReplicateRequest{
				Key:          key,
				ValuePayload: payload,
			})
			if err != nil && c.handoff != nil {
				c.handoff.Enqueue(peer, api.HandoffItem{
					Key:          key,
					ValuePayload: payload,
				})
			}
			ackCh <- err
		}(node.ID)
	}

	wg.Wait()
	close(ackCh)

	acks := 0
	for err := range ackCh {
		if err == nil {
			acks++
		}
	}
	if acks < c.cfg.W {
		return api.ValuePayload{}, errors.New("write quorum not met")
	}
	return payload, nil
}

// Delete performs a quorum delete.
func (c *Coordinator) Delete(key string, payload api.ValuePayload) (api.DeleteResponse, error) {
	_, err := c.Put(key, payload)
	if err != nil {
		return api.DeleteResponse{}, err
	}
	return api.DeleteResponse{
		Deleted: true,
		Version: payload.Version,
	}, nil
}

// Get performs a quorum read.
func (c *Coordinator) Get(key string) (api.ValuePayload, bool, error) {
	replicas := c.ring.ReplicaSet(key, c.cfg.RF)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.cfg.TimeoutMS)*time.Millisecond)
	defer cancel()

	type result struct {
		payload api.ValuePayload
		found   bool
		err     error
		peer    string
	}

	results := make(chan result, len(replicas))
	var wg sync.WaitGroup
	for _, node := range replicas {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			if peer == c.cfg.SelfPeer {
				payload, ok, err := c.store.Get(key)
				results <- result{payload: payload, found: ok, err: err, peer: peer}
				return
			}
			payload, ok, err := c.client.Fetch(ctx, peer, key)
			results <- result{payload: payload, found: ok, err: err, peer: peer}
		}(node.ID)
	}
	wg.Wait()
	close(results)

	successes := 0
	var winner api.ValuePayload
	foundAny := false
	stalePeers := []string{}

	for res := range results {
		if res.err != nil {
			continue
		}
		successes++
		if !res.found {
			continue
		}
		if !foundAny || version.Compare(res.payload.Version, winner.Version) > 0 {
			if foundAny {
				stalePeers = append(stalePeers, res.peer)
			}
			winner = res.payload
			foundAny = true
			continue
		}
		if version.Compare(res.payload.Version, winner.Version) < 0 {
			stalePeers = append(stalePeers, res.peer)
		}
	}

	if successes < c.cfg.R {
		return api.ValuePayload{}, false, errors.New("read quorum not met")
	}
	if !foundAny || winner.Tombstone {
		return api.ValuePayload{}, false, nil
	}

	// Read repair (best-effort).
	if len(stalePeers) > 0 {
		go c.repair(key, winner, stalePeers)
	}

	return winner, true, nil
}

func (c *Coordinator) repair(key string, payload api.ValuePayload, peers []string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.cfg.TimeoutMS)*time.Millisecond)
	defer cancel()
	for _, peer := range peers {
		_ = c.client.Replicate(ctx, peer, api.ReplicateRequest{
			Key:          key,
			ValuePayload: payload,
		})
	}
}

func (c *Coordinator) applyLocal(key string, payload api.ValuePayload) error {
	if payload.Tombstone {
		if c.walLog != nil {
			if err := c.walLog.AppendDelete(key, payload); err != nil {
				return err
			}
		}
		_, err := c.store.Delete(key, payload)
		return err
	}
	if c.walLog != nil {
		if err := c.walLog.AppendPut(key, payload); err != nil {
			return err
		}
	}
	_, err := c.store.Put(key, payload)
	return err
}
