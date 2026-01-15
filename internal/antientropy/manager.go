package antientropy

import (
	"context"
	"errors"
	"time"

	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/internal/version"
	"mini-dynamo-kv/internal/wal"
	"mini-dynamo-kv/pkg/api"
)

// Client provides peer operations used for anti-entropy.
type Client interface {
	Keys(ctx context.Context, peer string, start string, limit int) ([]string, string, error)
	Fetch(ctx context.Context, peer string, key string) (api.ValuePayload, bool, error)
	Replicate(ctx context.Context, peer string, req api.ReplicateRequest) error
}

// Manager runs periodic anti-entropy syncs.
type Manager struct {
	store   storage.Store
	walLog  *wal.Log
	client  Client
	self    string
	peers   []string
	interval time.Duration
	stopCh  chan struct{}
}

// New creates a new anti-entropy manager.
func New(store storage.Store, walLog *wal.Log, client Client, self string, peers []string, interval time.Duration) (*Manager, error) {
	if store == nil {
		return nil, errors.New("store required")
	}
	if client == nil {
		return nil, errors.New("client required")
	}
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &Manager{
		store:   store,
		walLog:  walLog,
		client:  client,
		self:    self,
		peers:   peers,
		interval: interval,
		stopCh:  make(chan struct{}),
	}, nil
}

// Start begins background sync.
func (m *Manager) Start() {
	ticker := time.NewTicker(m.interval)
	go func() {
		for {
			select {
			case <-ticker.C:
				m.SyncAll()
			case <-m.stopCh:
				ticker.Stop()
				return
			}
		}
	}()
}

// Stop ends background sync.
func (m *Manager) Stop() {
	close(m.stopCh)
}

// SyncAll triggers a best-effort sync with all peers.
func (m *Manager) SyncAll() {
	for _, peer := range m.peers {
		if peer == "" || peer == m.self {
			continue
		}
		_, _, _ = m.SyncOnce(peer)
	}
}

// SyncOnce performs a one-time sync with a peer.
func (m *Manager) SyncOnce(peer string) (synced int, bytes int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	remoteKeys, _, err := m.client.Keys(ctx, peer, "", 0)
	if err != nil {
		return 0, 0, err
	}
	localKeys, err := m.store.Keys()
	if err != nil {
		return 0, 0, err
	}

	remoteSet := make(map[string]struct{}, len(remoteKeys))
	for _, k := range remoteKeys {
		remoteSet[k] = struct{}{}
	}
	localSet := make(map[string]struct{}, len(localKeys))
	for _, k := range localKeys {
		localSet[k] = struct{}{}
	}

	for _, key := range remoteKeys {
		localPayload, localOK, err := m.store.Get(key)
		if err != nil {
			continue
		}
		remotePayload, remoteOK, err := m.client.Fetch(ctx, peer, key)
		if err != nil || !remoteOK {
			continue
		}
		if !localOK {
			if err := m.applyLocal(key, remotePayload); err == nil {
				synced++
				bytes += len(remotePayload.Value)
			}
			continue
		}
		switch version.Compare(remotePayload.Version, localPayload.Version) {
		case 1:
			if err := m.applyLocal(key, remotePayload); err == nil {
				synced++
				bytes += len(remotePayload.Value)
			}
		case -1:
			_ = m.client.Replicate(ctx, peer, api.ReplicateRequest{
				Key:          key,
				ValuePayload: localPayload,
			})
		}
	}

	for _, key := range localKeys {
		if _, ok := remoteSet[key]; ok {
			continue
		}
		localPayload, localOK, err := m.store.Get(key)
		if err != nil || !localOK {
			continue
		}
		_ = m.client.Replicate(ctx, peer, api.ReplicateRequest{
			Key:          key,
			ValuePayload: localPayload,
		})
	}

	return synced, bytes, nil
}

func (m *Manager) applyLocal(key string, payload api.ValuePayload) error {
	if payload.Tombstone {
		if m.walLog != nil {
			if err := m.walLog.AppendDelete(key, payload); err != nil {
				return err
			}
		}
		_, err := m.store.Delete(key, payload)
		return err
	}
	if m.walLog != nil {
		if err := m.walLog.AppendPut(key, payload); err != nil {
			return err
		}
	}
	_, err := m.store.Put(key, payload)
	return err
}
