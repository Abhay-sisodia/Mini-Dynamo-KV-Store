package handoff

import (
	"context"
	"errors"
	"sync"
	"time"

	"mini-dynamo-kv/pkg/api"
)

// Client delivers hinted handoff batches to peers.
type Client interface {
	Handoff(ctx context.Context, peer string, req api.HandoffRequest) error
}

// Manager stores failed writes and retries delivery.
type Manager struct {
	mu      sync.Mutex
	queues  map[string][]api.HandoffItem
	client  Client
	retry   time.Duration
	stopCh  chan struct{}
	stopped bool
	wg      sync.WaitGroup
}

// New creates a handoff manager with a retry interval.
func New(client Client, retry time.Duration) *Manager {
	if retry <= 0 {
		retry = time.Second
	}
	return &Manager{
		queues: make(map[string][]api.HandoffItem),
		client: client,
		retry:  retry,
		stopCh: make(chan struct{}),
	}
}

// Enqueue stores an item for a target peer.
func (m *Manager) Enqueue(peer string, item api.HandoffItem) {
	if peer == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queues[peer] = append(m.queues[peer], item)
}

// Start begins the retry loop.
func (m *Manager) Start() error {
	if m.client == nil {
		return errors.New("client required")
	}
	m.wg.Add(1)
	go m.loop()
	return nil
}

// Stop ends the retry loop.
func (m *Manager) Stop() {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return
	}
	m.stopped = true
	close(m.stopCh)
	m.mu.Unlock()
	m.wg.Wait()
}

// ProcessOnce runs a single delivery pass (useful for tests).
func (m *Manager) ProcessOnce() {
	_ = m.flush()
}

func (m *Manager) loop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.retry)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			_ = m.flush()
		case <-m.stopCh:
			return
		}
	}
}

func (m *Manager) flush() error {
	m.mu.Lock()
	if len(m.queues) == 0 {
		m.mu.Unlock()
		return nil
	}
	copies := make(map[string][]api.HandoffItem, len(m.queues))
	for peer, items := range m.queues {
		if len(items) == 0 {
			continue
		}
		copies[peer] = append([]api.HandoffItem{}, items...)
	}
	m.mu.Unlock()

	for peer, items := range copies {
		req := api.HandoffRequest{
			TargetNodeID: peer,
			Items:        items,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := m.client.Handoff(ctx, peer, req)
		cancel()
		if err != nil {
			continue
		}
		m.mu.Lock()
		delete(m.queues, peer)
		m.mu.Unlock()
	}
	return nil
}
