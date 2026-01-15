package storage

import (
	"sync"

	"mini-dynamo-kv/pkg/api"
)

// MemoryStore is a simple in-memory implementation for tests and local runs.
type MemoryStore struct {
	mu   sync.RWMutex
	data map[string]api.ValuePayload
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]api.ValuePayload),
	}
}

func (s *MemoryStore) Get(key string) (api.ValuePayload, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.data[key]
	return val, ok, nil
}

func (s *MemoryStore) Put(key string, payload api.ValuePayload) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.data[key]
	s.data[key] = payload
	return !existed, nil
}

func (s *MemoryStore) Delete(key string, payload api.ValuePayload) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, existed := s.data[key]
	s.data[key] = payload
	return existed, nil
}

func (s *MemoryStore) Keys() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.data))
	for k := range s.data {
		out = append(out, k)
	}
	return out, nil
}

func (s *MemoryStore) Close() error {
	return nil
}
