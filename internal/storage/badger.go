package storage

import (
	"encoding/json"
	"errors"

	"github.com/dgraph-io/badger/v4"

	"mini-dynamo-kv/pkg/api"
)

// BadgerStore wraps BadgerDB.
type BadgerStore struct {
	db *badger.DB
}

// NewBadgerStore opens or creates a BadgerDB at the given directory.
func NewBadgerStore(dir string) (*BadgerStore, error) {
	if dir == "" {
		return nil, errors.New("data dir required")
	}
	opts := badger.DefaultOptions(dir).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerStore{db: db}, nil
}

// NewBadgerStoreInMemory opens an in-memory BadgerDB (for tests).
func NewBadgerStoreInMemory() (*BadgerStore, error) {
	opts := badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerStore{db: db}, nil
}

func (s *BadgerStore) Get(key string) (api.ValuePayload, bool, error) {
	var payload api.ValuePayload
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			return json.Unmarshal(val, &payload)
		})
	})
	if err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return api.ValuePayload{}, false, nil
		}
		return api.ValuePayload{}, false, err
	}
	return payload, true, nil
}

func (s *BadgerStore) Put(key string, payload api.ValuePayload) (bool, error) {
	created := false
	err := s.db.Update(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte(key))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				created = true
			} else {
				return err
			}
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		return txn.Set([]byte(key), data)
	})
	return created, err
}

func (s *BadgerStore) Delete(key string, payload api.ValuePayload) (bool, error) {
	existed := false
	err := s.db.Update(func(txn *badger.Txn) error {
		_, err := txn.Get([]byte(key))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				existed = false
				return nil
			}
			return err
		}
		existed = true
		data, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		return txn.Set([]byte(key), data)
	})
	return existed, err
}

func (s *BadgerStore) Keys() ([]string, error) {
	keys := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			k := item.KeyCopy(nil)
			keys = append(keys, string(k))
		}
		return nil
	})
	return keys, err
}

func (s *BadgerStore) Close() error {
	return s.db.Close()
}
