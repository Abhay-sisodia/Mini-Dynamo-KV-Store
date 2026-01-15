package storage

import "mini-dynamo-kv/pkg/api"

// Store defines the key-value storage contract.
type Store interface {
	Get(key string) (api.ValuePayload, bool, error)
	Put(key string, payload api.ValuePayload) (created bool, err error)
	Delete(key string, payload api.ValuePayload) (existed bool, err error)
	Keys() ([]string, error)
	Close() error
}
