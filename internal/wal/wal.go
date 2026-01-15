package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/pkg/api"
)

const walFileName = "wal.log"

type recordType string

const (
	recordPut    recordType = "put"
	recordDelete recordType = "delete"
)

type record struct {
	Type    recordType      `json:"type"`
	Key     string          `json:"key"`
	Payload api.ValuePayload `json:"payload"`
}

// Log is an append-only write-ahead log.
type Log struct {
	mu        sync.Mutex
	file      *os.File
	writer    *bufio.Writer
	fsyncMode string
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// New opens or creates the WAL in the data directory.
func New(dataDir string, fsyncMode string) (*Log, error) {
	if dataDir == "" {
		return nil, errors.New("data dir required")
	}
	if fsyncMode == "" {
		fsyncMode = "periodic"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}

	path := filepath.Join(dataDir, walFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}

	log := &Log{
		file:      f,
		writer:    bufio.NewWriter(f),
		fsyncMode: fsyncMode,
		stopCh:    make(chan struct{}),
	}

	if fsyncMode == "periodic" {
		log.wg.Add(1)
		go log.periodicSync()
	}

	return log, nil
}

// AppendPut writes a PUT record to the WAL.
func (l *Log) AppendPut(key string, payload api.ValuePayload) error {
	return l.append(record{
		Type:    recordPut,
		Key:     key,
		Payload: payload,
	})
}

// AppendDelete writes a DELETE record to the WAL.
func (l *Log) AppendDelete(key string, payload api.ValuePayload) error {
	return l.append(record{
		Type:    recordDelete,
		Key:     key,
		Payload: payload,
	})
}

// Replay applies WAL entries to the provided store.
func (l *Log) Replay(store storage.Store) error {
	if store == nil {
		return errors.New("store required")
	}
	path := l.file.Name()

	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var rec record
			if err := json.Unmarshal(line, &rec); err != nil {
				return err
			}
			switch rec.Type {
			case recordPut:
				if _, err := store.Put(rec.Key, rec.Payload); err != nil {
					return err
				}
			case recordDelete:
				if _, err := store.Delete(rec.Key, rec.Payload); err != nil {
					return err
				}
			default:
				return errors.New("unknown wal record type")
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Close flushes and closes the WAL.
func (l *Log) Close() error {
	close(l.stopCh)
	l.wg.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.writer.Flush(); err != nil {
		return err
	}
	return l.file.Close()
}

func (l *Log) append(rec record) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := l.writer.Write(data); err != nil {
		return err
	}
	if _, err := l.writer.Write([]byte("\n")); err != nil {
		return err
	}
	if err := l.writer.Flush(); err != nil {
		return err
	}
	if l.fsyncMode == "always" {
		return l.file.Sync()
	}
	return nil
}

func (l *Log) periodicSync() {
	defer l.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.mu.Lock()
			_ = l.writer.Flush()
			_ = l.file.Sync()
			l.mu.Unlock()
		case <-l.stopCh:
			return
		}
	}
}
