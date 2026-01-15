package main

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"mini-dynamo-kv/internal/config"
	"mini-dynamo-kv/internal/antientropy"
	"mini-dynamo-kv/internal/coordinator"
	"mini-dynamo-kv/internal/metrics"
	"mini-dynamo-kv/internal/ring"
	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/internal/version"
	"mini-dynamo-kv/internal/wal"
	"mini-dynamo-kv/pkg/api"
)

func buildHandler(cfg config.Config, store storage.Store, walLog *wal.Log, coord *coordinator.Coordinator, ringObj *ring.Ring, entropyMgr *antientropy.Manager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/debug/ring", func(w http.ResponseWriter, r *http.Request) {
		nodes := cfg.Peers
		vnodes := cfg.VNodeCount
		if ringObj != nil {
			nodes = uniqueNodeIDs(ringObj.Tokens())
			vnodes = ringObj.VNodeCount()
		}
		writeJSON(w, http.StatusOK, api.RingResponse{
			Nodes:  nodes,
			VNodes: vnodes,
		})
	})
	mux.HandleFunc("/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut, http.MethodGet, http.MethodDelete:
			handleKV(w, r, cfg, store, walLog, coord)
		default:
			writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
				Error:   "method_not_allowed",
				Message: "unsupported method",
			})
		}
	})
	mux.HandleFunc("/internal/replicate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
				Error:   "method_not_allowed",
				Message: "unsupported method",
			})
			return
		}
		handleReplicate(w, r, cfg, store, walLog)
	})
	mux.HandleFunc("/internal/handoff", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
				Error:   "method_not_allowed",
				Message: "unsupported method",
			})
			return
		}
		handleHandoff(w, r, cfg, store, walLog)
	})
	mux.HandleFunc("/internal/keys", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
				Error:   "method_not_allowed",
				Message: "unsupported method",
			})
			return
		}
		handleKeys(w, r, store)
	})
	mux.HandleFunc("/internal/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
				Error:   "method_not_allowed",
				Message: "unsupported method",
			})
			return
		}
		handleSync(w, r, entropyMgr)
	})

	return withRequestLog(mux)
}

func withRequestLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		elapsed := time.Since(start)
		metrics.Observe(r, rec.status, elapsed)
		log.Printf("%s %s %s", r.Method, r.URL.Path, elapsed)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func writeError(w http.ResponseWriter, status int, resp api.ErrorResponse) {
	writeJSON(w, status, resp)
}

func handleKV(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, walLog *wal.Log, coord *coordinator.Coordinator) {
	key, err := parseKey(r.URL.Path)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_key",
			Message: err.Error(),
			Op:      strings.ToLower(r.Method),
		})
		return
	}
	if cfg.MaxKeyBytes > 0 && len(key) > cfg.MaxKeyBytes {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "key_too_large",
			Message: "key exceeds maximum size",
			Op:      strings.ToLower(r.Method),
		})
		return
	}

	switch r.Method {
	case http.MethodPut:
		handlePut(w, r, cfg, store, walLog, coord, key)
	case http.MethodGet:
		handleGet(w, r, cfg, store, coord, key)
	case http.MethodDelete:
		handleDelete(w, r, cfg, store, walLog, coord, key)
	default:
		writeError(w, http.StatusMethodNotAllowed, api.ErrorResponse{
			Error:   "method_not_allowed",
			Message: "unsupported method",
		})
	}
}

func handlePut(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, walLog *wal.Log, coord *coordinator.Coordinator, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_body",
			Message: "failed to read request body",
			Op:      "put",
		})
		return
	}
	var req api.PutRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_json",
			Message: "failed to decode request body",
			Op:      "put",
		})
		return
	}
	if cfg.MaxValueBytes > 0 && len(req.Value) > cfg.MaxValueBytes {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "value_too_large",
			Message: "value exceeds maximum size",
			Op:      "put",
		})
		return
	}

	now := time.Now().UnixMilli()
	payload := api.ValuePayload{
		Value: req.Value,
		Version: api.Version{
			TimestampMS: now,
			NodeID:      cfg.NodeID,
		},
		Tombstone: false,
	}
	if req.TTLSeconds > 0 {
		payload.TTLExpiryMS = now + req.TTLSeconds*1000
	}
	if walLog != nil {
		if err := walLog.AppendPut(key, payload); err != nil {
			writeError(w, http.StatusInternalServerError, api.ErrorResponse{
				Error:   "wal_error",
				Message: "failed to append wal entry",
				Op:      "put",
			})
			return
		}
	}
	if coord != nil {
		if _, err := coord.Put(key, payload); err != nil {
			writeError(w, http.StatusServiceUnavailable, api.ErrorResponse{
				Error:    "quorum_not_met",
				Message:  err.Error(),
				Op:       "put",
				Required: cfg.W,
			})
			return
		}
		writeJSON(w, http.StatusCreated, payload)
		return
	}

	if walLog != nil {
		if err := walLog.AppendPut(key, payload); err != nil {
			writeError(w, http.StatusInternalServerError, api.ErrorResponse{
				Error:   "wal_error",
				Message: "failed to append wal entry",
				Op:      "put",
			})
			return
		}
	}
	created, err := store.Put(key, payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "storage_error",
			Message: "failed to write value",
			Op:      "put",
		})
		return
	}

	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, payload)
}

func handleGet(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, coord *coordinator.Coordinator, key string) {
	if coord != nil {
		payload, ok, err := coord.Get(key)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, api.ErrorResponse{
				Error:    "quorum_not_met",
				Message:  err.Error(),
				Op:       "get",
				Required: cfg.R,
			})
			return
		}
		if !ok || isExpired(payload) || payload.Tombstone {
			writeError(w, http.StatusNotFound, api.ErrorResponse{
				Error:   "not_found",
				Message: "key not found",
				Op:      "get",
			})
			return
		}
		writeJSON(w, http.StatusOK, payload)
		return
	}

	payload, ok, err := store.Get(key)
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "storage_error",
			Message: "failed to read value",
			Op:      "get",
		})
		return
	}
	if !ok || isExpired(payload) || payload.Tombstone {
		writeError(w, http.StatusNotFound, api.ErrorResponse{
			Error:   "not_found",
			Message: "key not found",
			Op:      "get",
		})
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func handleDelete(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, walLog *wal.Log, coord *coordinator.Coordinator, key string) {
	payload := api.ValuePayload{
		Value: "",
		Version: api.Version{
			TimestampMS: time.Now().UnixMilli(),
			NodeID:      cfg.NodeID,
		},
		Tombstone: true,
	}
	if coord != nil {
		resp, err := coord.Delete(key, payload)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, api.ErrorResponse{
				Error:    "quorum_not_met",
				Message:  err.Error(),
				Op:       "delete",
				Required: cfg.W,
			})
			return
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	if walLog != nil {
		if err := walLog.AppendDelete(key, payload); err != nil {
			writeError(w, http.StatusInternalServerError, api.ErrorResponse{
				Error:   "wal_error",
				Message: "failed to append wal entry",
				Op:      "delete",
			})
			return
		}
	}
	existed, err := store.Delete(key, payload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "storage_error",
			Message: "failed to delete value",
			Op:      "delete",
		})
		return
	}
	if !existed {
		writeError(w, http.StatusNotFound, api.ErrorResponse{
			Error:   "not_found",
			Message: "key not found",
			Op:      "delete",
		})
		return
	}
	writeJSON(w, http.StatusOK, api.DeleteResponse{
		Deleted: true,
		Version: payload.Version,
	})
}

func handleReplicate(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, walLog *wal.Log) {
	var req api.ReplicateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_json",
			Message: "failed to decode request body",
			Op:      "replicate",
		})
		return
	}
	if strings.TrimSpace(req.Key) == "" {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_key",
			Message: "key is required",
			Op:      "replicate",
		})
		return
	}

	conflict, err := applyPayload(store, walLog, req.Key, req.ValuePayload)
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "storage_error",
			Message: "failed to apply replicated value",
			Op:      "replicate",
		})
		return
	}
	if conflict {
		writeError(w, http.StatusConflict, api.ErrorResponse{
			Error:   "conflict",
			Message: "version is older",
			Op:      "replicate",
		})
		return
	}

	writeJSON(w, http.StatusOK, api.ValuePayload(req.ValuePayload))
}

func handleHandoff(w http.ResponseWriter, r *http.Request, cfg config.Config, store storage.Store, walLog *wal.Log) {
	var req api.HandoffRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_json",
			Message: "failed to decode request body",
			Op:      "handoff",
		})
		return
	}
	if len(req.Items) == 0 {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_items",
			Message: "items required",
			Op:      "handoff",
		})
		return
	}

	for _, item := range req.Items {
		if strings.TrimSpace(item.Key) == "" {
			writeError(w, http.StatusBadRequest, api.ErrorResponse{
				Error:   "invalid_key",
				Message: "key is required",
				Op:      "handoff",
			})
			return
		}
		if _, err := applyPayload(store, walLog, item.Key, item.ValuePayload); err != nil {
			writeError(w, http.StatusInternalServerError, api.ErrorResponse{
				Error:   "storage_error",
				Message: "failed to apply handoff item",
				Op:      "handoff",
			})
			return
		}
	}

	writeJSON(w, http.StatusOK, map[string]int{"applied": len(req.Items)})
}

func applyPayload(store storage.Store, walLog *wal.Log, key string, payload api.ValuePayload) (conflict bool, err error) {
	current, ok, err := store.Get(key)
	if err != nil {
		return false, err
	}
	if ok && version.Compare(payload.Version, current.Version) <= 0 {
		return true, nil
	}

	if payload.Tombstone {
		if walLog != nil {
			if err := walLog.AppendDelete(key, payload); err != nil {
				return false, err
			}
		}
		_, err := store.Delete(key, payload)
		return false, err
	}
	if walLog != nil {
		if err := walLog.AppendPut(key, payload); err != nil {
			return false, err
		}
	}
	_, err = store.Put(key, payload)
	return false, err
}

func handleKeys(w http.ResponseWriter, r *http.Request, store storage.Store) {
	keys, err := store.Keys()
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "storage_error",
			Message: "failed to list keys",
			Op:      "keys",
		})
		return
	}
	sort.Strings(keys)
	start := strings.TrimSpace(r.URL.Query().Get("start"))
	limit := parseLimit(r.URL.Query().Get("limit"), 100)

	filtered := make([]string, 0, len(keys))
	for _, k := range keys {
		if start != "" && k <= start {
			continue
		}
		filtered = append(filtered, k)
	}
	next := ""
	if limit > 0 && len(filtered) > limit {
		next = filtered[limit-1]
		filtered = filtered[:limit]
	}

	writeJSON(w, http.StatusOK, api.KeysResponse{
		Keys: filtered,
		Next: next,
	})
}

func handleSync(w http.ResponseWriter, r *http.Request, entropyMgr *antientropy.Manager) {
	if entropyMgr == nil {
		writeError(w, http.StatusNotImplemented, api.ErrorResponse{
			Error:   "not_implemented",
			Message: "anti-entropy not configured",
			Op:      "sync",
		})
		return
	}
	peer := strings.TrimSpace(r.URL.Query().Get("peer"))
	if peer == "" {
		writeError(w, http.StatusBadRequest, api.ErrorResponse{
			Error:   "invalid_peer",
			Message: "peer is required",
			Op:      "sync",
		})
		return
	}
	synced, bytes, err := entropyMgr.SyncOnce(peer)
	if err != nil {
		writeError(w, http.StatusInternalServerError, api.ErrorResponse{
			Error:   "sync_error",
			Message: err.Error(),
			Op:      "sync",
		})
		return
	}
	writeJSON(w, http.StatusOK, api.SyncResponse{
		Synced: synced,
		Bytes:  bytes,
	})
}

func parseKey(path string) (string, error) {
	const prefix = "/v1/kv/"
	if !strings.HasPrefix(path, prefix) {
		return "", errors.New("invalid path")
	}
	key := strings.TrimPrefix(path, prefix)
	key = strings.TrimSpace(key)
	if key == "" {
		return "", errors.New("key is required")
	}
	return key, nil
}

func isExpired(payload api.ValuePayload) bool {
	if payload.TTLExpiryMS <= 0 {
		return false
	}
	return time.Now().UnixMilli() >= payload.TTLExpiryMS
}

func uniqueNodeIDs(tokens []ring.Token) []string {
	seen := make(map[string]struct{})
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		if _, ok := seen[t.Node.ID]; ok {
			continue
		}
		seen[t.Node.ID] = struct{}{}
		out = append(out, t.Node.ID)
	}
	return out
}

func parseLimit(raw string, def int) int {
	if raw == "" {
		return def
	}
	val, err := strconv.Atoi(raw)
	if err != nil || val <= 0 {
		return def
	}
	return val
}
