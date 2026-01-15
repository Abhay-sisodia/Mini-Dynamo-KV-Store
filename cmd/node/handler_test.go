package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mini-dynamo-kv/internal/config"
	"mini-dynamo-kv/internal/storage"
	"mini-dynamo-kv/pkg/api"
)

func TestHealthz(t *testing.T) {
	cfg := config.Config{}
	cfg.SelfPeer = "local"
	cfg.Peers = []string{"local"}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
}

func TestDebugRing(t *testing.T) {
	cfg := config.Config{
		Peers:      []string{"node-1", "node-2"},
		VNodeCount: 256,
		SelfPeer:   "node-1",
	}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/debug/ring", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected Content-Type application/json, got %q", ct)
	}

	var got api.RingResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if len(got.Nodes) != 2 {
		t.Fatalf("expected 2 nodes, got %d", len(got.Nodes))
	}
	found := map[string]bool{}
	for _, n := range got.Nodes {
		found[n] = true
	}
	if !found["node-1"] || !found["node-2"] {
		t.Fatalf("unexpected nodes: %#v", got.Nodes)
	}
	if got.VNodes != 256 {
		t.Fatalf("expected VNodes 256, got %d", got.VNodes)
	}
}

func TestPutGetDeleteFlow(t *testing.T) {
	cfg := config.Config{
		NodeID:       "node-1",
		MaxKeyBytes:  128,
		MaxValueBytes: 1024,
		Peers:        []string{"node-1"},
		SelfPeer:     "node-1",
	}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	putBody := `{"value":"hello","ttl_seconds":0}`
	putReq := httptest.NewRequest(http.MethodPut, "/v1/kv/key1", strings.NewReader(putBody))
	putRec := httptest.NewRecorder()
	handler.ServeHTTP(putRec, putReq)

	if putRec.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", putRec.Code)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/v1/kv/key1", nil)
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)

	if getRec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", getRec.Code)
	}
	var getResp api.ValuePayload
	if err := json.Unmarshal(getRec.Body.Bytes(), &getResp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if getResp.Value != "hello" {
		t.Fatalf("expected value hello, got %q", getResp.Value)
	}

	delReq := httptest.NewRequest(http.MethodDelete, "/v1/kv/key1", nil)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)

	if delRec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", delRec.Code)
	}

	getAfterDelReq := httptest.NewRequest(http.MethodGet, "/v1/kv/key1", nil)
	getAfterDelRec := httptest.NewRecorder()
	handler.ServeHTTP(getAfterDelRec, getAfterDelReq)

	if getAfterDelRec.Code != http.StatusNotFound {
		t.Fatalf("expected status 404, got %d", getAfterDelRec.Code)
	}
}

func TestPutInvalidJSON(t *testing.T) {
	cfg := config.Config{
		NodeID: "node-1",
		Peers:  []string{"node-1"},
		SelfPeer: "node-1",
	}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodPut, "/v1/kv/key1", strings.NewReader("{"))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
	var errResp api.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "invalid_json" {
		t.Fatalf("expected invalid_json error, got %q", errResp.Error)
	}
}

func TestPutValueTooLarge(t *testing.T) {
	cfg := config.Config{
		NodeID:       "node-1",
		MaxKeyBytes:  128,
		MaxValueBytes: 3,
		Peers:        []string{"node-1"},
		SelfPeer:     "node-1",
	}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodPut, "/v1/kv/key1", strings.NewReader(`{"value":"abcd","ttl_seconds":0}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
	var errResp api.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "value_too_large" {
		t.Fatalf("expected value_too_large error, got %q", errResp.Error)
	}
}

func TestPutKeyTooLarge(t *testing.T) {
	cfg := config.Config{
		NodeID:      "node-1",
		MaxKeyBytes: 3,
		Peers:       []string{"node-1"},
		SelfPeer:    "node-1",
	}
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodPut, "/v1/kv/longkey", strings.NewReader(`{"value":"ok","ttl_seconds":0}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected status 400, got %d", rec.Code)
	}
	var errResp api.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "key_too_large" {
		t.Fatalf("expected key_too_large error, got %q", errResp.Error)
	}
}

func TestInternalReplicateAppliesNewer(t *testing.T) {
	cfg := config.Config{NodeID: "node-1"}
	cfg.Peers = []string{"node-1"}
	cfg.SelfPeer = "node-1"
	store := storage.NewMemoryStore()
	handler := buildHandler(cfg, store, nil, nil, nil, nil)

	initial := api.ReplicateRequest{
		Key: "k1",
		ValuePayload: api.ValuePayload{
			Value: "old",
			Version: api.Version{
				TimestampMS: 1,
				NodeID:      "a",
			},
		},
	}
	body, _ := json.Marshal(initial)
	req := httptest.NewRequest(http.MethodPost, "/internal/replicate", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	newer := api.ReplicateRequest{
		Key: "k1",
		ValuePayload: api.ValuePayload{
			Value: "new",
			Version: api.Version{
				TimestampMS: 2,
				NodeID:      "a",
			},
		},
	}
	body, _ = json.Marshal(newer)
	req = httptest.NewRequest(http.MethodPost, "/internal/replicate", strings.NewReader(string(body)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	got, ok, err := store.Get("k1")
	if err != nil || !ok {
		t.Fatalf("expected k1 to exist")
	}
	if got.Value != "new" {
		t.Fatalf("expected value new, got %q", got.Value)
	}
}

func TestInternalReplicateRejectsOlder(t *testing.T) {
	cfg := config.Config{NodeID: "node-1"}
	cfg.Peers = []string{"node-1"}
	cfg.SelfPeer = "node-1"
	store := storage.NewMemoryStore()
	handler := buildHandler(cfg, store, nil, nil, nil, nil)

	current := api.ReplicateRequest{
		Key: "k1",
		ValuePayload: api.ValuePayload{
			Value: "current",
			Version: api.Version{
				TimestampMS: 5,
				NodeID:      "a",
			},
		},
	}
	body, _ := json.Marshal(current)
	req := httptest.NewRequest(http.MethodPost, "/internal/replicate", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}

	older := api.ReplicateRequest{
		Key: "k1",
		ValuePayload: api.ValuePayload{
			Value: "old",
			Version: api.Version{
				TimestampMS: 2,
				NodeID:      "a",
			},
		},
	}
	body, _ = json.Marshal(older)
	req = httptest.NewRequest(http.MethodPost, "/internal/replicate", strings.NewReader(string(body)))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected status 409, got %d", rec.Code)
	}
}

func TestInternalHandoffAppliesItems(t *testing.T) {
	cfg := config.Config{NodeID: "node-1"}
	cfg.Peers = []string{"node-1"}
	cfg.SelfPeer = "node-1"
	store := storage.NewMemoryStore()
	handler := buildHandler(cfg, store, nil, nil, nil, nil)

	reqBody := api.HandoffRequest{
		TargetNodeID: "node-1",
		Items: []api.HandoffItem{
			{
				Key: "k1",
				ValuePayload: api.ValuePayload{
					Value: "v1",
					Version: api.Version{
						TimestampMS: 1,
						NodeID:      "a",
					},
				},
			},
			{
				Key: "k2",
				ValuePayload: api.ValuePayload{
					Value: "v2",
					Version: api.Version{
						TimestampMS: 1,
						NodeID:      "a",
					},
				},
			},
		},
	}
	body, _ := json.Marshal(reqBody)
	req := httptest.NewRequest(http.MethodPost, "/internal/handoff", strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	if _, ok, _ := store.Get("k1"); !ok {
		t.Fatalf("expected k1 to exist")
	}
	if _, ok, _ := store.Get("k2"); !ok {
		t.Fatalf("expected k2 to exist")
	}
}

func TestInternalKeysLists(t *testing.T) {
	cfg := config.Config{NodeID: "node-1"}
	cfg.Peers = []string{"node-1"}
	cfg.SelfPeer = "node-1"
	store := storage.NewMemoryStore()
	_, _ = store.Put("a", api.ValuePayload{Value: "1"})
	_, _ = store.Put("b", api.ValuePayload{Value: "2"})
	handler := buildHandler(cfg, store, nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/internal/keys?limit=1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	var resp api.KeysResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(resp.Keys) != 1 {
		t.Fatalf("expected 1 key, got %d", len(resp.Keys))
	}
	if resp.Next == "" {
		t.Fatalf("expected next cursor")
	}
}

func TestMetricsEndpoint(t *testing.T) {
	cfg := config.Config{NodeID: "node-1"}
	cfg.Peers = []string{"node-1"}
	cfg.SelfPeer = "node-1"
	handler := buildHandler(cfg, storage.NewMemoryStore(), nil, nil, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "requests_total") {
		t.Fatalf("expected metrics output")
	}
}
