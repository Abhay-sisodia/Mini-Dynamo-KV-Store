package api

// Version identifies a write using LWW ordering.
type Version struct {
	TimestampMS int64  `json:"timestamp_ms"`
	NodeID      string `json:"node_id"`
}

// ValuePayload is the common value wrapper for client and internal APIs.
type ValuePayload struct {
	Value       string  `json:"value"`
	Version     Version `json:"version"`
	TTLExpiryMS int64   `json:"ttl_expiry_ms"`
	Tombstone   bool    `json:"tombstone"`
}

// PutRequest is the client PUT request body.
type PutRequest struct {
	Value      string `json:"value"`
	TTLSeconds int64  `json:"ttl_seconds"`
}

// DeleteResponse is the client DELETE response body.
type DeleteResponse struct {
	Deleted bool    `json:"deleted"`
	Version Version `json:"version"`
}

// ErrorResponse is the standard error payload for client and internal APIs.
type ErrorResponse struct {
	Error      string `json:"error"`
	Message    string `json:"message"`
	Op         string `json:"op,omitempty"`
	Required   int    `json:"required,omitempty"`
	Received   int    `json:"received,omitempty"`
	TimeoutMS  int    `json:"timeout_ms,omitempty"`
	RequestID  string `json:"request_id,omitempty"`
	RetryAfter int    `json:"retry_after_ms,omitempty"`
}

// ReplicateRequest applies a write to a replica.
type ReplicateRequest struct {
	Key string `json:"key"`
	ValuePayload
}

// HandoffItem is a hinted handoff payload entry.
type HandoffItem struct {
	Key string `json:"key"`
	ValuePayload
}

// HandoffRequest carries a batch of hinted handoff items.
type HandoffRequest struct {
	TargetNodeID string        `json:"target_node_id"`
	Items        []HandoffItem `json:"items"`
}

// KeysResponse enumerates keys for anti-entropy.
type KeysResponse struct {
	Keys []string `json:"keys"`
	Next string   `json:"next"`
}

// SyncResponse reports anti-entropy reconciliation results.
type SyncResponse struct {
	Synced int `json:"synced"`
	Bytes  int `json:"bytes"`
}

// RingResponse exposes ring status for debug.
type RingResponse struct {
	Nodes  []string `json:"nodes"`
	VNodes int      `json:"vnodes"`
}
