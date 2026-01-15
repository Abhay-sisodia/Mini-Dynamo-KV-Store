# API Contracts

This document defines the client and internal HTTP APIs.

## Common

- Content-Type: application/json
- Optional headers:
  - X-Request-Id: client-supplied request id
  - X-Consistency-R: per-request read quorum override
  - X-Consistency-W: per-request write quorum override

## Error model

All non-2xx responses use a common error body.

```
{
  "error": "quorum_not_met",
  "message": "write quorum not met",
  "op": "put",
  "required": 2,
  "received": 1,
  "timeout_ms": 250,
  "request_id": "abc-123",
  "retry_after_ms": 500
}
```

Common error codes

- 400 Bad Request: invalid input or missing fields
- 401 Unauthorized: invalid API token (optional)
- 404 Not Found: key missing
- 409 Conflict: version is older or conditional write failed
- 503 Service Unavailable: quorum not met or node not ready
- 504 Gateway Timeout: replica calls timed out

## Client API

### PUT /v1/kv/{key}

Request

```
{
  "value": "...",
  "ttl_seconds": 60
}
```

Responses

- 200 OK: updated existing key
- 201 Created: created new key
- 409 Conflict: conditional write failed (optional)
- 503 Service Unavailable: quorum not met

Response body

```
{
  "value": "...",
  "version": {
    "timestamp_ms": 0,
    "node_id": "node-1"
  },
  "ttl_expiry_ms": 0,
  "tombstone": false
}
```

### GET /v1/kv/{key}

Responses

- 200 OK: key found
- 404 Not Found
- 503 Service Unavailable: quorum not met

Response body

```
{
  "value": "...",
  "version": {
    "timestamp_ms": 0,
    "node_id": "node-1"
  },
  "ttl_expiry_ms": 0,
  "tombstone": false
}
```

### DELETE /v1/kv/{key}

Responses

- 200 OK: deleted
- 404 Not Found
- 503 Service Unavailable: quorum not met

Response body

```
{
  "deleted": true,
  "version": {
    "timestamp_ms": 0,
    "node_id": "node-1"
  }
}
```

### GET /healthz

Responses

- 200 OK

### GET /debug/ring

Responses

- 200 OK

Response body

```
{
  "nodes": ["node-1", "node-2"],
  "vnodes": 256
}
```

## Internal API

### POST /internal/replicate

Request

```
{
  "key": "...",
  "value": "...",
  "version": {
    "timestamp_ms": 0,
    "node_id": "node-1"
  },
  "ttl_expiry_ms": 0,
  "tombstone": false
}
```

Responses

- 200 OK
- 409 Conflict: version is older
- 500 Internal Server Error

### POST /internal/handoff

Request

```
{
  "target_node_id": "node-2",
  "items": [
    {
      "key": "...",
      "value": "...",
      "version": {
        "timestamp_ms": 0,
        "node_id": "node-1"
      },
      "ttl_expiry_ms": 0,
      "tombstone": false
    }
  ]
}
```

Responses

- 200 OK
- 500 Internal Server Error

### GET /internal/keys?range=...

Responses

- 200 OK

Response body

```
{
  "keys": ["k1", "k2"],
  "next": "cursor-or-empty"
}
```

### GET /internal/sync?range=...

Responses

- 200 OK

Response body

```
{
  "synced": 0,
  "bytes": 0
}
```
