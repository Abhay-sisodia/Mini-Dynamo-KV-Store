package version

import "mini-dynamo-kv/pkg/api"

// Compare compares two versions for LWW ordering.
// Returns 1 if a > b, -1 if a < b, 0 if equal.
func Compare(a, b api.Version) int {
	if a.TimestampMS > b.TimestampMS {
		return 1
	}
	if a.TimestampMS < b.TimestampMS {
		return -1
	}
	if a.NodeID > b.NodeID {
		return 1
	}
	if a.NodeID < b.NodeID {
		return -1
	}
	return 0
}
