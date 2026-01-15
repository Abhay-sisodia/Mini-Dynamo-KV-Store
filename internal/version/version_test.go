package version

import (
	"testing"

	"mini-dynamo-kv/pkg/api"
)

func TestCompare(t *testing.T) {
	a := api.Version{TimestampMS: 2, NodeID: "b"}
	b := api.Version{TimestampMS: 1, NodeID: "c"}
	if got := Compare(a, b); got != 1 {
		t.Fatalf("expected a>b, got %d", got)
	}
	if got := Compare(b, a); got != -1 {
		t.Fatalf("expected b<a, got %d", got)
	}

	c1 := api.Version{TimestampMS: 5, NodeID: "a"}
	c2 := api.Version{TimestampMS: 5, NodeID: "b"}
	if got := Compare(c1, c2); got != -1 {
		t.Fatalf("expected node a < node b, got %d", got)
	}
	if got := Compare(c2, c1); got != 1 {
		t.Fatalf("expected node b > node a, got %d", got)
	}

	if got := Compare(c1, c1); got != 0 {
		t.Fatalf("expected equal, got %d", got)
	}
}
