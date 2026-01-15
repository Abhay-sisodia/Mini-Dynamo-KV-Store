package ring

import "testing"

func TestNodeForKeyStable(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	r, err := New(nodes, 8)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	key := "user:123"
	n1 := r.NodeForKey(key)
	n2 := r.NodeForKey(key)
	if n1.ID != n2.ID {
		t.Fatalf("expected stable mapping, got %s vs %s", n1.ID, n2.ID)
	}
}

func TestReplicaSetDistinct(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	r, err := New(nodes, 4)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	replicas := r.ReplicaSet("k", 3)
	if len(replicas) != 3 {
		t.Fatalf("expected 3 replicas, got %d", len(replicas))
	}

	seen := map[string]bool{}
	for _, n := range replicas {
		if seen[n.ID] {
			t.Fatalf("duplicate replica %s", n.ID)
		}
		seen[n.ID] = true
	}
}

func TestReplicaSetHandlesSmallRF(t *testing.T) {
	nodes := []Node{{ID: "a"}, {ID: "b"}}
	r, err := New(nodes, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	replicas := r.ReplicaSet("k", 1)
	if len(replicas) != 1 {
		t.Fatalf("expected 1 replica, got %d", len(replicas))
	}
}
