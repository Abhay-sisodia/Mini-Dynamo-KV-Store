package ring

import (
	"errors"
	"hash/fnv"
	"sort"
)

// Node represents a physical node in the ring.
type Node struct {
	ID string
}

// Token represents a vnode token mapped to a node.
type Token struct {
	Value uint64
	Node  Node
}

// Ring implements consistent hashing with virtual nodes.
type Ring struct {
	tokens     []Token
	vnodeCount int
}

// New builds a ring for the provided nodes and vnode count.
func New(nodes []Node, vnodeCount int) (*Ring, error) {
	if vnodeCount < 1 {
		return nil, errors.New("vnodeCount must be >= 1")
	}
	if len(nodes) == 0 {
		return nil, errors.New("nodes required")
	}

	tokens := make([]Token, 0, len(nodes)*vnodeCount)
	for _, n := range nodes {
		for i := 0; i < vnodeCount; i++ {
			tokens = append(tokens, Token{
				Value: hashVNode(n.ID, i),
				Node:  n,
			})
		}
	}

	sort.Slice(tokens, func(i, j int) bool {
		return tokens[i].Value < tokens[j].Value
	})

	return &Ring{
		tokens:     tokens,
		vnodeCount: vnodeCount,
	}, nil
}

// NodeForKey returns the primary node for the key.
func (r *Ring) NodeForKey(key string) Node {
	idx := r.tokenIndexForKey(key)
	return r.tokens[idx].Node
}

// ReplicaSet returns RF distinct nodes in ring order starting at the key's token.
func (r *Ring) ReplicaSet(key string, rf int) []Node {
	if rf <= 0 {
		return nil
	}
	seen := make(map[string]struct{})
	out := make([]Node, 0, rf)
	start := r.tokenIndexForKey(key)
	for i := 0; i < len(r.tokens) && len(out) < rf; i++ {
		token := r.tokens[(start+i)%len(r.tokens)]
		if _, ok := seen[token.Node.ID]; ok {
			continue
		}
		seen[token.Node.ID] = struct{}{}
		out = append(out, token.Node)
	}
	return out
}

// Tokens returns a copy of the tokens in sorted order.
func (r *Ring) Tokens() []Token {
	out := make([]Token, len(r.tokens))
	copy(out, r.tokens)
	return out
}

// VNodeCount returns the configured vnode count.
func (r *Ring) VNodeCount() int {
	return r.vnodeCount
}

func (r *Ring) tokenIndexForKey(key string) int {
	h := hashKey(key)
	idx := sort.Search(len(r.tokens), func(i int) bool {
		return r.tokens[i].Value >= h
	})
	if idx == len(r.tokens) {
		idx = 0
	}
	return idx
}

func hashKey(key string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return h.Sum64()
}

func hashVNode(nodeID string, vnode int) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(nodeID))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte{byte(vnode >> 24), byte(vnode >> 16), byte(vnode >> 8), byte(vnode)})
	return h.Sum64()
}
