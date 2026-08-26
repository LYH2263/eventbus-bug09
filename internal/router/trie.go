package router

import "strings"

// TrieNode supports prefix topic indexing for diagnostics.
type TrieNode struct {
	Children map[string]*TrieNode
	Subs     []string
}

func NewTrieNode() *TrieNode {
	return &TrieNode{Children: make(map[string]*TrieNode)}
}

func (t *TrieNode) Insert(path string, subID string) {
	parts := strings.Split(path, "/")
	node := t
	for _, p := range parts {
		if node.Children[p] == nil {
			node.Children[p] = NewTrieNode()
		}
		node = node.Children[p]
	}
	node.Subs = append(node.Subs, subID)
}
