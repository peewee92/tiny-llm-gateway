package moderation

import (
	"os"
	"strings"
)

const defaults = "forbidden_secret,ban_test_word,违法测试词"

type node struct {
	children map[rune]*node
	terminal bool
}

// Filter is immutable after construction and shared across requests.
type Filter struct{ root node }

func FromEnv() *Filter {
	return New(os.Getenv("BLOCKED_KEYWORDS"))
}

func New(words string) *Filter {
	f := &Filter{}
	for _, word := range strings.Split(strings.ToLower(words), ",") {
		word = strings.TrimSpace(word)
		if word == "" {
			continue
		}
		n := &f.root
		for _, c := range word {
			if n.children == nil {
				n.children = make(map[rune]*node)
			}
			if n.children[c] == nil {
				n.children[c] = &node{}
			}
			n = n.children[c]
		}
		n.terminal = true
	}
	if len(f.root.children) == 0 {
		return New(defaults)
	}
	return f
}

// Scan each message separately. Text blocks within it are contiguous.
func (f *Filter) Blocked(messages []string) bool {
	for _, msg := range messages {
		msg = strings.ToLower(msg)
		for start := range msg {
			n := &f.root
			for _, c := range msg[start:] {
				n = n.children[c]
				if n == nil {
					break
				}
				if n.terminal {
					return true
				}
			}
		}
	}
	return false
}
