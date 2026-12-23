package store

import (
	"testing"
	"time"
)

func TestCursor(t *testing.T) {
	p := Position{ID: 1<<54 + 1, CreatedAt: time.Date(2026, 1, 2, 13, 14, 15, 123456000, time.FixedZone("local", 8*3600))}
	got, err := ParseCursor(p.cursor())
	if err != nil || got.ID != p.ID || !got.CreatedAt.Equal(p.CreatedAt) {
		t.Fatalf("round trip: %v, %v", got, err)
	}
	for _, bad := range []string{"", "!", p.cursor() + "A", Position{ID: -1}.cursor(), Position{ID: 0}.cursor()} {
		if _, err := ParseCursor(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
