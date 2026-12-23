package store

import (
	"math"
	"testing"
)

func TestIntegerCost(t *testing.T) {
	for _, v := range []struct{ in, out, want int64 }{
		{0, 0, 0}, {900, 100, 1}, {999, 2, 2}, {2400, 2600, 5}, {6000, 300, 7},
		{math.MaxInt64, math.MaxInt64, 18446744073709552},
	} {
		n, err := (Usage{v.in, v.out}).Cost()
		if err != nil || n != v.want {
			t.Fatal(v, n, err)
		}
	}
	if _, err := (Usage{Prompt: -1}).Cost(); err == nil {
		t.Fatal("negative usage")
	}
}
