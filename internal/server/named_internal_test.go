package server

import (
	"fmt"
	"testing"
)

func TestPutBounded(t *testing.T) {
	var m map[string]int
	for i := range 2 * slugsHeld {
		m = putBounded(m, fmt.Sprint(i), i)
		if got, ok := m[fmt.Sprint(i)]; !ok || got != i || len(m) > slugsHeld {
			t.Fatalf("%d: %v %v, %d held", i, got, ok, len(m))
		}
	}
	last := fmt.Sprint(2*slugsHeld - 1)
	if m = putBounded(m, last, 7); m[last] != 7 || len(m) != slugsHeld {
		t.Errorf("%d, %d held", m[last], len(m))
	}
}
