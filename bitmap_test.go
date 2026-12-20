package desync

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBitmap(t *testing.T) {
	for n, size := range map[int]int{0: 0, 1: 1, 8: 1, 9: 2, 16: 2, 17: 3} {
		require.Len(t, newBitmap(n), size, "%d bits", n)
	}

	b := newBitmap(20)
	set := map[int]bool{0: true, 3: true, 7: true, 8: true, 19: true}
	for i := range set {
		b.set(i)
		b.set(i) // no effect if it's set already
	}
	for i := range 20 {
		require.Equal(t, set[i], b.get(i), "bit %d", i)
	}

	// The layout is that of the state files
	require.Equal(t, bitmap{0b10001001, 0b00000001, 0b00001000}, b)
}
