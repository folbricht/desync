package desync

// bitmap is a list of bits, stored in bytes starting with the least significant
// bit. It's written to the state files of sparse files as is, so the layout can't
// change.
type bitmap []byte

// newBitmap returns a bitmap with room for n bits, all of them 0.
func newBitmap(n int) bitmap {
	return make(bitmap, (n+7)/8)
}

// get returns true if bit i is set.
func (b bitmap) get(i int) bool {
	return b[i/8]&(1<<(i%8)) != 0
}

// set sets bit i to 1.
func (b bitmap) set(i int) {
	b[i/8] |= 1 << (i % 8)
}
