package chunkers

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSegmentAwareSmallSegmentBreakpoint(t *testing.T) {
	// Values of 4 GiB and above don't wrap around
	options, err := parseSegmentAwareChunkerOptions("smallSegmentBreakpoint=4194305")
	require.NoError(t, err)
	require.Equal(t, uint64(4194305*1024), options.smallSegmentBreakpoint)

	_, err = parseSegmentAwareChunkerOptions("smallSegmentBreakpoint=18014398509481984")
	require.ErrorContains(t, err, "invalid smallSegmentBreakpoint")
}
