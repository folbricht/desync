package desync

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMountIndex(t *testing.T) {
	index, s, expected := mountTestIndex(t)
	mnt, _, _ := startMount(t, index, s, NewIndexMountFS(index, "blob1", s))

	b, err := os.ReadFile(filepath.Join(mnt, "blob1"))
	require.NoError(t, err)
	requireSameData(t, expected, b)
}

// closeCounter counts how often it's closed.
type closeCounter struct {
	*SparseMountFS
	closed atomic.Int32
}

func (c *closeCounter) Close() error {
	c.closed.Add(1)
	return c.SparseMountFS.Close()
}

// The state is saved, once, regardless of what ends the mount.
func TestMountIndexSavesState(t *testing.T) {
	index, s, expected := mountTestIndex(t)

	for name, end := range map[string]func(t *testing.T, mnt string, cancel func()){
		"interrupted": func(t *testing.T, mnt string, cancel func()) { cancel() },
		"unmounted": func(t *testing.T, mnt string, cancel func()) {
			fusermount, err := exec.LookPath("fusermount3")
			if err != nil {
				fusermount = "fusermount"
			}
			out, err := exec.Command(fusermount, "-u", mnt).CombinedOutput()
			require.NoError(t, err, string(out))
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			state := filepath.Join(dir, "state")
			ifs, err := NewSparseMountFS(index, "blob1", s, filepath.Join(dir, "sparse"), SparseFileOptions{StateSaveFile: state})
			require.NoError(t, err)
			counter := &closeCounter{SparseMountFS: ifs}
			mnt, cancel, done := startMount(t, index, s, counter)

			b, err := os.ReadFile(filepath.Join(mnt, "blob1"))
			require.NoError(t, err)
			requireSameData(t, expected, b)

			require.NoFileExists(t, state)
			end(t, mnt, cancel)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				require.FailNow(t, "still mounted")
			}

			require.EqualValues(t, 1, counter.closed.Load(), "closed")

			// All chunks were read
			saved, err := os.ReadFile(state)
			require.NoError(t, err)
			require.Equal(t, ifs.sf.loader.done.Data(false), saved)
			for i := range index.Chunks {
				require.True(t, ifs.sf.loader.done.Get(i), "chunk %d", i)
			}
		})
	}
}

// mountTestIndex returns an index, a store with its chunks, and the expected data.
func mountTestIndex(t *testing.T) (Index, Store, []byte) {
	t.Helper()
	s, err := NewLocalStore("testdata/blob1.store", StoreOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	f, err := os.Open("testdata/blob1.caibx")
	require.NoError(t, err)
	defer f.Close()
	index, err := IndexFromReader(f)
	require.NoError(t, err)
	b, err := os.ReadFile("testdata/blob1")
	require.NoError(t, err)
	return index, s, b
}

// startMount mounts an index with a file called blob1 until the end of the test. It
// returns the mount point, a function to unmount it, and a channel that is closed
// when it's no longer mounted. Skips the test if FUSE isn't available.
func startMount(t *testing.T, index Index, s Store, ifs MountFS) (string, func(), <-chan struct{}) {
	t.Helper()
	_, err := os.Stat("/dev/fuse")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skipf("FUSE is not available here: %v", err)
	}
	require.NoError(t, err)

	mnt := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	var mountErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		mountErr = MountIndex(ctx, index, ifs, mnt, s, 10)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	for start := time.Now(); ; time.Sleep(5 * time.Millisecond) {
		select {
		case <-done:
			// go-fuse reports a missing fusermount as the error from looking it
			// up, before anything of ours has run.
			var lookup *exec.Error
			if errors.As(mountErr, &lookup) && errors.Is(mountErr, fs.ErrNotExist) {
				t.Skipf("FUSE is not available here: %v", mountErr)
			}
			require.FailNow(t, "mount exited early", "%v", mountErr)
		default:
		}
		if _, err := os.Stat(filepath.Join(mnt, "blob1")); err == nil {
			return mnt, cancel, done
		}
		require.Less(t, time.Since(start), 10*time.Second, "failed to mount")
	}
}

// requireSameData fails without printing the data if it isn't as expected.
func requireSameData(t *testing.T, expected, got []byte) {
	t.Helper()
	require.Equal(t, Digest.Sum(expected), Digest.Sum(got))
}
