//go:build !windows && !netbsd && !openbsd && !dragonfly

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/folbricht/desync"
	"github.com/spf13/cobra"
)

type mountIndexOptions struct {
	cmdStoreOptions
	stores    []string
	cache     string
	storeFile string
	corFile   string
	desync.SparseFileOptions
}

func newMountIndexCommand(ctx context.Context) *cobra.Command {
	var opt mountIndexOptions

	cmd := &cobra.Command{
		Use:   "mount-index <index> <mountpoint>",
		Short: "FUSE mount an index file",
		Long: `FUSE mount of the blob in the index file. It makes the (single) file in
the index available for read access. Use 'extract' if the goal is to
assemble the whole blob locally as that is more efficient. Use '-' to read
the index from STDIN.

When a Copy-on-Read file is given (with --cor-file), the file is used as a fast cache.
All chunks that are accessed by the mount are retrieved from the store and written into
the file as read operations are performed. Once all chunks have been accessed, the COR
file is fully populated. If --cor-state-save is given, a state file is written on
termination (and on SIGHUP) containing information about which chunks of the index have
or have not been read. A state file is only valid for one cache file and one index.
When re-using it with a different index, data corruption can occur. If it doesn't match
the cache file, like when that is new, it's replaced with a blank state on start. When
using the same file for --cor-state-init, the chunks in it are loaded first, but need to
be loaded again as they are read if the command isn't able to save the state at the end.

This command supports the --store-file option which can be used to define the stores
and caches in a JSON file. The config can then be reloaded by sending a SIGHUP without
having to unmount and remount. This can be done under load as well.
`,
		Example: `  desync mount-index -s http://192.168.1.1/ file.caibx /mnt/blob
  desync mount-index -s /path/to/store --cor-file /var/tmp/blob.cor blob.caibx /mnt/blob
`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runMountIndex(ctx, opt, args)
		},
		SilenceUsage: true,
	}
	flags := cmd.Flags()
	flags.StringSliceVarP(&opt.stores, "store", "s", nil, "source store(s)")
	flags.StringVarP(&opt.cache, "cache", "c", "", "store to be used as cache")
	flags.StringVar(&opt.storeFile, "store-file", "", "read store arguments from a file, supports reload on SIGHUP")
	flags.StringVarP(&opt.corFile, "cor-file", "", "", "use a copy-on-read sparse file as cache")
	flags.StringVarP(&opt.StateSaveFile, "cor-state-save", "", "", "file to store the copy-on-read state in on exit or SIGHUP")
	flags.StringVarP(&opt.StateInitFile, "cor-state-init", "", "", "state file to initialize the copy-on-read cache from")
	flags.IntVarP(&opt.StateInitConcurrency, "cor-init-n", "", 10, "number of goroutines to use for initialization (with --cor-state-init)")
	addStoreOptions(&opt.cmdStoreOptions, flags)
	return cmd
}

func runMountIndex(ctx context.Context, opt mountIndexOptions, args []string) error {
	if err := opt.cmdStoreOptions.validate(); err != nil {
		return err
	}

	indexFile := args[0]
	mountPoint := args[1]
	mountFName := strings.TrimSuffix(filepath.Base(indexFile), filepath.Ext(indexFile))

	// Parse the store locations, open the stores and add a cache if requested
	s, err := mountIndexStore(opt)
	if err != nil {
		return err
	}

	// When a store file is used, it's possible to reload the store setup from it
	// on the fly. Wrap the store into a SwapStore and start a handler for SIGHUP,
	// reloading the store config from file.
	if opt.storeFile != "" {
		s = desync.NewSwapStore(s)

		go func() {
			for range sighup {
				newStore, err := mountIndexStore(opt)
				if err != nil {
					fmt.Fprintln(stderr, "failed to reload configuration:", err)
					continue
				}
				if store, ok := s.(*desync.SwapStore); ok {
					if err := store.Swap(newStore); err != nil {
						fmt.Fprintln(stderr, "failed to reload configuration:", err)
					}
				}
			}
		}()
	}

	defer s.Close()

	// Read the index
	idx, err := readCaibxFile(indexFile, opt.cmdStoreOptions)
	if err != nil {
		return err
	}

	// Pick a filesystem based on the options
	var ifs desync.MountFS
	if opt.corFile != "" {
		fs, err := desync.NewSparseMountFS(idx, mountFName, s, opt.corFile, opt.SparseFileOptions)
		if err != nil {
			return err
		}

		// Save state file on SIGHUP
		sighup := make(chan os.Signal, 1)
		signal.Notify(sighup, syscall.SIGHUP)
		go func() {
			for range sighup {
				if err := fs.WriteState(); err != nil {
					fmt.Fprintln(os.Stderr, "failed to save state:", err)
				}
			}
		}()

		ifs = fs
	} else {
		ifs = desync.NewIndexMountFS(idx, mountFName, s)
	}

	// Mount it
	return desync.MountIndex(ctx, idx, ifs, mountPoint, s, opt.n)
}

// Reads the store-related command line options and returns the appropriate store.
func mountIndexStore(opt mountIndexOptions) (desync.Store, error) {
	stores := opt.stores
	cache := opt.cache

	var err error
	if opt.storeFile != "" {
		if len(stores) != 0 {
			return nil, errors.New("--store and --store-file can't be used together")
		}
		if cache != "" {
			return nil, errors.New("--cache and --store-file can't be used together")
		}
		stores, cache, err = readStoreFile(opt.storeFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read store-file '%s': %w", opt.storeFile, err)
		}
	}

	// Got to have at least one upstream store
	if len(stores) == 0 {
		return nil, errors.New("no store provided")
	}
	return MultiStoreWithCache(opt.cmdStoreOptions, cache, stores...)
}
