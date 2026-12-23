package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/folbricht/desync"
	"github.com/folbricht/desync/pkg/chunkers"
	"github.com/folbricht/tempfile"
	"github.com/spf13/cobra"
)

type extractOptions struct {
	cmdStoreOptions
	stores                 []string
	cache                  string
	seeds                  []string
	seedDirs               []string
	inPlace                bool
	printStats             bool
	skipInvalidSeeds       bool
	regenerateInvalidSeeds bool
	indexRegenChunker      string
}

func newExtractCommand(ctx context.Context) *cobra.Command {
	var opt extractOptions

	cmd := &cobra.Command{
		Use:   "extract <index> <output>",
		Short: "Read an index and build a blob from it",
		Long: `Reads an index and builds a blob reading chunks from one or more chunk stores.
Use '-' to read the index from STDIN.

When using -k, the blob will be extracted in-place utilizing existing data and
the target file will not be deleted on error. This can be used to restart a
failed prior extraction without having to retrieve completed chunks again.

Multiple optional seed indexes can be given with --seed. The matching blob
should have the same name as the index file without the .caibx extension. If
the blob data is in another location, or has a different name, the path can be
set explicitly by appending a colon and the data path to the index path, as in
--seed <index>:<blob>. If several seed files and indexes are available, the
--seed-dir option can be used to automatically select all .caibx files in a
directory as seeds, expecting the matching blobs next to them.

If a seed is invalid, the extract operation is aborted by default. With
--skip-invalid-seeds, invalid seeds are discarded and the extraction continues
without them. Alternatively, --regenerate-invalid-seeds regenerates invalid
seed indexes in memory from the available data; neither data nor indexes are
changed on disk. A seed index that can't be read because it's corrupted, for
example empty or truncated, is an invalid seed as well. It's regenerated with
the chunk sizes of the index to extract. A missing seed index is always an
error. Seeds are validated once before extraction begins. If a seed
file is modified while the extraction is running, the target is verified
afterwards and chunks that don't match are taken from the store.`,
		Example: `  desync extract -s http://192.168.1.1/ -c /path/to/local file.caibx largefile.bin
  desync extract -s /mnt/store -s /tmp/other/store file.tar.caibx file.tar
  desync extract -s /mnt/store --seed /mnt/v1.caibx v2.caibx v2.vmdk
  desync extract -s /mnt/store --seed /tmp/v1.caibx:/mnt/v1 v2.caibx v2.vmdk`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runExtract(ctx, opt, args)
		},
		SilenceUsage: true,
	}
	flags := cmd.Flags()
	flags.StringSliceVarP(&opt.stores, "store", "s", nil, "source store(s)")
	flags.StringSliceVar(&opt.seeds, "seed", nil, "seed indexes")
	flags.StringSliceVar(&opt.seedDirs, "seed-dir", nil, "directory with seed index files")
	flags.BoolVar(&opt.skipInvalidSeeds, "skip-invalid-seeds", false, "skip seeds with invalid chunks or a corrupted index")
	flags.BoolVar(&opt.regenerateInvalidSeeds, "regenerate-invalid-seeds", false, "regenerate seed indexes that are corrupted or have invalid chunks")
	// TODO: pass chunker options too. Pretty sure all of that should be done per-seed, or stored as some extended info in .caibx.
	flags.StringVar(&opt.indexRegenChunker, "index-regeneration-chunker", chunkers.DefaultChunkerName, "chunker to use for seed regeneration")
	flags.StringVarP(&opt.cache, "cache", "c", "", "store to be used as cache")
	flags.BoolVarP(&opt.inPlace, "in-place", "k", false, "extract the file in place and keep it in case of error")
	flags.BoolVarP(&opt.printStats, "print-stats", "", false, "print extraction statistics to stdout when done")
	addStoreOptions(&opt.cmdStoreOptions, flags)

	return cmd
}

func runExtract(ctx context.Context, opt extractOptions, args []string) error {
	if err := opt.cmdStoreOptions.validate(); err != nil {
		return err
	}

	inFile := args[0]
	outFile := args[1]
	if inFile == outFile {
		return errors.New("input and output filenames match")
	}

	// Checkout the store
	if len(opt.stores) == 0 {
		return errors.New("no store provided")
	}

	if opt.skipInvalidSeeds && opt.regenerateInvalidSeeds {
		return errors.New("is not possible to use at the same time --skip-invalid-seeds and --regenerate-invalid-seeds")
	}

	// Seeds are only regenerated once they turn out to be invalid, check the
	// chunker before doing any work
	if chunkers.FindChunkerByName(opt.indexRegenChunker) == nil {
		return fmt.Errorf("unknown chunker '%s' for --index-regeneration-chunker", opt.indexRegenChunker)
	}

	workers, err := opt.storeWorkers(append([]string{opt.cache}, opt.stores...)...)
	if err != nil {
		return err
	}
	opt.workers = workers

	// Parse the store locations, open the stores and add a cache is requested
	var s desync.Store
	s, err = MultiStoreWithCache(opt.cmdStoreOptions, opt.cache, opt.stores...)
	if err != nil {
		return err
	}
	defer s.Close()

	// Read the input
	idx, err := readCaibxFile(inFile, opt.cmdStoreOptions)
	if err != nil {
		return err
	}

	// Seeds are regenerated with the chunk sizes in their index. If that can't be
	// read, use those of the index to extract since chunks are unlikely to match
	// with any other.
	chunkerParams := chunkers.DefaultChunkerParams()
	chunkerParams.Min = idx.Index.ChunkSizeMin
	chunkerParams.Avg = idx.Index.ChunkSizeAvg
	chunkerParams.Max = idx.Index.ChunkSizeMax
	indexRegenSettings := desync.IndexRegenerationSettings{ChunkingSettings: chunkers.ChunkingSettings{
		ChunkerName: opt.indexRegenChunker, ChunkerParams: chunkerParams,
	}}

	// Build a list of seeds if any were given in the command line
	seeds, err := readSeeds(ctx, outFile, opt, indexRegenSettings)
	if err != nil {
		return err
	}

	// Expand the list of seeds with all found in provided directories
	dSeeds, err := readSeedDirs(ctx, outFile, inFile, opt, indexRegenSettings)
	if err != nil {
		return err
	}
	seeds = append(seeds, dSeeds...)

	// By default, bail out if we encounter an invalid seed
	invalidSeedAction := desync.InvalidSeedActionBailOut
	if opt.skipInvalidSeeds {
		invalidSeedAction = desync.InvalidSeedActionSkip
	} else if opt.regenerateInvalidSeeds {
		invalidSeedAction = desync.InvalidSeedActionRegenerate
	}
	assembleOpt := desync.AssembleOptions{
		N:                 workers,
		InvalidSeedAction: invalidSeedAction,
	}

	var stats *desync.ExtractStats
	if opt.inPlace {
		stats, err = writeInplace(ctx, outFile, idx, s, seeds, assembleOpt)
	} else {
		stats, err = writeWithTmpFile(ctx, outFile, idx, s, seeds, assembleOpt)
	}
	if err != nil {
		return err
	}
	if opt.printStats {
		return printJSON(stdout, stats)
	}
	return nil
}

func writeWithTmpFile(ctx context.Context, name string, idx desync.Index, s desync.Store, seeds []desync.Seed, assembleOpt desync.AssembleOptions) (*desync.ExtractStats, error) {
	// Prepare a tempfile that'll hold the output during processing. Close it, we
	// just need the name here since it'll be opened multiple times during write.
	// Also make sure it gets removed regardless of any errors below.
	var stats *desync.ExtractStats
	tmp, err := tempfile.NewMode(filepath.Dir(name), "."+filepath.Base(name), 0644)
	if err != nil {
		return stats, err
	}
	// Reopened by name below, so nothing is lost by discarding these.
	_ = tmp.Close()
	defer func() { _ = os.Remove(tmp.Name()) }()

	// Build the blob from the chunks, writing everything into the tempfile
	if stats, err = writeInplace(ctx, tmp.Name(), idx, s, seeds, assembleOpt); err != nil {
		return stats, err
	}

	// Rename the tempfile to the output file
	return stats, os.Rename(tmp.Name(), name)
}

func writeInplace(ctx context.Context, name string, idx desync.Index, s desync.Store, seeds []desync.Seed, assembleOpt desync.AssembleOptions) (*desync.ExtractStats, error) {
	// Build the blob from the chunks, writing everything into given filename
	return desync.AssembleFile(ctx, name, idx, s, seeds, assembleOpt)
}

// readSeed loads the index of a seed. If the index is corrupted, it's regenerated
// from srcFile or skipped if enabled in the options. The returned seed is nil if
// it was skipped.
func readSeed(ctx context.Context, dstFile, srcIndexFile, srcFile string, opt extractOptions, indexRegenSettings desync.IndexRegenerationSettings) (desync.Seed, error) {
	srcIndex, err := readCaibxFile(srcIndexFile, opt.cmdStoreOptions)
	var invalid desync.IndexInvalid
	if errors.As(err, &invalid) {
		switch {
		case opt.skipInvalidSeeds:
			desync.Log.Warn("Unable to read seed index, skipping the seed", "error", err)
			return nil, nil
		case opt.regenerateInvalidSeeds:
			desync.Log.Warn("Unable to read seed index, regenerating it", "error", err)
			srcIndex, _, err = desync.IndexFromFile(ctx, srcFile, opt.cpuWorkers(), indexRegenSettings.ChunkingSettings, desync.NewProgressBar("Chunking Seed "))
		}
	}
	if err != nil {
		return nil, err
	}
	return desync.NewFileSeed(dstFile, srcFile, srcIndex, indexRegenSettings)
}

func readSeeds(ctx context.Context, dstFile string, opt extractOptions, indexRegenSettings desync.IndexRegenerationSettings) ([]desync.Seed, error) {
	var seeds []desync.Seed
	for _, seedInfo := range opt.seeds {
		var (
			srcIndexFile string
			srcFile      string
		)

		if strings.HasSuffix(seedInfo, ".caibx") {
			srcIndexFile = seedInfo
			srcFile = strings.TrimSuffix(srcIndexFile, ".caibx")
		} else {
			seedArray := strings.Split(seedInfo, ":")
			if len(seedArray) < 2 {
				return nil, fmt.Errorf("the provided seed argument %q seems to be malformed", seedInfo)
			} else if len(seedArray) > 2 {
				// In the future we might add the ability to specify some additional options for the seeds.
				desync.Log.Warn("Seed options are reserved for future use", "seed", seedInfo)
			}
			srcIndexFile = seedArray[0]
			srcFile = seedArray[1]
		}

		seed, err := readSeed(ctx, dstFile, srcIndexFile, srcFile, opt, indexRegenSettings)
		if err != nil {
			return nil, err
		}
		if seed != nil {
			seeds = append(seeds, seed)
		}
	}
	return seeds, nil
}

func readSeedDirs(ctx context.Context, dstFile, dstIdxFile string, opt extractOptions, indexRegenSettings desync.IndexRegenerationSettings) ([]desync.Seed, error) {
	var seeds []desync.Seed
	absIn, err := filepath.Abs(dstIdxFile)
	if err != nil {
		return nil, err
	}
	for _, dir := range opt.seedDirs {
		err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() {
				return nil
			}
			if filepath.Ext(path) != ".caibx" {
				return nil
			}
			abs, err := filepath.Abs(path)
			if err != nil {
				return err
			}
			// The index we're trying to extract may be in the same dir, skip it
			if abs == absIn {
				return nil
			}
			// Expect the blob to be there next to the index file, skip the index if not
			srcFile := strings.TrimSuffix(path, ".caibx")
			if _, err := os.Stat(srcFile); err != nil {
				return nil
			}
			// Read the index and add it to the list of seeds
			seed, err := readSeed(ctx, dstFile, path, srcFile, opt, indexRegenSettings)
			if err != nil {
				return err
			}
			if seed != nil {
				seeds = append(seeds, seed)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return seeds, nil
}
