package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/folbricht/desync"
	"github.com/spf13/cobra"
)

type untarOptions struct {
	cmdStoreOptions
	desync.LocalFSOptions
	stores    []string
	cache     string
	readIndex bool
	outFormat string
}

func newUntarCommand(ctx context.Context) *cobra.Command {
	var opt untarOptions

	cmd := &cobra.Command{
		Use:   "untar <catar|index> <target>",
		Short: "Extract a directory tree from a catar archive or index",
		Long: `Extracts a directory tree from a catar file or an index. Use '-' to read the
index from STDIN.

The input is either a catar archive, or a caidx index file (with -i and -s).

By default, the catar archive is extracted to local disk. Using --output-format=gnu-tar,
the output can be set to GNU tar, either an archive or STDOUT with '-'.

An archive can also consist of a single file, which is then written to the target
itself. With --output-format=gnu-tar, it's named after the input without the .catar
or .caidx extension.
`,
		Example: `  desync untar docs.catar /tmp/documents
  desync untar -s http://192.168.1.1/ -c /path/to/local -i docs.caidx /tmp/documents`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runUntar(ctx, opt, args)
		},
		SilenceUsage: true,
	}
	flags := cmd.Flags()
	flags.StringSliceVarP(&opt.stores, "store", "s", nil, "source store(s), used with -i")
	flags.StringVarP(&opt.cache, "cache", "c", "", "store to be used as cache")
	flags.BoolVarP(&opt.readIndex, "index", "i", false, "read index file (caidx), not catar")
	flags.BoolVar(&opt.NoSameOwner, "no-same-owner", false, "extract files as current user")
	flags.BoolVar(&opt.NoSamePermissions, "no-same-permissions", false, "use current user's umask instead of what is in the archive")
	flags.BoolVar(&opt.NoSameXattrs, "no-same-xattrs", false, "don't apply extended attributes from the archive")
	flags.StringVar(&opt.outFormat, "output-format", "disk", "output format, 'disk' or 'gnu-tar'")
	addStoreOptions(&opt.cmdStoreOptions, flags)
	return cmd
}

func runUntar(ctx context.Context, opt untarOptions, args []string) (err error) {
	if err := opt.cmdStoreOptions.validate(); err != nil {
		return err
	}
	if opt.readIndex && len(opt.stores) == 0 {
		return errors.New("-i requires at least one store (-s <location>)")
	}

	input := args[0]
	target := args[1]

	// Prepare output
	var fs desync.FilesystemWriter
	switch opt.outFormat {
	case "disk": // Local filesystem
		lfs := desync.NewLocalFS(target, opt.LocalFSOptions)
		// Closing applies any directory metadata that is still outstanding,
		// which is the case when the extraction failed part-way through.
		defer closeInto(lfs, &err)
		fs = lfs
	case "gnu-tar": // GNU tar, either file or STDOUT
		var w *os.File
		if target == "-" {
			w = os.Stdout
		} else {
			w, err = os.Create(target)
			if err != nil {
				return err
			}
			defer closeInto(w, &err)
		}
		gtar := desync.NewTarWriter(w)
		gtar.RootName = singleFileName(input)
		// Closing is what writes the padding and the end-of-archive blocks,
		// so a failure here leaves a truncated archive behind. It has to
		// happen before the file below it is closed, which the defer order
		// takes care of.
		defer closeInto(gtar, &err)
		fs = gtar
	default:
		return fmt.Errorf("invalid output format '%s'", opt.outFormat)
	}

	// If we got a catar file unpack that and exit
	if !opt.readIndex {
		f, err := os.Open(input)
		if err != nil {
			return err
		}
		defer f.Close()
		pb := desync.NewProgressBar("Unpacking ")
		// Get the file size to initialize the progress bar
		info, err := f.Stat()
		if err != nil {
			return err
		}
		pb.SetTotal(int(info.Size()))
		pb.Start()
		defer pb.Finish()
		return desync.UnTar(ctx, io.TeeReader(f, pb), fs)
	}

	workers, err := opt.storeWorkers(append([]string{opt.cache}, opt.stores...)...)
	if err != nil {
		return err
	}
	opt.workers = workers

	s, err := MultiStoreWithCache(opt.cmdStoreOptions, opt.cache, opt.stores...)
	if err != nil {
		return err
	}
	defer s.Close()

	// Apparently the input must be an index, read it whole
	index, err := readCaibxFile(input, opt.cmdStoreOptions)
	if err != nil {
		return err
	}

	return desync.UnTarIndex(ctx, fs, index, s, workers, desync.NewProgressBar("Unpacking "))
}

// singleFileName returns the name for the content of an archive that was made from
// a single file, which isn't in the archive itself. It's derived from the location
// of the catar or index.
func singleFileName(input string) string {
	name := filepath.Base(input)
	if strings.Contains(input, "://") {
		name = ""
		if u, err := url.Parse(input); err == nil {
			name = path.Base(u.Path)
		}
	}
	for _, ext := range []string{".catar", ".caidx"} {
		name = strings.TrimSuffix(name, ext)
	}
	switch name {
	case "", ".", "..", "-", "/": // Nothing to go by, like when reading from STDIN
		return "file"
	}
	return name
}

// closeInto closes c, reporting a failure through err unless something has
// already gone wrong. Closing is where buffered output is flushed and, for an
// archive, where the trailer is written, so a dropped error there is a
// truncated result reported as a success.
func closeInto(c io.Closer, err *error) {
	if cerr := c.Close(); cerr != nil && *err == nil {
		*err = cerr
	}
}
