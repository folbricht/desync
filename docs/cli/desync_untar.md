## desync untar

Extract a directory tree from a catar archive or index

### Synopsis

Extracts a directory tree from a catar file or an index. Use '-' to read the
index from STDIN.

The input is either a catar archive, or a caidx index file (with -i and -s).

By default, the catar archive is extracted to local disk. Using --output-format=gnu-tar,
the output can be set to GNU tar, either an archive or STDOUT with '-'.

An archive can also consist of a single file, which is then written to the target
itself. With --output-format=gnu-tar, it's named after the input without the .catar
or .caidx extension.


```
desync untar <catar|index> <target> [flags]
```

### Examples

```
  desync untar docs.catar /tmp/documents
  desync untar -s http://192.168.1.1/ -c /path/to/local -i docs.caidx /tmp/documents
```

### Options

```
      --ca-cert string                       trust authorities in this file, instead of OS trust store
  -c, --cache string                         store to be used as cache
  -r, --cache-repair[=true|false]            replace invalid chunks in the cache from source (default true)
      --client-cert string                   path to client certificate for TLS authentication
      --client-key string                    path to client key for TLS authentication
  -n, --concurrency int                      number of concurrent goroutines, -1 to let desync choose: the number of CPUs for chunking and hashing, adapting to each store up to 128 for transfers (default 10)
  -e, --error-retry int                      number of times to retry in case of network error (default 3)
  -b, --error-retry-base-interval duration   initial retry delay, increases linearly with each subsequent attempt (default 500ms)
  -h, --help[=true|false]                    help for untar
  -i, --index[=true|false]                   read index file (caidx), not catar
      --no-same-owner[=true|false]           extract files as current user
      --no-same-permissions[=true|false]     use current user's umask instead of what is in the archive
      --no-same-xattrs[=true|false]          don't apply extended attributes from the archive
      --output-format string                 output format, 'disk' or 'gnu-tar' (default "disk")
  -s, --store strings                        source store(s), used with -i
  -t, --trust-insecure[=true|false]          trust invalid certificates
```

### Options inherited from parent commands

```
      --config string          config file (default $HOME/.config/desync/config.json)
      --digest string          digest algorithm, sha512-256 or sha256 (default "sha512-256")
      --verbose[=true|false]   verbose mode
```

### SEE ALSO

* [desync](desync.md)	 - Content-addressed binary distribution system

