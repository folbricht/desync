## desync verify

Read chunks in a store and verify their integrity

### Synopsis

Reads all chunks in a local store and verifies their integrity. If -r is used,
invalid chunks are deleted from the store. Fails if there are chunks left that
are invalid or can't be read.

```
desync verify [flags]
```

### Examples

```
  desync verify -s /path/to/store
  desync verify -s /path/to/store -r
```

### Options

```
  -n, --concurrency int       number of concurrent goroutines, -1 for the number of CPUs (default 10)
  -h, --help[=true|false]     help for verify
  -r, --repair[=true|false]   remove invalid chunks from the store
  -s, --store string          local store to verify
```

### Options inherited from parent commands

```
      --config string          config file (default $HOME/.config/desync/config.json)
      --digest string          digest algorithm, sha512-256 or sha256 (default "sha512-256")
      --verbose[=true|false]   verbose mode
```

### SEE ALSO

* [desync](desync.md)	 - Content-addressed binary distribution system

