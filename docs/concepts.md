# Concepts

## Terminology

| Term | Description |
| --- | --- |
| **chunk** | A section of data from a file, typically 16KB-256KB. Identified by the SHA512-256 checksum of its uncompressed data. Stored compressed with zstd (`.cacnk` extension). Boundaries are determined by a [rolling hash algorithm](http://0pointer.net/blog/casync-a-tool-for-distributing-file-system-images.html), selectable with `--chunker` (see [Chunking algorithms](chunkers.md)). |
| **chunk store** | Location (local or remote) that stores chunks. Can be a local directory, or accessed via HTTP, S3, GCS, SFTP, or SSH. |
| **index** | Data structure mapping chunk IDs to byte offsets within a file. A small representation of a much larger file. Produced by `make`. Given an index and a chunk store, the original file can be reassembled or FUSE-mounted. |
| **index store** | Location for index files. Can be local, SFTP, S3, GCS, or HTTP. |
| **catar** | Archive of a directory tree, similar to tar (`.catar` extension). |
| **caidx** | Index file of a chunked catar archive. |
| **caibx** | Index of a chunked regular blob. |

## Parallel Chunking

One of the significant differences to casync is that desync attempts to make chunking faster by utilizing more CPU resources, chunking data in parallel. This applies to the default `buzhash` chunker; the [other chunking algorithms](chunkers.md) chunk with a single worker. Depending on the chosen degree of concurrency, the file is split into N equal parts and each part is chunked independently. While the chunking of each part is ongoing, part1 is trying to align with part2, and part3 is trying to align with part4 and so on. Alignment is achieved once a common split point is found in the overlapping area. If a common split point is found, the process chunking the previous part stops, e.g. part1 chunker stops, part2 chunker keeps going until it aligns with part3 and so on until all split points have been found. Once all split points have been determined, the file is opened again (N times) to read, compress and store the chunks.

While in most cases this process achieves significantly reduced chunking times at the cost of CPU, there are edge cases where chunking is only about as fast as upstream casync (with more CPU usage). This is the case if no split points can be found in the data between min and max chunk size as is the case if most or all of the file consists of 0-bytes. In this situation, the concurrent chunking processes for each part will not align with each other and a lot of effort is wasted.

The speedup scales with the number of cores made available through `-n`, since the parts are chunked concurrently — reaching the higher multiples needs a correspondingly high core count. On a 4-core machine, `make` measured between 1.8x and 3.6x faster than casync 2 depending on the data, with both tools writing zstd-compressed chunks to a local store. Run single-threaded (`-n 1`), desync is in the same range as casync and can be slightly slower: its rolling hash is pure Go against casync's optimized C, so the advantage comes from concurrency rather than from a faster inner loop.

| Command | Mostly/All 0-bytes | Typical data |
| --- | --- | --- |
| `make` | Less benefit from parallelism — the concurrent chunkers can't align, so some work is wasted | Fast — parallel chunking |
| `extract` | Extremely fast — effectively the speed of a `truncate()` syscall | Fast — done in parallel, usually limited by I/O |

While casync supports very small min chunk sizes, optimizations in desync require min chunk sizes of at least the window size of the rolling hash used (48 bytes for `buzhash`, 64 bytes for the FastCDC chunkers, see [Chunk sizes](chunkers.md#chunk-sizes)). The tool's default chunk sizes match the defaults used in casync: min 16KB, avg 64KB, max 256KB.

## Concurrency

The `-n` (`--concurrency`) option sets how many operations a command runs at the same time, 10 by default. With `-n -1`, desync chooses:

- Work bound by the CPU, like chunking in `make` and hashing in `verify` and `verify-index`, runs one goroutine per available CPU. So do commands that only use local stores.
- Transfers to and from remote stores (HTTP, S3, GCS, OCI, SFTP and SSH) adapt to the network and the store. The limit of concurrent requests to each store starts at 10 and changes while the command runs, up to 128. Local stores aren't limited.

With a fixed concurrency, throughput is limited to about N × chunk size / round-trip time, so a connection with high latency can stay mostly idle. An adaptive limit measures the throughput and the latency of the requests. It doubles as long as throughput keeps growing. Once throughput stops growing, the limit is kept at twice the number of requests the network and the store can process at once, which is the highest throughput times the lowest latency. The headroom lets throughput grow when the network or the store get faster, and the limit grows with it. When they get slower, the lowest latency no longer applies. After 10 seconds without seeing it again, desync lowers the limit to 10 and measures the latency again from the requests made at that limit. A failed request halves the limit.

The concurrency of a single store can be set to -1 as well, with `n` in its [store options](configuration.md#configuration-reference). Other remote stores used by the same command, like a cache or further stores, still get no more concurrent requests than their own concurrency allows. `--verbose` logs every change of a limit.

## Seeds and Reflinks

Copy-on-write filesystems such as Btrfs and XFS support cloning of blocks between files in order to save disk space as well as improve extraction performance. To utilize this feature, desync uses several seeds to clone sections of files rather than reading the data from chunk stores and copying it in place:

- **Null Seed** — a built-in seed for chunks of max size containing only 0 bytes. This can significantly reduce disk usage of files with large 0-byte ranges, such as VM images, effectively turning an eager-zeroed VM disk into a sparse disk.
- **Self Seed** — as chunks are written to the destination file, the file itself becomes a seed. If a chunk or series of chunks appears again later in the file, it is cloned from the position written previously, saving storage for files with repetitive sections.
- **File Seeds** — seed files and their indexes can be provided when extracting. For example, `image-v1.vmdk` and `image-v1.vmdk.caibx` can be used as seed for extracting `image-v2.vmdk`. The additional disk space required will be only the delta between the two versions.
- **In-place Seed** — with `--in-place` (`-k`), the file or block device being written can be a seed for its own update, for example `--seed image-v1.caibx:/dev/sdc` when extracting `image-v2.caibx` onto `/dev/sdc`. Chunks already at their position aren't written at all. Chunks that are elsewhere in the target are moved to their position, cloned where the filesystem supports it, in an order that reads each one before anything overwrites it. When chunks swap places, some of them are held in memory until they're written. `GOMEMLIMIT` bounds that memory, and chunks that don't fit are fetched from the store. Without `--in-place`, a seed pointing at the output is an ordinary file seed for the temporary file that replaces the output at the end.

Chunks already in place are used first, then chunks elsewhere in the target. The rest come from the seeds: the null seed, the file seeds in the order they're given, then the self seed, first where sections can be cloned and then where they have to be copied. Whatever is left is fetched from the store.

Seeds are validated before extraction begins. If a seed file changes while the extraction runs, detected by its size and modification time, the target is verified afterwards and chunks that don't match are fetched from the store. A seed on a block device other than the target has no modification time to go by, so the target is always verified when one is used.

```mermaid
graph LR
    subgraph "External Seeds"
        S1["Seed 1<br/>(file + index)"]
        S2["Seed 2<br/>(file + index)"]
        IP["In-place Seed<br/>(target + index, -k)"]
    end

    subgraph "Built-in Seeds"
        NS["Null Seed<br/>(zero chunks)"]
        SS["Self Seed<br/>(growing file)"]
    end

    CS["Chunk Store<br/>(fallback)"]

    Result["Result File"]

    S1 -- "clone/copy<br/>matching chunks" --> Result
    S2 -- "clone/copy<br/>matching chunks" --> Result
    NS -- "clone/copy<br/>zero regions" --> Result
    SS -- "clone/copy<br/>repeated sections" --> Result
    IP -- "move<br/>chunks within target" --> Result
    CS -. "fetch<br/>remaining chunks" .-> Result

    style S1 fill:#4a90d9,stroke:#2a6cb0,color:#fff
    style S2 fill:#4a90d9,stroke:#2a6cb0,color:#fff
    style NS fill:#6ab04c,stroke:#4a8a2c,color:#fff
    style SS fill:#6ab04c,stroke:#4a8a2c,color:#fff
    style IP fill:#4a90d9,stroke:#2a6cb0,color:#fff
    style CS fill:#e17055,stroke:#c0392b,color:#fff
    style Result fill:#f6b93b,stroke:#d4951a,color:#fff
```

Even if cloning is not available, seeds are still useful. desync automatically determines if reflinks are available (and the block size used in the filesystem). If cloning is not supported, sections are copied instead of cloned. Copying still improves performance and reduces the load created by retrieving chunks over the network and decompressing them.

## Tar Interoperability

In addition to packing local filesystem trees into catar archives, desync can read standard tar archive streams. Various tar formats such as GNU and BSD tar are supported. See the Go [archive/tar](https://pkg.go.dev/archive/tar) package for details on supported formats. When reading from tar archives, the content is not re-ordered and written to the catar in the same order. Every entry has to follow the one of its parent directory, before any entry outside of that directory. `desync tar` fails if that's not the case. If just the root directory is missing, `--tar-add-root` adds it. Since the catar format does not support hardlinks, `desync tar` fails if there are any, and the input tar stream needs to follow hardlinks. See the `--hard-dereference` option in the tar utility.

catar archives can also be extracted to GNU tar archive streams. All files in the output stream are ordered the same as in the catar.
