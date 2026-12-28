# Search benchmarks

The [search harness](../blood/tests/search.py) measured GHFS 0.3.0 (Blood)
and [v0.2.2 (Rust)](https://github.com/rgodha24/ghfs/tree/v0.2.2) on Linux
FUSE. Only the historical Rust build used the
[git2 crate](https://github.com/rgodha24/ghfs/blob/v0.2.2/Cargo.toml#L24)
to read its local object database. **Blood needs no libgit2 to build or run.**
The optional `--libgit2` argument selects an archive of C files and headers
to search.

## Method

The FUSE search tables give medians from nine pairs, alternating which
binary ran first. Each used a fresh mount and cache, the same fixture commit,
four ripgrep 14.1.0 workers, GNU grep 3.11 and 20 ms added per HTTP reply.
The workbenches ran under a 1 GiB memory limit. A real Git HTTP backend
served both builds. The Trees and raw endpoints used in-memory fixtures.
The results include server work. They exclude TLS and public network effects.

Each timer includes command startup and output collection. The harness checks
the output against the local files outside the timer. It waits for background
transfers to settle before sampling requests, disk and memory. HTTP counts
include Git, REST and raw requests. Only some of those spend REST points.
Warm searches change the pattern on the same mount. A remount starts a new
process with the previous disk cache.

## Mixed-language fixture

The default fixture has 512 distinct 4 KiB files in eight packages. The
search under `packages/` visits 17 directories. The separate `--many-dirs`
option spreads the same files over 273 directories.

| Operation | Rust ms | Blood ms | Rust HTTP | Blood HTTP |
| --- | ---: | ---: | ---: | ---: |
| Cold `rg --files --no-ignore` | 74.3 | 46.5 | 11 | 2 |
| Cold `rg --files` | 74.5 | 92.2 | 11 | 5 |
| Cold `rg -g '*.rs'` | 191.7 | 141.7 | 11 | 9 |
| Cold `rg` | 265.5 | 217.9 | 11 | 14 |
| Cold recursive `grep` | 377.1 | 188.0 | 11 | 7 |
| Warm `rg` | 6.1 | 6.4 | 0 | 0 |
| Remounted recursive `grep` | 47.7 | 19.0 | 2 | 0 |

The filtered search needed 64 blobs. Blood fetched 64 and Rust fetched 512.
Both listing commands fetched zero file bodies in Blood. Default ripgrep
also checked three possible ignore files at the owner level. Those names
can be actual repositories, so GHFS checked them through Git.

The seven-command workflow on one mount took 202.6 ms with Rust and 404.5 ms
with Blood. This workflow lists paths, searches individual files, filters by
extension and then reads the whole tree. Rust's eager requests ran during
earlier commands. Blood waited for reads before fetching the corresponding
files. Both eventually requested all 512 bodies.

## Archived GHFS and libgit2 source trees

The GHFS fixture includes all 73 files from the v0.2.2 archive. The
libgit2 1.8.1 fixture includes 483 files with 482 distinct bodies under
`src/` and `include/`. These are cold searches with default ignore handling.

| Fixture and operation | Rust ms | Blood ms | Rust HTTP | Blood HTTP |
| --- | ---: | ---: | ---: | ---: |
| GHFS `rg` | 131.0 | 253.4 | 6 | 27 |
| GHFS `rg -g '*.rs'` | 129.3 | 183.9 | 6 | 15 |
| libgit2 `rg` | 225.5 | 493.6 | 9 | 60 |
| libgit2 `rg -g '*.c'` | 177.2 | 330.1 | 9 | 38 |

Rust won these cold searches with fewer round trips. In the C-only search,
Blood requested the 200 distinct matching blobs. Rust also requested 282
unused blobs. Git pack compression matters here. Median response bodies
totaled 1.34 MB for Blood and 1.19 MB for Rust, even though Blood requested
fewer objects.

A separate **Blood-only** experiment isolated the change that lets workers
read distant parts of a wide directory concurrently. Across 15 pairs on the
libgit2 fixture, median full `rg` went from 552 to 481 ms and C-only `rg`
from 367 to 345 ms. Both sides of that experiment used Blood.

## Shared bandwidth

An exploratory [sparse-read comparison](../blood/tests/compare.py) sampled
128 of 1,000 files of 32 KiB each, with 20 ms added per reply. With no
bandwidth cap, a cold run took about 399 ms for Rust and 2.75 s for Blood.
Rust transferred 32.8 MB and Blood transferred 4.32 MB. With the combined
response bodies paced at 25 megabits per second, a run took 10.95 s for Rust
and 4.14 s for Blood. The benefit of avoiding unused data depends on both
throughput and latency.

## Memory and storage

The [memory test](../blood/tests/memory.py) runs four-way `rg --no-ignore`
over 32 distinct 2 MiB repositories on one mount with no added delay.
Values are medians over five pairs. RSS covers the daemon alone and includes
shared libraries. Disk counts allocated filesystem blocks.

| Repositories searched | Rust RSS | Blood RSS | Rust cache disk | Blood cache disk |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 10.9 MiB | 17.2 MiB | 6.0 MiB | 1.1 MiB |
| 8 | 16.1 MiB | 19.0 MiB | 41.6 MiB | 8.9 MiB |
| 16 | 19.9 MiB | 21.0 MiB | 82.2 MiB | 17.7 MiB |
| 24 | 21.9 MiB | 22.0 MiB | 122.8 MiB | 26.5 MiB |
| 32 | 28.5 MiB | 22.8 MiB | 163.6 MiB | 35.4 MiB |

## NFS and platform checks

A separate Linux kernel NFSv3 run used the production Blood RPC implementation
through a loopback adapter. Across the 400 Blood phases, the harness counted
zero duplicate or unused blob requests. Across the 400 Rust phases it counted
20,540 unused and 916 duplicate requests.

On the 512-file NFS fixture, cold filtered grep took 147 ms in Blood and
334 ms in Rust. Full grep took 214 ms and 434 ms. Full ripgrep took 316 ms
and 193 ms. On the archived GHFS tree, the four-command focused workflow took
309 ms in Blood and 139 ms in Rust. See [platform coverage](blood-rearchitecture.md#platform-coverage)
for the separate native macOS checks.

## Reproduce

Use the [development guide](../blood/README.md) for the toolchain, isolated
mounts and resource limits. Run from the repository root on Linux. Set
`rust` to an unpacked [v0.2.2 Linux executable](https://github.com/rgodha24/ghfs/releases/tag/v0.2.2)
for your architecture. To measure Blood alone, omit `--rust "$rust"`.
The archived GHFS workloads use `git archive` on the local v0.2.2 commit
(`56db6bef796999ff3ca4c58e14bafd5a33c95e69`). The harness never fetches it.

```sh
make build
rust=/path/to/ghfs-0.2.2
blood=blood/ghfs
python3 -B blood/tests/search.py --rust "$rust" --blood "$blood" \
  --rounds 9 --delay-ms 20 --json
python3 -B blood/tests/search.py --rust "$rust" --blood "$blood" \
  --rounds 9 --delay-ms 20 --ghfs-tree --json
python3 -B blood/tests/search.py --rust "$rust" --blood "$blood" \
  --rounds 9 --delay-ms 20 --session --json
for mbps in 0 25; do
  python3 -B blood/tests/compare.py --rust "$rust" --blood "$blood" \
    --wide 1000 --wide-kib 32 --delay-ms 20 --mbps "$mbps" --json
done
python3 -B blood/tests/memory.py --binary "$blood" --rust "$rust" --search --rounds 5
```

For the optional C fixture, supply a local copy of the
[libgit2-sys 0.17.0+1.8.1 crate](https://crates.io/crates/libgit2-sys/0.17.0+1.8.1).
The harness checks the archive's SHA-256 before reading any files.

```sh
python3 -B blood/tests/search.py --rust "$rust" --blood "$blood" \
  --libgit2 /path/to/libgit2-sys-0.17.0+1.8.1.crate \
  --rounds 9 --delay-ms 20 --workload rg-default --workload rg-filtered-default --json
```
