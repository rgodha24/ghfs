# Developing ghfs in Blood

The executable in this package is `ghfs`. Start with the [user guide](../README.md)
for the mount paths and [architecture notes](../docs/blood-rearchitecture.md)
for the data flow.

## Toolchain

Use [Blood 0.0.22](https://github.com/anomalyco/blood/releases/tag/v0.0.22).
The compiler and standard library have to come from the same build. Blood is pre-alpha.
The package depends on Clang 16+, SQLite 3.35+, libcurl with TLS and, on Linux, libfuse
3.12+. Apple Silicon macOS 15+ uses Xcode Command Line Tools, system libraries and
`mount_nfs`. The tests use Python 3.9+ and the standard library.

The pinned Linux compiler needs glibc 2.27+ and a sufficiently recent CPU.
On x86-64 use Intel Haswell, AMD Zen or newer. On ARM64 use AWS Graviton2,
Raspberry Pi 5 or newer. Nix supplies glibc and targets a generic CPU for
the ghfs executable. The build machine still needs to run the compiler.

From the repository root, use either the flake or a native development environment.

```sh
nix build
nix develop -c make check
nix develop -c make check-mount
```

On Linux the development shell forwards `fusermount3` to a setuid helper
from NixOS or the host distribution when available. Mount tests also require
access to `/dev/fuse`.

For a native build, run the following commands from the repository root.

```sh
make
./blood/ghfs --help
make check
make check-mount
```

For a native compiler invocation, enter this directory and run `blood check`,
`blood test --release` and `blood build --release -o ghfs`. Test receipts can be
cached by Blood. In a new checkout the whole suite runs. The pointer in
`Download` deliberately remains move-only so the HTTP buffer has one owner.

## Isolated checks

For Linux, follow the [Tesser instructions](../.agents/skills/tesser/SKILL.md)
to select and clean up a disposable Ubuntu workbench. Set `box` to its ID and
run this from the local checkout. The bootstrap installs development packages
and verifies the compiler archive's SHA-256. The build and tests share a 1 GiB
memory limit.

```sh
tesser exec "$box" -- bash blood/tools/bootstrap.sh bash -c '
  sudo systemd-run --quiet --wait --pipe --collect --expand-environment=no -p MemoryMax=1G \
    -p User="$(id -un)" -p WorkingDirectory="$PWD" \
    --setenv=PATH="$PATH" --setenv=HOME="$HOME" make check check-mount'
```

On an isolated Mac, run `make check check-mount` in a scratch checkout. To use
the pinned compiler directly in that checkout, set `GHFS_BLOOD_TOOLCHAIN` to
an empty private directory and run `bash blood/tools/bootstrap.sh make check check-mount`.
Mount tests create their own directories, select an ephemeral loopback port and
stop their own server. Avoid an existing installation's mount point or cache.

| Test | Coverage |
| --- | --- |
| `blood test --release` | Blood unit tests, binary formats, handle semantics, NFS RPC and cache behavior |
| `tests/cache.py` | Concurrent shrink, interrupted writes, indexed lookups and journal accounting |
| `tests/quota.py` | Optional 1–50 GiB fill, live eviction and shrink on a dedicated scratch volume |
| `tests/remote.py` | HTTP ranges, malformed transfers, Git object validation and shared cooldowns |
| `tests/filenames.py` | Non-UTF-8 Git names, raw directory traversal, CLI output and FUSE remount |
| `tests/ranges.py` | Sequential batching, concurrent and random reads, interrupted responses and offline reuse |
| `tests/refs.py` | Ref listings and moves, branch and tag collisions, explicit pins and an optional real Git server |
| `tests/system.py` | Concurrent cache creation, lazy traversal, stale refs, quotas, prune previews and legacy cleanup |
| `tests/conserve.py` | Proactive REST reserve, explicit Git metadata, lazy length probes, real mount and offline reuse |
| `tests/http_pool.py` | Linux connection reuse, per-endpoint concurrency and pauses on queued requests |
| `tests/mount.py` | Real FUSE or NFS, permissions, concurrent reads, refresh, offline restart and unmount |
| `tests/scan.py` | Read-ahead bounds, filtered and parallel scans, Git-only sizes, overlap and corrupt pack fallback |
| `tests/ignore.py` | Exact downloads for ignore files, filename filters, hidden names and repeated searches |
| `tests/codec.py` | Small-file compression, corruption repair, range reads, eviction and offline reuse |
| `tests/parallel.py` | Optional Linux benchmark for concurrent searches and scattered reads |
| `tests/memory.py` | Optional Linux measurements after 144 MiB of sequential and concurrent reads or 32 repo searches |
| `tests/compare.py` | Linux FUSE listings, sparse reads, scans and offline remounts against a loopback Git server |
| `tests/search.py` | Linux FUSE runs of ls, find, cat, grep and ripgrep with cold, warm, remounted and shared caches |

## Cache cleanup

`ghfs cache prune` clears only the current v4 store. `ghfs prune [--dry-run] [--json]`
also removes recognized v2, v3 and earlier caches under the selected cache parent.
Stop any old Rust daemon first. Preview the affected paths with
`ghfs prune --dry-run --json`. Both commands evict v4 entries in place and keep
the saved limit and GitHub cooldowns. See [cache cleanup](../docs/blood-rearchitecture.md#cache-cleanup)
for the directory selection and the meaning of the reported sizes.

## Optional benchmarks

Run these from the repository root on a Linux workbench. Install Git, GNU grep
and ripgrep. The [Git fixture](tests/git_http.py) runs `git http-backend` on
loopback. GHFS itself needs neither `git` nor `gh` at runtime.

```sh
python3 -B blood/tests/refs.py --binary blood/ghfs --git --mount
python3 -B blood/tests/parallel.py --binary blood/ghfs --rounds 3
python3 -B blood/tests/memory.py --binary blood/ghfs --rounds 3
python3 -B blood/tests/compare.py --blood blood/ghfs --rounds 3
python3 -B blood/tests/search.py --blood blood/ghfs --rounds 3
```

For a paired run, pass an external Linux [v0.2.2 release](https://github.com/rgodha24/ghfs/releases/tag/v0.2.2)
executable to `--rust` in `compare.py`, `search.py` or `memory.py --search`.
The `--ghfs-tree` and `--ghfs-source` fixtures need the v0.2.2 commit in the
local Git history. The optional `--libgit2` fixture reads the supplied crate
archive after checking its SHA-256. It uses the C source as search input.

```sh
rust=/path/to/ghfs-0.2.2
python3 -B blood/tests/search.py --rust "$rust" --blood blood/ghfs --ghfs-tree --focused-session
python3 -B blood/tests/memory.py --binary blood/ghfs --rust "$rust" --search --rounds 3
python3 -B blood/tests/search.py --rust "$rust" --blood blood/ghfs \
  --libgit2 /path/to/libgit2-sys-0.17.0+1.8.1.crate \
  --workload rg-default --workload rg-filtered-default --delay-ms 20 --mbps 25
```

Use `--json` with `search.py` or `compare.py` for per-trial results and
binary hashes. By default the loopback link has no bandwidth cap. The optional
`--mbps 25` shares 25 megabits per second across all response bodies. Keep
`--delay-ms` the same on both runs when comparing bandwidth limits.

See the [search benchmark notes](../docs/search-benchmarks.md) for the exact
fixtures, timing boundaries, warm-up behavior and per-workload tradeoffs.

To test eviction at a larger scale, choose a scratch filesystem with room for
the requested size plus 256 MiB. This example writes 1 GiB. Use `--gib 50` to
exercise the default limit. The script removes its temporary cache on exit.

```sh
python3 -B blood/tests/quota.py --binary blood/ghfs --scratch /tmp --gib 1
```
