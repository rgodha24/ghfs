# ghfs

Read GitHub repositories through ordinary filesystem paths. A directory listing fetches
metadata. File contents arrive when you read them. The mount and standalone commands
share a private cache with a durable **50 GiB** default limit.

ghfs 0.3.0 is written in [Blood](https://blood-lang.org/). It uses FUSE on Linux
and loopback NFSv3 on macOS. It runs without Git, libgit2 or the GitHub CLI.

## Install

**Upgrading from 0.2.x?** If you ran `ghfs service install`, run
`ghfs service uninstall` with the old binary **before replacing it**.
For Nix-managed mounts, follow the [upgrade notes](docs/install.mdx#upgrading-from-rust).

Release binaries support Ubuntu 24.04+ on x86-64 and ARM64, and macOS 15+
on Apple Silicon. Linux needs libcurl4, libfuse3 3.12+ and SQLite 3.35+.
Linux mounts also require `/dev/fuse` and `fusermount3`. See the
[installation guide](docs/install.mdx#requirements) for Ubuntu packages.
There is no Intel Mac binary or crates.io package for 0.3.0.

The installer verifies the archive checksum and installs to `~/.local/bin`.
Export `GHFS_INSTALL_DIR` first to choose a different directory.

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/rgodha24/ghfs/releases/latest/download/ghfs-installer.sh | sh
export PATH="${GHFS_INSTALL_DIR:-$HOME/.local/bin}:$PATH"
```

You can also use `brew install rgodha24/tap/ghfs` or
`nix profile add github:rgodha24/ghfs`. Blood is the default flake package.

## Try it

List a repository, read a file, then start the mount.

```sh
ghfs --version
ghfs ls octocat/Hello-World
ghfs cat octocat/Hello-World/README
ghfs mount
```

The last command stays in the foreground. Use Ctrl-C to unmount. On Linux,
`/mnt/github` must be an empty directory you can mount on. If you cannot create it,
try `ghfs mount "$HOME/github"`. The macOS default remains `/tmp/ghfs`.

In another terminal, try these paths. On macOS, substitute `/tmp/ghfs` for
`/mnt/github` in the examples.

```sh
ls /mnt/github/facebook/react
rg -n 'useTransition' /mnt/github/facebook/react/packages/react/src
cat /mnt/github/facebook/react/package.json
cat /mnt/github/by-ref/facebook/react/v18.2.0/package.json
ls /mnt/github/by-ref/facebook/react
```

| Path below the mount | Meaning |
| --- | --- |
| `OWNER/REPO` | Default branch |
| `by-ref/OWNER/REPO/REF` | Branch, tag or full commit ID |
| `by-ref/OWNER/REPO/topic%2Ffix` | Branch named `topic/fix` |

Encode a literal percent sign in a ref as `%25`. File names are literal. The root
and owner directories show recently visited names. Type any valid owner and repository
directly to visit it for the first time. Everything is read-only.

## Private repositories

The [Nix services](docs/nix.mdx#private-repositories) look up the mount
owner's GitHub CLI login once at startup. Manual mounts and direct commands
use `GH_TOKEN` or `GITHUB_TOKEN` from their own environment. In Bash or Zsh
you can pass your existing GitHub CLI login to a single command.

```sh
GH_TOKEN="$(gh auth token --hostname github.com)" ghfs ls owner/private-repo
```

## Searching a repository

Use the search tool you already have. A narrower path or glob can save
downloads on the first search. Subsequent queries reuse the cached bytes.

```sh
repo=/mnt/github/BurntSushi/ripgrep
rg --files "$repo/crates"
rg -g '*.rs' 'RegexMatcher' "$repo/crates"
grep -rn --include='*.rs' 'RegexBuilder' "$repo/crates"
```

Ripgrep may read ignore files even with `--files`. Ordinary directory
listings fetch metadata only. See [search behavior](docs/usage.mdx#searching)
and [measurements against Rust](docs/search-benchmarks.md).

## Commands

Direct commands work without a running mount.

```sh
ghfs ls owner/repo/src --ref topic/fix
ghfs stat owner/repo/LICENSE --json
ghfs cat owner/repo/path --offset 1024 --length 256
ghfs cat owner/repo/path --offline
ghfs refresh owner/repo
ghfs cache
ghfs cache limit 50g
ghfs prune --dry-run
```

`ghfs cache limit` saves a new ceiling, immediately evicts older entries if
needed, and takes effect on running mounts. Normal eviction is automatic.

Default branches and named refs are fresh for five minutes. A mount serves a cached
snapshot while it revalidates a stale name. Open files keep their original snapshot.
Use `--offline` with `mount`, `ls`, `stat` or `cat` to prohibit network access.

## Storage and GitHub requests

- One copy of each cached blob block is shared across paths, commits and repositories.
  Compressible small files use zlib. Random reads fetch 1 MiB blocks.
  Sequential reads can combine up to four blocks in one request.
- A cold repository root uses one GitHub Trees request. Nested browsing can fill
  many directory pages in a second request. No listing downloads file contents.
- Git protocol v2 resolves refs and batches nearby small files during scans. Standalone
  reads normally use the raw CDN. GitHub can still throttle a workload.
- Tokens go only to the built-in GitHub endpoints. The program
  honors retry and reset headers. Repeated secondary limits increase the wait
  across processes. See active pauses in `ghfs cache --json`.
- When the REST budget reaches its last 10% and GitHub reports a reset time,
  ghfs saves the remaining points for other tools and uses Git trees. The
  threshold is at least five points. A burst of about 300 requests in a minute
  on a shared authenticated allowance can also switch ghfs to Git for 60 seconds.
  Set `GHFS_NO_REST=1` or use
  [`services.ghfs.noRest`](docs/nix.mdx#github-requests) to choose Git from the
  start. A direct `ghfs cat` can get the size with the first block.
  A mounted `ls -l` may need a size request per file.

Use `GHFS_MOUNT_POINT` to change the mount root and `GHFS_CACHE_DIR` to change the
cache parent. Set them in each shell that uses a custom path. Only the new
`v4/` store counts toward the [disk budget](docs/configuration.mdx#disk-budget).

## Reclaim disk space

Stop old ghfs daemons before cleanup. Preview the paths and sizes with
`ghfs prune --dry-run`. Add `--json` for machine-readable output.

| Command | What it clears |
| --- | --- |
| `ghfs cache prune` | Cached content in `v4/` only |
| `ghfs prune` | The same content plus recognized `v2/`, `v3/` and earlier ghfs caches under the configured parent |

Both commands preserve the saved limit and GitHub cooldowns. On macOS, pruning
can invalidate [long NFS handles](docs/blood-rearchitecture.md#mount-adapters).
If you use `XDG_CACHE_HOME` on macOS, the old cache may be elsewhere. Preview it
with `GHFS_CACHE_DIR="$HOME/Library/Caches/ghfs" ghfs prune --dry-run`.
See [cache cleanup](docs/install.mdx#reclaim-disk-space) for details.

## Build and test

From a checkout, run `nix build` to produce `./result/bin/ghfs`.
With Blood 0.0.22, Clang, SQLite, libcurl and the platform mount dependencies installed,
run `make` to build `blood/ghfs`. Run `make install` for a per-user install.
`make check` runs native and hermetic integration tests. `make check-mount` also
requires permission to mount a temporary filesystem.

See the [developer guide](blood/README.md), [design and validation notes](docs/blood-rearchitecture.md)
and [Nix services](docs/nix.mdx). Blood is pre-alpha. The previous Rust source
is available at [v0.2.2](https://github.com/rgodha24/ghfs/tree/v0.2.2).
