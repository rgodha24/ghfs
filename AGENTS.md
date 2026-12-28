# GHFS

GHFS exposes read-only GitHub repositories at `/<owner>/<repo>` on the default
branch and `/by-ref/<owner>/<repo>/<ref>` for a branch, tag or full commit ID.
Keep that filesystem API stable. The defaults are `/mnt/github` on Linux and
`/tmp/ghfs` on macOS. Encode `/` and `%` in the ref component as `%2F` and `%25`.

## Current implementation

The primary package is in `blood/` and uses Blood 0.0.22. Read
`blood/README.md` for build commands and `docs/blood-rearchitecture.md` for
design and validation notes.

- `main.blood` and `cli.blood` provide standalone commands and the foreground
  `ghfs mount` process. Both use `paths.blood` and `vfs.blood`.
- `directory.blood`, `metadata.blood` and `ref_index.blood` store searchable
  directory pages and ref catalogs. A stale name can refresh in the background.
  Open files retain their original commit.
- `remote.blood` and `git_*.blood` handle Trees, raw file ranges and Git v2.
  `pack.blood` validates self-contained packs. `scan.blood` batches actual
  small-file reads and applies bounded read-ahead for sustained scans.
  A directory listing never requests file contents. No runtime Git or gh CLI.
- `cache.blood` and `store.blood` own the SQLite schema, durable quota,
  automatic eviction and persistent GitHub pauses. All new cache data lives
  under `v4/`. Existing v2 and v3 directories stay outside this quota.
  `prune.blood` handles explicit cross-version cleanup via `ghfs prune`.
  Preview must not initialize a database or delete anything. Keep
  `ghfs cache prune` scoped to v4 and preserve quota and GitHub cooldowns.
- `fuse.blood` uses low-level libfuse3 on Linux. `nfs.blood` and
  `nfs_handles.blood` implement NFSv3 on macOS. `native/` contains the host
  adapters for mount lifecycle, SQLite, libcurl, locks and worker coordination.
- The NFS server binds only to loopback. It requires AUTH_UNIX with the mount
  owner's uid or root. A local client connecting directly can forge a uid.
  Preserve the macOS `soft,nobrowse,dumbtimer,timeo=300,retrans=10` options.

## Testing

Run Linux builds and tests on Tesser workbenches. Follow
`.agents/skills/tesser/SKILL.md` and keep the 1 GiB limit around resource tests.
The main commands inside the prepared environment are `make check` and
`make check-mount`. `blood/tests/` uses isolated loopback origins. The
optional Git-backend tests and comparison scripts require the real Git CLI.

Run macOS checks natively through `ssh mac` in an isolated checkout. Never
touch an installed service, cache or mount. For a manual foreground test use
a newly created scratch directory.

```sh
scratch=$(mktemp -d)
GHFS_MOUNT_POINT="$scratch/mnt" GHFS_CACHE_DIR="$scratch/cache" ./blood/ghfs mount
```

On NixOS put `/run/wrappers/bin` first in `PATH` for the setuid `fusermount3`.

## Releases

Release jobs use Blood on Ubuntu and macOS. The tag must match the version in
`blood/package.blood`, the executable, the Nix package and the release notes.
Run the installer tests in `release/` and confirm the published checksums.
The optional comparison scripts accept an external GHFS 0.2.2 executable.
Always give historical daemons isolated mount, cache and socket paths.
