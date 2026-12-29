# GHFS in Blood

GHFS makes GitHub repositories available at ordinary read-only paths. The
[CLI](cli.mdx) also reads those paths directly. Both use the same filesystem
core and persistent store. There is no required control socket, local checkout
or Git process. A foreground `ghfs mount` owns only its mount, worker pool,
open handles and network connections.

The application targets Blood 0.0.22. Blood owns the path grammar, ref policy,
cache schema, quota, HTTP request planning, Git and pack handling, FUSE
operations and NFSv3 wire protocol. The [native adapters](../blood/native)
connect those operations to libcurl, SQLite, threading, OS locks, libfuse3 and
the macOS mount lifecycle. See the [build guide](../blood/README.md) for the
pinned compiler and development commands.

## Following a path

For `cat /mnt/github/OWNER/REPO/src/file` on a cold Linux mount, the kernel
looks up one path component at a time.

1. The owner is a virtual directory. GHFS folds the owner and repository to
   lowercase. It preserves file names and the case of Git refs.
2. A Trees request for `HEAD` normally gives the commit and the root directory
   with file sizes. This is sufficient for `ls /mnt/github/OWNER/REPO`.
3. The first traversal below the root can make one recursive Trees request
   for the pinned commit. A direct `ghfs cat OWNER/REPO/src/file` already knows
   the whole path, so it can start with the recursive request. Neither request
   fetches any file data.
4. The parser rejects truncated trees and tries the requested subtree, then
   individual directories. It remembers the decision per commit. For an hour
   after a truncated root response, new revisions of that repository also
   start with smaller trees. With a cache smaller than 16 MiB GHFS skips
   recursive reads.
5. A read gets the required blocks from the cache or the raw CDN using the
   resolved commit. A seek can fetch the end of a file without the beginning.
   GHFS checks the returned byte range and length. It checks the Git object
   ID for complete blobs. A partial range alone cannot prove the full ID.

[Directory pages](../blood/directory.blood) are sorted, with a table of offsets.
A point lookup binary-searches the page through SQLite's incremental BLOB API.
The same technique serves [ref catalogs](../blood/ref_index.blood). A page is
bounded to 100,000 entries. The decompressed Trees response limit is 16 MiB.
The Git fallback accepts individual trees up to 8 MiB. The CLI streams names
or JSON directly from the packed page through a 64 KiB output buffer. A plain
listing skips conversion of binary Git IDs to hexadecimal.

On a warm default-branch lookup, the [path walker](../blood/vfs.blood)
can read the verified HEAD, snapshot timestamp, cached parents and final
directory page under one SQLite lock. It releases that lock before resolving
a stale name, creating a missing timestamp or fetching an evicted page.

The Trees API can replace unrepresentable filename bytes with U+FFFD. On
seeing that character GHFS asks for the binary Git tree to distinguish the
original bytes from a real U+FFFD or a literal percent escape. CLI arguments,
FUSE operations and NFS directory entries preserve those bytes. See the
[CLI reference](cli.mdx) for JSON output.

### Names and snapshots

`/mnt/github/by-ref/OWNER/REPO/REF` resolves a branch, tag or 40-digit commit
ID. Escape `/` as `%2F` and `%` as `%25` in that component. A branch wins a short
name collision. `refs%2Ftags%2FNAME` selects the tag explicitly. Direct commands
also accept `--ref topic/fix`. Only visited repositories appear under the
virtual owner directories. When a repository was first visited by ref, a
mounted owner listing uses its discovery timestamp. It can show directory
attributes without resolving every default branch.

Git protocol v2 `ls-refs` resolves named refs and peels annotated tags, but
omits the target type. A previously unseen tag target or explicit ID is
checked with a depth-one `filter tree:0` fetch. The parser verifies the pack
and follows the tag chain to a commit. Tags pointing at trees or blobs may
be listed but cannot be opened as commits. Aliases and pins share the same
verification and cached root tree ID.

A plain ref listing never verifies individual targets. Three nearby misses
during a mounted tag scan can trigger a group of up to 16 targets. GHFS
keeps only verified commit headers and falls back to a single check for an
unresolved target. A missing batch member cannot establish that a tag is invalid.

[Ref pointers](../blood/vfs.blood) expire after five minutes by default. A mount
can serve the previous snapshot while one of two background workers rechecks
the name. Direct commands revalidate synchronously. Explicit `refresh` reports
failures. Ordinary missing names are cached for 15 seconds. Once resolved, a file
handle keeps its commit even when a branch moves. Timestamps reflect local
observation of a snapshot and can differ from the Git commit timestamp.

Ripgrep can probe `.rgignore`, `.ignore` and `.gitignore` above the search
root. In the virtual owner directory those names are possible repositories.
GHFS checks Git HEAD with `ls-refs`, avoiding a REST request on an ordinary
miss. If Git is unavailable it can use Trees subject to the REST budget.
The mount remembers confirmed misses for the configured HEAD lifetime,
clamped to 15–300 seconds. Direct commands keep the ordinary 15-second
miss lifetime. An explicit refresh bypasses both.

After observing the virtual root probe sequence, a missing
`OWNER/.rgignore` and a lookup of `OWNER/.ignore` from the same FUSE task
or NFS connection, GHFS can overlap the final two Git lookups. The prediction
spends no REST points. A canceled search can leave one unused Git lookup. A
real repository at any of these names remains accessible.

On a cold visit, the small root page, the current ref, the owner and repository
records and the initial snapshot timestamp normally share one transaction.
A large page can require more than one transaction. GHFS publishes the ref
last and preserves any earlier timestamp recorded by a concurrent reader.

## Controlling GitHub traffic

- For an individual uncached directory, file block or ref, a striped lock
  coordinates work across both threads and processes. Waiters look in the
  cache again after acquiring the lock. Network operations run without the
  SQLite lock.
- All mounts and direct commands using one cache share a maximum of one
  REST, two Git and four raw transfers at a time. The kernel frees a process's
  slots on exit. A mount reuses the libcurl connection assigned to each slot.
  Separate users and cache directories have independent limits.
- GHFS honors `Retry-After`, exhausted primary quotas, 429s and secondary
  rate-limit responses. Git, REST and raw endpoints have separate deadlines.
  A queued request checks the pause again. Pruning, resizing and restarting
  preserve the deadlines. `ghfs cache --json` reports them in `retry_at`.
- Without a retry time, a secondary limit starts a 60-second pause. If
  the next attempt is throttled again, the delay doubles up to one hour.
  A longer server deadline always wins. Requests already in flight count
  as a single attempt. A successful response after the pause or an hour
  without another attempt clears the streak. GHFS makes no timed retries.
- When REST responses report a remaining budget and a future reset time,
  GHFS switches to Git metadata at 10% of the reported allowance. It uses
  five points as a floor and when the allowance is unknown. Successful
  transfers, missing objects, recognized moves and locally rejected oversized
  responses all count. `GHFS_NO_REST=1` requests Git-only metadata from the
  start. `--offline` prohibits all network traffic.
- [GitHub's secondary limits](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#about-secondary-rate-limits)
  include a separate 900-point per-minute REST limit. For allowances of
  at least 300, GHFS also remembers the first balance in a 60-second sample.
  A drop of 299 since that first request puts REST on reserve for 60 seconds.
  This includes other tools' activity. A different reset time, changed
  allowance, increased balance or expired sample starts a new measurement.
  The 32-byte sample is evictable. The resulting reserve deadline survives
  eviction and prune. `rest_reserve_until` reports either type of reserve.
  This is a conservative estimate. The primary balance does not reveal
  GitHub's exact secondary point costs.
- Git-only lookups normally request one directory. [Recursive listings](../blood/git_walk.blood)
  and search-tool probes below a recently listed parent can request up to 16 nearby tree IDs
  with `filter blob:none`. A response is limited to 4 MiB on the wire,
  3 MiB of reconstructed objects and 1,024 trees. GHFS verifies the entire
  graph before publication and preserves any existing pages with REST sizes.
  A rejected or oversized group falls back to one tree and suppresses
  grouping in that repository for a minute. A rate limit still pauses Git.
- Git trees have no lengths. In Git-only mode a listing can show the names
  immediately. A file lookup may need a raw HEAD, shared by blob ID.
  A direct read starting in the first block can use a single bounded GET
  and infer the size from a checked Content-Range. A complete cached file
  can also supply its own size after a Git ID check. Scans reuse known sizes.
  Once REST returns, the next lookup needing a size can fill a whole directory
  with one call.
- A symlink needs its stored text, so GHFS asks Git for the object directly.
  Private paths hidden from the CDN can use a single bounded Git blob request.
  A large private range may require REST. Credentials come from `GH_TOKEN`
  or `GITHUB_TOKEN` and are sent only to the built-in GitHub endpoints.
  The [Nix launcher](../nix/mount.nix) can populate `GH_TOKEN` once from
  the mount owner's GitHub CLI login before starting the foreground process.
  Neither the daemon nor the standalone executable spawns a credential helper.
  A cache stays readable by its owner when credentials change. Use separate
  cache directories for separate accounts.
- libcurl never follows a redirect. For a permanent GitHub repository transfer,
  GHFS recognizes an exact `https://api.github.com/repositories/ID` prefix
  followed by the original resource and query. It can rebuild that request
  once on the configured API host, rechecking the shared budget first. It
  remembers the numeric ID for at most five minutes. The mount path stays
  unchanged.

These controls save requests and respect server instructions. They cannot
guarantee a particular GitHub allowance, especially on a shared IP or token.

### Large-file reads

The cache stores separate 1 MiB blocks. A mount fetches one block on a random
miss. After three consecutive misses it can request the rest of a 4 MiB window
in one response. Direct commands know their requested end and can combine blocks
after the first transfer. The planner stops at the next cached block and skips
read-ahead on caches below 16 MiB.

Each window has one fetch lock. GHFS checks the complete response range and
length before caching any of it, then uses a single 1 MiB buffer to copy blocks
from the libcurl response. This keeps a concurrent seek from refetching a
neighboring block or duplicating the whole response in memory. On cache hits
both mounts read larger file ranges straight into the FUSE or NFS reply. The
CLI stops each write at a block boundary, including for an unaligned seek.

A 1 MiB block may exceed a very small cache's data budget. For these blocks
the mount can keep up to four recent transfers in RAM, allowing smaller kernel
reads to use the same response. These buffers do not survive an unmount.

### Small-file scans

The mount observes actual reads, including hits on files that a previous
pack supplied. A plain listing never starts a file download. The
[scan planner](../blood/scan.blood) remembers the last eight positions
in up to 256 directories, keyed by repository, commit and directory ID.
Two reads in a directory listed within two seconds can establish a run.
Without a recent listing it takes at least three. A random seek in a large
file uses the separate block planner.

The [pattern check](../blood/scan_pattern.blood) tries to explain which
entries were opened and which were skipped between the observed positions.
It can recognize a single extension, paired suffixes such as `.ts` and
`.tsx`, or a common ending such as `_test.go`. Equally spaced reads alone
do not establish a filter. The planner consults [locally cached ignore
rules](../blood/scan_scope.blood) and keeps hidden and visible files separate.
Unread rule files limit the walk. These are conservative hints. Only the
search tool chooses the files it actually opens. Arbitrary globs, a change
of direction or canceling early can leave some unwanted bytes in cache.

The ordinary window starts with 32 files or 1 MiB, whichever comes first.
A walk from an edge of a short listing can finish up to 96 files in the
same 1 MiB. Continuing past the previous batch can grow the limits to
64 files or 2 MiB, then 96 files or 3 MiB. The byte budget never exceeds
one thirty-second of the cache limit. Read-ahead is disabled below 8 MiB.
Most candidates are at most 64 KiB. A sustained scan in the same directory
can include up to four files of at most 128 KiB whose extension matches
a recent read. The overall byte limit stays the same.

On Linux, two workers reading at least 16 positions apart in a fresh
listing wider than 96 entries can reserve separate packs concurrently.
Each object still has its own reservation. A worker starting from the edge
with a matching pair of suffixes can use the 96-file initial window when
the same walk has already visited 16 distinct positions in a shorter
directory and formed a batch of at least eight. The wide listing must come
after those reads. The evidence expires after 250 ms or a new listing of
either directory or any ancestor in the walk. The 1 MiB budget still applies.

A completed run can carry its direction and suffix to the first matching
file in the next folder. The mount checks listing generations along the
path. Relisting a parent, skipping an expected file or opening a different
snapshot breaks that evidence. Separate workers can confirm a common
filter in distinct branches. On NFS, overlapping reads on the same
connection and snapshot can supply evidence of concurrency. A shared
connection alone cannot identify an individual task. A sustained walk
through tiny files can group up to 256 objects within 1 MiB. The planner
never downloads directory metadata to make a file prediction.

On a connection with at least 4 ms average time to first byte, up to eight
overlapping misses can share a Git request containing just those IDs.
The [collector](../blood/native/readers.c) can also combine independently
reserved scan windows for the same snapshot. These two kinds of requests
stay separate. A leader waits at most 1.2 ms for other workers.

Git-only pages lack file lengths. Real reads can establish an initial
measurement group of up to eight files, growing to 16 and then 32.
Parallel workers that split a larger directory can reach the 16-file
step after eight observed reads, even if they cross a batch boundary
out of order. The first size is known. The remaining candidates share a budget of 64 KiB
per unknown file with an individual ceiling of 128 KiB. This can absorb a
larger source file alongside small headers without increasing the group's
wire or decoded limits. There are no speculative HEAD requests.

Batch readers try to reserve each blob with the same lock used by individual
reads. They skip work already in flight and recheck the cache before issuing
the request. They never wait on another blob while holding a reservation.
This prevents two overlapping groups from waiting on each other.

The [pack decoder](../blood/pack.blood) checks framing, object counts, sizes,
delta references, the pack checksum and the individual object IDs before
publishing results. A bad batch falls back to the requested file and suppresses
further attempts of that kind for at least a minute. A bad size prediction
does not disable ordinary Git blob requests. No pack is stored.

## Disk and memory

`GHFS_CACHE_DIR` chooses the parent of the private `v4/` store. Its database
contains a policy row, an indexed catalog, and payloads keyed by catalog ID.
Ref pointers and repository discovery records can expire or be evicted.
Immutable directory pages, blocks and measured lengths can be reused by object
ID. Blocks share storage across repositories. Automatic eviction applies only
to v4. Older caches can consume additional disk space until explicitly pruned.

The default ceiling is exactly 53,687,091,200 bytes. `ghfs cache limit 50g`
persists it. The [cache policy](../blood/cache.blood) reapplies the saved
page limit on every write, including writes made by an already running mount.
The database uses 4 KiB pages and reserves room within the budget for its
temporary rollback journal. Smaller budgets can devote about half the space
to the journal. The reserve tops out at 32 MiB. Filesystem metadata and block
rounding vary by host. The budget applies to database storage and journal headroom.

- Access order is indexed. Repeated visits to a key keep its latest sequence
  in memory. Each process flushes at 256 distinct keys or 4,096 visits, and
  before writes, eviction and exit. The name buffer is allocated on first
  use. A crash can lose those hints. Transactions retain the last committed
  data and quota.
- A path walk can reuse 16 values of at most 1 KiB after it opens the first
  SQLite BLOB of the current read transaction. A change in SQLite's data
  version invalidates all 16. Reused keys receive the same access hints.
- Eviction reuses pages. A shrink returns space in bounded steps and commits
  the smaller ceiling only after the file fits. A fragmented database can need
  extra journal space when moving an internal page updates many child pointers.
  Incremental vacuum checks the journal after each step and ends a transaction
  at 24 MiB, leaving 8 MiB for the last step and commit. A prune deletes entries in
  batches. Once the catalog is empty, SQLite can discard the free tail in
  one commit. The next open restores incremental vacuum if the process was
  interrupted between mode changes. `used_bytes` includes free database
  pages held for reuse.
- A caller owns a copy of its returned bytes. An online read can succeed even
  when the block cannot fit. An evicted block may need to be fetched again.
- Complete 1–64 KiB blobs use zlib when it saves at least one eighth.
  GHFS reuses a verified independent zlib stream from a pack when possible
  and uses level one when compressing locally. Larger files use uncompressed
  1 MiB blocks, so a cached range read can copy
  just the bytes requested. The SQLite page-cache target is 1 MiB. Transactions
  and concurrent downloads can use additional memory.

### Cache cleanup

`ghfs cache prune` evicts every entry from the current v4 store.
[`ghfs prune [--dry-run] [--json]`](../blood/prune.blood) also removes
recognized older caches under the same parent. To evict v4 entries, both
commands take the directory lock shared with a live Blood mount. They clear
entries through SQLite and leave the database and lock files in place.
This preserves the quota and active GitHub cooldowns. Later reads can refill
the cache.

Stop old Rust daemons before clearing their caches. Run `ghfs prune --dry-run --json`
to inspect the resolved `directory` and the `targets` list without changing
anything. Each target has a relative `path` and its logical size in `bytes`
before pruning. Actual space released depends on filesystem allocation and
the remaining v4 metadata. Run `ghfs prune` to apply the cleanup. Add `--json`
to get the same report with `dry_run` set to `false`.

Cleanup only visits the [configured cache parent](configuration.mdx#environment).
For v2 and v3, it checks that both `repos/` and `blobs/` match the old Git
storage layout. It recognizes the earlier unversioned layout by its SQLite
`ghfs.db` file and the `mirrors/` and `locks/` directories. It leaves unrelated
siblings in place and never follows symlinks below the resolved parent.

On macOS, the Rust default was `~/Library/Caches/ghfs` even with
`XDG_CACHE_HOME` set. To inspect that directory separately, run
`GHFS_CACHE_DIR="$HOME/Library/Caches/ghfs" ghfs prune --dry-run`.

## Mount adapters

Linux uses low-level FUSE with up to eight workers. Live inodes and open
directory listings have separate 192 MiB and 96 MiB bounds. READDIRPLUS stops
retaining speculative inode data at 128 MiB. An open directory stream retains a
snapshot of its listing. A repeated listing can return names alone while
the kernel still holds fresh attributes. Publishing those names never
extends the one-second lifetime. Immutable file inodes share kernel pages
across aliases and keep mappings valid across refreshes. On glibc, closing
a file after at least 16 MiB of reads across the mount gives unused heap
pages back to the OS.

macOS uses a loopback NFSv3 server and `mount_nfs`. Short handles contain the
path and, for files, the pinned commit. Long paths use a 4 MiB in-memory table
and a quota-managed recovery record. The table assigns up to 4,096 payloads
consecutively so that a few open files touch only a few pages. If both
copies are evicted, an old long
handle can return `ESTALE`. Reopening the path obtains a new handle. Ref
listings reuse chunks of sorted names in the same bounded table, keyed by a
catalog generation so a rename invalidates old cookies.

On termination, GHFS checks the loopback NFS source and filesystem ID before
forcibly detaching its read-only mount. A normal unmount can block while
launchd is waiting to restart the service.

AUTH_UNIX accepts the mounting uid or root. A local
process connecting directly can claim that uid. Treat other local users as
part of the trust boundary for private repositories.

## Measured behavior

See [search benchmarks](search-benchmarks.md) for paired Rust 0.2.2 and
Blood measurements on the same commits. The comparison includes command
time, response bytes, requests, cache allocation and process memory, with
separate measurements for repeated queries and remounts. All benchmarks
use local origins and isolated Tesser workbenches under a 1 GiB limit.

The [system tests](../blood/tests/system.py) also cover a cold nested read by
16 independent processes. The entire group issued one Trees request and one
raw download. After a simulated REST reset, 16 concurrent file stats shared
one request and needed zero per-file HEADs. The [reserve tests](../blood/tests/conserve.py)
exercise eight different repositories competing for the last available REST
request before the reserve of 6 out of 60, 500 out of 5,000 or five with
an unknown allowance. Only one caller spends that point. With REST disabled,
12 processes reading the same unmeasured file shared a single raw GET
without a HEAD.

A second fixture simulated 320 new repositories sharing a 5,000-request
allowance across FUSE and CLI processes. After 300 REST calls, all 20
remaining repositories used Git metadata. This held at 50 GiB, 1 MiB
and 64 KiB cache limits. In five paired runs of 100 FUSE root listings,
the balance sample added one SQLite commit in total. Median time went
from 78.01 to 79.21 ms.

The [ref tests](../blood/tests/refs.py) verify 24 distinct tags with four Git
fetches on a real Linux mount, including two nearby non-commit targets.
With a 250 ms delay on a 10,000-name catalog, eight simultaneous stale
listings returned in 35–39 ms while one request refreshed the catalog.

On an earlier anonymous GitHub check with `GHFS_NO_REST=1`, listing
`by-ref/git/git` returned 1,031 names without caching any commits or files.
Three consecutive tag lookups increased the number of verified commit
records from zero to one, two and then 18. The last group matched all
16 IDs in the tag catalog. The mount reopened the `v2.51.0` root and an
unvisited tag in that group offline.

An earlier live run of the Nix package mounted at `/mnt/github` under a
private Linux mount namespace. It read Octocat's README by default branch,
branch name and full commit. It also resolved the transferred repository at
`by-ref/facebook/react/v18.2.0/packages/react/package.json` and verified a
512-byte range at offset 1 MiB of ICU's `UnicodeData.txt`. A fresh offline
mount returned the same bytes. Octocat also passed with REST disabled.

### Platform coverage

Linux tests exercised a real FUSE mount, concurrent CLI processes, a real
Git HTTP server and local fixtures. The release suite included the NFS RPC
tests. The suite also ran with both allocation guard modes, AddressSanitizer
and UndefinedBehaviorSanitizer. ThreadSanitizer covered concurrent FUSE and
HTTP workloads.

The ARM64 Linux binary ran under QEMU on an x86-64 Linux host. The
ARM64 Blood compiler rebuilt its matching standard library after the
ELF loader change used by Nix, then compiled GHFS. The release passed
the Blood unit tests, loopback CLI checks, a real FUSE mount and an
offline remount. QEMU timing is excluded from the benchmarks.

A separate test connected the Linux kernel's NFSv3 client to the production
Blood RPC entry point through a temporary loopback TCP adapter. It checked
5,000 file entries, 1,003 refs, 3,216-byte paths, invalid UTF-8 file names,
maximum-size reads, mmap, shared handles across ref moves, cache shrink,
Git-only mode and offline remounts. This exercised the wire protocol
independently of the Apple-specific socket and mount code.

On Apple Silicon macOS 15.7.3, the native 0.3.0 build passed all 85 Blood
tests and the integration suite. Mount checks used the system NFSv3 client and
included a 10,000-entry directory, a 4,016,000-byte file, symlinks, refs,
an open descriptor across a branch move, an offline remount and shutdown.
The mount stayed available through `ghfs prune`, with its 32 MiB quota and
active REST cooldown intact. A separate startup test ran eight concurrent
`ghfs cache --json` processes against a fresh cache in each of 100 rounds.
All 800 invocations succeeded.

### Quota validation

The [large-cache exercise](../blood/tests/quota.py) filled the 50 GiB default
budget with 6,400 writes of 8 MiB, then added 128 blocks of 1 MiB and 128 pages
of 4 KiB. It checked that the oldest entry disappeared and an older entry
touched just before eviction survived. The database reached 53,653,323,776
bytes. During a live reduction of 128 MiB, the largest observed database plus
journal was 53,666,624,176 bytes, below the old 53,687,091,200-byte limit.
The journal peaked at 16,970,552 bytes. The script samples every 5 ms, so very
short peaks can be missed.

The test wrote another 16 MiB at the smaller limit, reopened and pruned the
store, then checked SQLite integrity. The empty database used 28 KiB. The
smaller ceiling and a simulated GitHub pause survived. This test used repeated
bytes on a dedicated 56 GiB Btrfs loop volume with Zstandard compression, so
the 50 GiB logical database fit in about 4 GiB of backing storage. An additional
1 GiB run used the ordinary workbench filesystem.

A separate, deliberately fragmented 27.7 GiB sparse database contained 9,312
live values scattered across thousands of SQLite pointer maps. Moving up to
512 free pages in one unguarded vacuum produced a 38,323,664-byte journal.
Checking after each step stopped the transaction at 25,880,336 bytes. Every
value survived. A subsequent five-page reduction reclaimed exactly five pages.

### Focused measurements

- On 100 cold root listings through FUSE, grouping the initial writes reduced
  SQLite commits from 599 to 199. Median elapsed time over five runs fell
  from 134.47 ms to 67.97 ms. Both versions made 100 loopback HTTP requests.
- On an 80,000-name cached directory, streaming the CLI's plain listing cut
  median peak RSS from 24,588 to 15,160 KiB and elapsed time from 10.11 to
  6.32 ms. JSON output used 15,160 KiB and took 10.08 ms. These were nine
  alternating offline runs per build with stdout redirected to `/dev/null`.
- With a 64 KiB or 1 MiB disk limit, a sequential FUSE read of a 5 MiB file
  and its three-byte tail used six GETs. Before the temporary buffers it used
  41. A CLI read from offset five used six GETs, down from ten.
- Eight concurrent long listings of an owner with 64 repositories discovered
  by ref made zero network requests. A separate set of 80 paired FUSE trials
  found 1,276 duplicate blob requests before the batch reservations and zero
  after. One 32-worker full scan with 20 ms simulated delays improved from a
  median of 1.56 to 1.49 seconds. Some eight-worker runs were up to 5% slower.
- In five paired trials, eight workers read one 4 KiB file from each of
  256 two-file directories with 20 ms added per response. Grouping
  overlapping first reads reduced median HTTP requests from 258 to 99
  and read time from 1,300 to 775 ms. Reading both files in each of 128
  directories went from 258 requests to 113 and from 1,300 to 810 ms.
  Neither workload requested an extra file or repeated an object ID.
  With no delay, the first workload used 258 requests and took about
  109 ms with either build.
- In seven paired runs, copying cached ranges directly into mount replies
  reduced median peak RSS during parallel reads from 41,444 to 39,064 KiB.
  Retained RSS fell from 28,120 to 24,852 KiB.

These comparisons isolate individual changes in the Blood build. Each used a
local Linux workbench fixture.

### Reproduction

Follow the [development guide](../blood/README.md) for the toolchain, isolated
mounts and resource limits. Run these commands from the repository root on
the Linux workbench.

```sh
make check check-mount
python3 -B blood/tests/system.py --binary blood/ghfs --scale 75000
python3 -B blood/tests/refs.py --binary blood/ghfs --git --mount
python3 -B blood/tests/parallel.py --binary blood/ghfs --rounds 3
python3 -B blood/tests/parallel.py --binary blood/ghfs --rounds 5 --workload broad --workload pairs
python3 -B blood/tests/memory.py --binary blood/ghfs --rounds 3
```

The paired comparisons use the Nix build of Blood and an external
[v0.2.2 Linux binary](https://github.com/rgodha24/ghfs/releases/tag/v0.2.2).
Omit `--rust "$rust"` to run Blood alone. The [search benchmark guide](search-benchmarks.md#reproduce)
covers the archived GHFS tree and the optional libgit2 source archive.

```sh
nix build
rust=/path/to/ghfs-0.2.2
python3 -B blood/tests/compare.py --rust "$rust" --blood ./result/bin/ghfs --rounds 5
python3 -B blood/tests/compare.py --rust "$rust" --blood ./result/bin/ghfs --rounds 5 --delay-ms 20
python3 -B blood/tests/compare.py --rust "$rust" --blood ./result/bin/ghfs --rounds 5 --wide 12000
python3 -B blood/tests/compare.py --rust "$rust" --blood ./result/bin/ghfs \
  --rounds 5 --wide 1000 --wide-kib 32 --delay-ms 20
```
