"""Run 'python3 blood/tests/cache.py' with Blood, Clang and SQLite development files.

Compile only the production store in a temporary package. Each probe is a
separate process using a private scratch directory. No mount or GitHub needed.
"""

import json
import os
import select
import shutil
import signal
import sqlite3
import statistics
import subprocess
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KIB = 1 << 10
MIB = 1 << 20

MANIFEST = """Package {
    name: "bloodfs"
    toolchain: "0.0.22"
    entry: "bloodfs.main"
    ffi: Ffi {
        symbols: ["ghfs_db_*"]
        common: Link { c_sources: ["native/store.c"], libs: ["sqlite3"] }
    }
}
"""

# One process can do thousands of reads, keep a connection alive across
# another process's resize, or get killed partway through an actual write.
DRIVER = r'''
namespace bloodfs

priv fn barrier() needs { std.sys.Stdio } fails { std.sys.IoError } {
    let buf = std.bytes.Bytes.new()
    std.sys.Stdio.write_out("ready\n")?
    let _ = std.sys.Stdio.read_in(mut buf)?
}

// A cached path opens its first BLOB before reading the parent page.
priv fn parent_page() -> Option<Vec<u8>> needs { Storage } fails { Fault } {
    require_db(Storage.lock())?
    defer Storage.unlock()
    let _ = locked_read("anchor", 0, 1)?
    locked_read("parent", 0, 1)?
}

priv fn catalog_id_for_test(generation: u64) -> str {
    if generation % 2 == 0 { "0000000000000000000000000000000000000001" }
    else { "1111111111111111111111111111111111111111" }
}

priv fn exercise(a: Vec<str>) needs { Storage, std.sys.Stdio } fails { Fault, std.sys.IoError } {
    if a[1] == "origin" { cache_open(a[0], a[2])? }
    else { cache_open(a[0])? }
    defer cache_flush()
    match a[1] {
        "limit" => cache_limit(parse_size(a[2])?)?,
        "prune" => cache_prune()?,
        "vacuum" => {
            require_db(Storage.lock())?
            defer Storage.unlock()
            execute("BEGIN IMMEDIATE")?
            require_db(Storage.vacuum(4096, parse_size(a[2])?))?
            barrier()?
            execute("COMMIT")?
        },
        "defer" => cache_defer(a[2], parse_size(a[3])?)?,
        "retry" => {
            if cache_retry_at(a[2])? != parse_size(a[3])? {
                fail Fault { code: 5, message: "unexpected retry deadline" }
            }
        },
        "publish" => {
            let names = Map.new<str, str>()
            for i in 0..512u64 { names.insert("branch/$i", catalog_id_for_test(i)) }
            for at in 0..64u64 {
                names.insert("topic", catalog_id_for_test(at))
                if at % 2 == 0 { names.insert("extra", catalog_id_for_test(at)) }
                else { let _ = names.remove("extra") }
                catalog_save("o/r", at, names)?
                if at == 0 { barrier()? }
            }
        },
        "seek" => {
            barrier()?
            for _ in 0..2048u64 {
                let .Some((at, oid)) = catalog_lookup("o/r", "topic")? else {
                    fail Fault { code: 5, message: "partial catalog" }
                }
                if oid != catalog_id_for_test(at) {
                    fail Fault { code: 5, message: "mixed catalog generations" }
                }
            }
        },
        "oversized-catalog" => {
            let names = Map.new<str, str>()
            let long = std.text.from_utf8(Vec.filled<u8>(4096, 'x')) ?? ""
            for i in 0..2048u64 { names.insert("$long/$i", catalog_id_for_test(i)) }
            catalog_save("o/r", 65, names)?
        },
        "refill" => cache_batch(["anchor", "other"], [[1], [2]])?,
        "reload" => {
            cache_batch(["anchor", "parent"], [[1], [2]])?
            if parent_page()? != .Some([2]) || parent_page()? != .Some([2]) {
                fail Fault { code: 5, message: "unexpected initial parent" }
            }
            barrier()?
            let changed = parent_page()?
            if (a[2] == "replace" && changed != .Some([3])) ||
                (a[2] == "prune" && changed.is_some()) {
                fail Fault { code: 5, message: "stale parent after another writer" }
            }
            cache_put("parent", [4])?
            if parent_page()? != .Some([4]) { fail Fault { code: 5, message: "stale local replacement" } }
            cache_remove("parent")?
            if parent_page()?.is_some() { fail Fault { code: 5, message: "stale local deletion" } }
        },
        "touch" => {
            if cache_get(a[2])? is .None { fail Fault { code: 5, message: "unexpected miss" } }
            if a.len() > 3 { barrier()? }
        },
        "write" | "batch" => {
            let value: Vec<u8> = Vec.filled(parse_size(a[3])?, 42)
            let count = parse_size(a[4])?
            if a.len() > 5 { barrier()? }
            if a[1] == "batch" {
                let keys: Vec<str> = []
                let pages: Vec<Vec<u8>> = []
                for i in 0..count {
                    keys.push("${a[2]}/$i")
                    pages.push(value.clone())
                }
                cache_batch(keys, pages)?
            } else {
                for i in 0..count { cache_put("${a[2]}/$i", value)? }
            }
        },
        "seed" => {
            cache_put("ref/o/r/HEAD", Vec.filled<u8>(128, 1).view_of())?
            cache_put("tree/o/r/root", Vec.filled<u8>(4096, 2).view_of())?
            cache_put("tree/o/r/sub", Vec.filled<u8>(4096, 3).view_of())?
            cache_put("blob/oid/0", Vec.filled<u8>(1_048_576, 4).view_of())?
        },
        "warm" => {
            for _ in 0..1000u64 {
                let ref = cache_get("ref/o/r/HEAD")?
                let root = cache_get("tree/o/r/root")?
                let sub = cache_get("tree/o/r/sub")?
                let file = cache_read("blob/oid/0", 32768, 4096)?
                if ref.is_none() || root.is_none() || sub.is_none() || file.is_none() {
                    fail Fault { code: 5, message: "unexpected miss" }
                }
            }
        },
        "stats" | "origin" => (),
        _ => fail Fault { code: 22, message: "unknown probe" },
    }
    std.sys.Stdio.write_out("${std.json.encode(cache_stats()?)}\n")?
}

pub fn main() -> u8 needs { std.sys.Env, std.sys.Stdio } {
    provide { Storage } {
        try { exercise(std.os.args())?; 0 } catch {
            Fault { message, .. } => { std.sys.Stdio.eprintln(message); 1 },
            std.sys.IoError { .. } => 1,
        }
    }
}
'''


class Probe:
    def __init__(self, work):
        # This probe calls cache_open directly. Match init_cache's resolution
        # of the parent before SQLite checks the path with SQLITE_OPEN_NOFOLLOW.
        work = work.resolve(strict=True)
        (work / "native").mkdir()
        for name in (
            "cache.blood", "config.blood", "model.blood", "ref_index.blood",
            "store.blood", "types.blood", "native/store.c",
        ):
            shutil.copyfile(ROOT / name, work / name)
        (work / "package.blood").write_text(MANIFEST)
        (work / "main.blood").write_text(DRIVER)
        compiler = os.environ.get("BLOOD", "blood")
        if os.path.dirname(compiler):
            compiler = Path(compiler).resolve()
        subprocess.run([compiler, "build", "-o", "probe"], cwd=work, check=True)
        self.db = work / "data" / "cache.db"
        self.db.parent.mkdir(mode=0o700)
        self.journal = self.db.with_name("cache.db-journal")
        self.cmd = [work / "probe", self.db]

    def run(self, *args):
        p = subprocess.run([*self.cmd, *map(str, args)], capture_output=True, timeout=30, check=False)
        assert p.returncode == 0, (args, p.returncode, p.stderr)
        return json.loads(p.stdout)

    @contextmanager
    def start(self, *args):
        with subprocess.Popen([*self.cmd, *map(str, args)], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as p:
            try:
                yield p
            finally:
                if p.poll() is None:
                    p.kill()

    def counter(self):
        # SQLite's rollback-mode change counter records commits to the main file.
        with self.db.open("rb") as f:
            f.seek(24)
            return int.from_bytes(f.read(4), "big")

    def verify(self, limit):
        stats = self.run("stats")
        assert stats["limit"] == limit
        assert stats["used"] == self.db.stat().st_size <= limit
        assert not self.journal.exists()
        with closing(sqlite3.connect(self.db)) as con:
            assert con.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert con.execute("PRAGMA auto_vacuum").fetchone() == (2,)
            assert con.execute("PRAGMA page_count").fetchone()[0] * 4096 == stats["used"]
            assert con.execute("SELECT count(*) FROM payload").fetchone()[0] == stats["entries"]
            assert con.execute(
                "SELECT count(*) FROM catalog JOIN payload USING(id) WHERE length(data)=size"
            ).fetchone()[0] == stats["entries"]
            rows = con.execute("SELECT key FROM catalog ORDER BY tick").fetchall()
            assert len(rows) == stats["entries"]
            return [row[0].decode() for row in rows]


def hot_reads(p):
    assert p.run("seed")["limit"] == 50 << 30
    times = []
    for _ in range(3):
        before = p.counter()
        start = time.perf_counter()
        p.run("warm")
        times.append(time.perf_counter() - start)
        commits = p.counter() - before
        # Gate on work done, not host speed. A final short batch must flush too.
        assert 1 <= commits <= 16, commits
    assert p.verify(50 << 30) == ["ref/o/r/HEAD", "tree/o/r/root", "tree/o/r/sub", "blob/oid/0"]
    print(f"1,000 warm paths (4,000 reads), median {statistics.median(times)*1000:.1f} ms, {commits} commits")


def bounded_write(p, quota, *args):
    with p.start(*args) as writer:
        deadline = time.monotonic() + 30
        while writer.poll() is None:
            assert time.monotonic() < deadline
            try:
                total = p.db.stat().st_size + p.journal.stat().st_size
            except FileNotFoundError:
                total = p.db.stat().st_size
            assert total <= quota, (total, quota)
            time.sleep(0.0005)
        assert writer.returncode == 0


def pressure(p):
    p.run("prune")
    before = p.counter()
    p.run("batch", "page", 8192, 128)
    assert p.counter() - before == 1
    assert len(p.verify(50 << 30)) == 128
    p.run("limit", "256k")
    p.run("prune")
    p.run("batch", "page", 40000, 4)  # only the last two fit
    assert p.verify(256 * KIB) == ["page/2", "page/3"]
    p.run("touch", "page/2")
    p.run("write", "next", 40000, 1)
    assert p.verify(256 * KIB) == ["page/2", "next/0"]
    p.run("limit", "64k")
    assert not p.verify(64 * KIB)
    p.run("write", "hot", 64, 1)
    p.run("write", "oversize", MIB, 1)
    p.run("batch", "uncacheable", 40000, 4)
    assert p.verify(64 * KIB) == ["hot/0"]
    for quota, size, count in [(MIB, 89088, 64), (96 * MIB, 8 * MIB, 16)]:
        p.run("prune")
        p.run("limit", quota)
        bounded_write(p, quota, "write", "block", size, count)
        assert 0 < len(p.verify(quota)) < count
    print("Batch commits, oldest-first eviction, immediate resize and journal-inclusive quotas passed")


def full_batches(p):
    p.run("prune")
    p.run("limit", "4m")
    p.run("batch", "seed", 4096, 512)
    keys = p.verify(4 * MIB)
    assert 256 < len(keys) < 512
    commits = []
    for i in range(4):
        # Touch the oldest row and keep it, plus most of the previous cache.
        p.run("touch", keys[0])
        before = p.counter()
        bounded_write(p, 4 * MIB, "batch", f"page{i}", 4096, 128)
        commits.append(p.counter() - before)
        updated = p.verify(4 * MIB)
        assert updated[-128:] == [f"page{i}/{n}" for n in range(128)]
        assert keys[0] in updated and keys[1] not in updated
        assert len(updated) >= len(keys) - 8
        keys = updated
    # A full store previously committed a write and an eviction per key.
    assert all(1 < n <= 16 for n in commits), commits
    p.run("prune")
    p.run("limit", "2m")
    p.run("batch", "seed", 2048, 320)
    prior = p.verify(2 * MIB)
    p.run("batch", "mixed", 512, 128)
    # Each old 2 KiB value occupied a full leaf. Evicting by value lengths
    # alone would drop 32 of them and leave many pages unused.
    keys = p.verify(2 * MIB)
    assert 0 < len(prior) + 128 - len(keys) < 28
    p.run("prune")
    # Most of the second 512 KiB row already fits. Making room for its
    # entire length would unnecessarily discard four 128 KiB rows.
    p.run("limit", "8m")
    p.run("batch", "seed", 128 * KIB, 24)
    p.run("batch", "tail", 512 * KIB, 2)
    keys = p.verify(8 * MIB)
    assert keys[-2:] == ["tail/0", "tail/1"]
    assert 24 <= len(keys) <= 25
    p.run("prune")
    p.run("limit", "96m")
    p.run("write", "large", 6 * MIB, 3)
    before = p.counter()
    bounded_write(p, 96 * MIB, "batch", "large", 64, 3)
    assert p.counter() - before == 3  # never displace more than 8 MiB at once
    assert p.verify(96 * MIB) == [f"large/{i}" for i in range(3)]
    print(f"Full cache, 128 inserts per batch, commits {commits}. Mixed sizes and large replacements passed")


def concurrent(p):
    p.run("prune")
    with ExitStack() as stack:
        writers = [
            stack.enter_context(p.start("batch" if i % 2 else "write", f"p{i}", 8192, 48, "wait"))
            for i in range(6)
        ]
        for writer in writers:
            assert select.select([writer.stdout], [], [], 10)[0]
            assert writer.stdout.readline() == b"ready\n"
        # None of these open connections can keep its previous page ceiling.
        p.run("limit", "1m")
        for writer in writers:
            writer.stdin.write(b"x")
            writer.stdin.flush()
        for writer in writers:
            writer.communicate(timeout=30)
            assert writer.returncode == 0
    keys = p.verify(MIB)
    assert 0 < len(keys) < 128
    # Force row ID 1 to be reused for an unrelated key while an old hit is
    # pending. Flushing by row ID would incorrectly move fresh/0 to the end.
    p.run("prune")
    p.run("batch", "old", 100, 2)
    with p.start("touch", "old/0", "wait") as reader:
        assert select.select([reader.stdout], [], [], 10)[0]
        assert reader.stdout.readline() == b"ready\n"
        p.run("prune")
        p.run("batch", "fresh", 100, 3)
        reader.communicate(b"x", timeout=10)
        assert reader.returncode == 0
    assert p.verify(MIB) == ["fresh/0", "fresh/1", "fresh/2"]
    print("Six stale writers observed a smaller limit and a pending read survived cross-process prune")

    # Keep one connection open over a same-length replacement, then a
    # cross-process prune and refill. The first BLOB must still exist.
    for change in ("replace", "prune"):
        with p.start("reload", change) as reader:
            assert select.select([reader.stdout], [], [], 10)[0]
            assert reader.stdout.readline() == b"ready\n"
            if change == "replace":
                with closing(sqlite3.connect(p.db)) as db:
                    db.execute("UPDATE payload SET data=X'03' WHERE id=(SELECT id FROM catalog WHERE key=?)",
                               (b"parent",))
                    db.commit()
            else:
                p.run("prune")
                p.run("refill")
            reader.communicate(b"x", timeout=10)
            assert reader.returncode == 0
    print("Cached path reads observed same-size replacements, deletions and a cross-process prune")


def shrink(p):
    p.run("prune")
    p.run("limit", "64m")
    p.run("write", "block", MIB, 28)
    p.run("defer", "git", 123)
    # Leave holes below live payloads as if a writer exited after eviction.
    with closing(sqlite3.connect(p.db)) as db:
        db.execute("DELETE FROM catalog WHERE id IN (SELECT id FROM catalog ORDER BY tick LIMIT 4)")
        db.commit()
    keys = p.verify(64 * MIB)
    start = p.db.stat().st_size
    # A low threshold exercises the journal guard without a giant database.
    # The same step must survive an interruption or commit a partial vacuum.
    for kill in (True, False):
        with p.start("vacuum", 64 * KIB) as worker:
            assert select.select([worker.stdout], [], [], 10)[0]
            assert worker.stdout.readline() == b"ready\n"
            assert 64 * KIB <= p.journal.stat().st_size < MIB
            if kill:
                worker.kill()
            worker.communicate(input=None if kill else b"x", timeout=10)
            assert worker.returncode == (-signal.SIGKILL if kill else 0)
        assert p.verify(64 * MIB) == keys
        if kill:
            assert p.db.stat().st_size == start
        else:
            assert start - MIB < p.db.stat().st_size < start
    # A small limit change needs only a fraction of the available pages.
    # Stop when the file fits, keeping the rest available for a future write.
    p.run("limit", "54m")
    assert p.verify(54 * MIB) == keys
    with closing(sqlite3.connect(p.db)) as db:
        assert db.execute("PRAGMA freelist_count").fetchone()[0] > 0
    p.run("touch", keys[0])
    before = p.counter()
    bounded_write(p, 54 * MIB, "limit", "32m")
    assert p.counter() - before <= 8
    kept = p.verify(32 * MIB)
    assert kept == (keys[1:] + keys[:1])[-len(kept):]
    assert 14 <= len(kept) <= 15
    p.run("retry", "git", 123)
    print("Journal-limited live vacuum, interrupted shrink, recency and durable quota passed")


def reclaim(p):
    p.run("prune")
    p.run("limit", "96m")
    p.run("write", "block", MIB, 60)
    p.run("defer", "git", 123)
    assert p.db.stat().st_size > 60 * MIB
    with p.start("write", "after", 1024, 1, "wait") as writer:
        assert select.select([writer.stdout], [], [], 10)[0]
        assert writer.stdout.readline() == b"ready\n"
        # Reclamation after the bounded deletes should take two commits,
        # independent of the original number of pages in the database.
        before = p.counter()
        bounded_write(p, 96 * MIB, "prune")
        assert p.counter() - before <= 32
        assert p.db.stat().st_size == 7 * 4096
        assert not p.verify(96 * MIB)
        p.run("retry", "git", 123)
        # A crash between the two vacuum mode switches must not prevent a
        # writer that already opened the store, or a fresh CLI, from using it.
        with closing(sqlite3.connect(p.db)) as db:
            db.execute("PRAGMA auto_vacuum=FULL")
            assert db.execute("PRAGMA auto_vacuum").fetchone() == (1,)
        writer.communicate(b"x", timeout=10)
        assert writer.returncode == 0
    assert p.verify(96 * MIB) == ["after/0"]
    p.run("retry", "git", 123)
    print("Empty cache reclaimed in two extra commits. Interrupted mode switch and existing writer passed.")


def recovery(p):
    p.run("limit", "8m")
    p.run("batch", "old", 4096, 1024)
    for command, size, count in (("batch", 4096, 2048), ("write", MIB, 512)):
        with p.start(command, "interrupted", size, count) as writer:
            deadline = time.monotonic() + 10
            while not p.journal.exists():
                assert writer.poll() is None and time.monotonic() < deadline
            writer.kill()
            writer.wait(timeout=10)
        keys = p.verify(8 * MIB)
    # Recreate both crash windows independently of host timing. SQLite may
    # leave physical pages beyond the committed end, or an unused journal.
    with p.db.open("ab") as f:
        f.write(bytes(4096))
    p.journal.write_bytes(bytes(65536))
    assert p.verify(8 * MIB) == keys
    p.run("prune")
    assert not p.verify(8 * MIB)
    print("Interrupted write, stale vacuum tail, cold journal and quota-preserving prune passed")


def catalogs(p):
    p.run("limit", "64m")
    with ExitStack() as stack:
        jobs = [stack.enter_context(p.start(action)) for action in ("publish", "seek", "seek")]
        for job in jobs:
            assert select.select([job.stdout], [], [], 10)[0]
            assert job.stdout.readline() == b"ready\n"
        for job in reversed(jobs):
            job.stdin.write(b"x")
            job.stdin.flush()
        for job in jobs:
            job.communicate(timeout=30)
            assert job.returncode == 0
    assert p.verify(64 * MIB) == ["refs/o/r"]
    p.run("oversized-catalog")
    assert not p.verify(64 * MIB)
    print("4,096 indexed ref seeks across 64 catalog generations and an oversized replacement passed")


def policy(p):
    p.run("limit", "64k")
    p.run("write", "legacy", 64, 1)
    # Reconstruct a v1 policy whose data has no known origin. Migration
    # should preserve the offline data and quota without silently trusting it.
    with closing(sqlite3.connect(p.db)) as con:
        for column in ("origin", "rest_until", "raw_until", "git_until", "reserve_until",
                       "rest_delay", "raw_delay", "git_delay"):
            con.execute(f"ALTER TABLE policy DROP COLUMN {column}")
        con.execute("PRAGMA user_version=1")
        con.commit()
    assert p.verify(64 * KIB) == ["legacy/0"]
    denied = subprocess.run([*p.cmd, "origin", "github"], capture_output=True, timeout=10, check=False)
    assert denied.returncode == 1 and b"no recorded origin" in denied.stderr
    p.run("prune")
    p.run("origin", "github")
    with ExitStack() as stack:
        jobs = [
            stack.enter_context(p.start("defer", "rest", epoch))
            for epoch in (10, 20, 100, 400, 40, 70, 50)
        ]
        for job in jobs:
            job.communicate(timeout=10)
            assert job.returncode == 0
    before = p.counter()
    p.run("defer", "rest", 60)
    assert p.counter() == before  # A stale response does not even commit.
    p.run("defer", "reserve", 190)
    p.run("defer", "raw", 200)
    p.run("defer", "git", 300)
    p.run("write", "pressure", 175, 128)
    p.run("prune")
    for endpoint, expected in (("rest", 400), ("raw", 200), ("git", 300), ("reserve", 190)):
        p.run("retry", endpoint, expected)
    denied = subprocess.run([*p.cmd, "origin", "a" * 64], capture_output=True, timeout=10, check=False)
    assert denied.returncode == 1 and b"different origin" in denied.stderr
    p.run("origin", "github")
    assert not p.verify(64 * KIB)
    print("64 KiB migration, origin isolation, concurrent cooldowns and prune persistence passed")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="ghfs-cache-") as root:
        store = Probe(Path(root))
        hot_reads(store)
        pressure(store)
        full_batches(store)
        concurrent(store)
        shrink(store)
        reclaim(store)
        recovery(store)
        catalogs(store)
        policy(store)
