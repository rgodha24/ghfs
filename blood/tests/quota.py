"""Optional large-cache exercise. Writes up to --gib GiB of repeated data.

The production cache routines write a real SQLite database. Use a dedicated
scratch filesystem. Transparent filesystem compression is fine. The quota
counts logical database and journal lengths on either kind of filesystem.
"""

import argparse
import json
import shutil
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from cache import MIB, Probe

GIB = 1024 * MIB
DEADLINE = 4_100_000_000


def exercise(binary, work, scratch, gib):
    probe = Probe(work)
    # Keep the compiler and its output on the build filesystem. The volume
    # used for the cache need not support execution.
    probe.db = scratch / "v4" / "cache.db"
    probe.db.parent.mkdir(mode=0o700)
    probe.cmd[1] = probe.db
    probe.journal = probe.db.with_name("cache.db-journal")
    quota = gib * GIB

    def status(*args):
        reply = subprocess.check_output(
            [binary, "cache", *args, "--json"], env={"GHFS_CACHE_DIR": str(scratch), "PATH": ""}, timeout=60,
        )
        return json.loads(reply)

    def keys():
        with closing(sqlite3.connect(f"{probe.db.as_uri()}?mode=ro", uri=True)) as db:
            assert db.execute("PRAGMA page_count").fetchone()[0] * 4096 == probe.db.stat().st_size
            assert db.execute("PRAGMA auto_vacuum").fetchone() == (2,)
            return [row[0].decode() for row in db.execute("SELECT key FROM catalog ORDER BY tick")]

    def run(*args):
        start = time.monotonic()
        peak = journal_peak = 0
        with probe.start(*args) as proc:
            while proc.poll() is None:
                if time.monotonic() - start > 1800:
                    raise TimeoutError(args)
                try:
                    journal = probe.journal.stat().st_size
                except FileNotFoundError:
                    journal = 0
                size = probe.db.stat().st_size
                peak = max(peak, size + journal)
                journal_peak = max(journal_peak, journal)
                assert peak <= quota, (size, journal, quota)
                time.sleep(0.005)
            assert proc.returncode == 0, (args, proc.returncode)
            stats = json.load(proc.stdout)
        assert stats["used"] == probe.db.stat().st_size <= stats["limit"] <= quota
        print(f"{' '.join(map(str, args))} took {time.monotonic()-start:.2f}s, {stats['entries']:,} entries, "
              f"{stats['used']:,} database bytes, sampled peak {peak:,} bytes including journal "
              f"(journal peak {journal_peak:,})", flush=True)
        return stats

    assert status()["limit_bytes"] == 50 * GIB
    assert status("limit", f"{gib}g")["limit_bytes"] == quota
    probe.run("defer", "rest", DEADLINE)
    # Fill with the largest admissible items, then mix in normal file
    # blocks and directory pages. The total input exceeds the data budget.
    for i in range(0, gib, 2):
        full = run("write", f"seed{i}", "8m", min(2, gib - i) * 128)
    assert quota - 48 * MIB < full["used"] <= quota - 32 * MIB
    before = keys()
    assert "seed0/0" not in before and len(before) == full["entries"] < gib * 128
    hot = before[0]
    probe.run("touch", hot)
    run("write", "contents", "1m", 128)
    current = run("batch", "pages", "4k", 128)
    assert hot in keys() and before[1] not in keys()
    assert status()["used_bytes"] == current["used"]
    assert status()["retry_at"]["rest"] == DEADLINE

    smaller = quota - 128 * MIB
    resized = run("limit", smaller)
    quota = smaller
    assert resized["used"] <= quota - 32 * MIB and resized["limit"] == quota
    run("write", "recent", "1m", 16)
    assert status()["limit_bytes"] == quota and hot in keys() and keys()[-1] == "recent/15"
    run("prune")
    assert not keys() and status()["used_bytes"] == 28672 and status()["retry_at"]["rest"] == DEADLINE
    assert probe.verify(quota) == []
    print(f"{gib} GiB fill, eviction, shrink, reopen, prune and integrity checks passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--scratch", required=True, type=Path, help="parent of a new temporary cache")
    parser.add_argument("--gib", type=int, default=1, help="whole GiB to write, 1 through 50")
    args = parser.parse_args()
    if not 1 <= args.gib <= 50:
        parser.error("--gib must be between 1 and 50")
    if shutil.disk_usage(args.scratch).free < args.gib * GIB + 256 * MIB:
        parser.error("need the requested quota plus 256 MiB free on the scratch filesystem")
    with TemporaryDirectory() as build, TemporaryDirectory(prefix="ghfs-quota-", dir=args.scratch) as cache:
        exercise(args.binary.resolve(strict=True), Path(build), Path(cache).resolve(), args.gib)
