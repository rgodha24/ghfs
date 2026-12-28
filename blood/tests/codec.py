"""Check compressed and raw cache rows across a scratch mount, CLI reads and a live shrink."""

import argparse
import os
import sqlite3
import tempfile
import zlib
from contextlib import closing
from pathlib import Path

from mount import mount
from origin import Origin, object_id
from system import Client

REPO = "owner/codec"
BLOCK = 1 << 20


def row(db, data, start=0):
    key = f"blob/{object_id('blob', data)}/{start}".encode()
    return db.execute("SELECT id, size FROM catalog WHERE key=?", (key,)).fetchone()


def replace(db, data, value):
    # Model an earlier writer or a corrupt payload with a consistent SQLite length.
    with db:
        index, _ = row(db, data)
        db.execute("UPDATE catalog SET size=? WHERE id=?", (len(value), index))
        db.execute("UPDATE payload SET data=? WHERE id=?", (value, index))


def exercise(binary, root, origin):
    source = {f"src/{i:03}": f"source {i}\n".encode().ljust(32768, b".") for i in range(48)}
    large = b"a" * BLOCK + b"z" * 32768
    origin.batch = True
    head = origin.add(REPO, {**source, "large": large})
    point = root / "mnt"
    point.mkdir()
    cache = root / "cache"
    client = Client(binary, cache, origin)
    env = dict(client.env, PATH=os.environ["PATH"])
    with mount(binary, point, env):
        for name, data in source.items():
            assert (point / REPO / name).read_bytes() == data

    direct = "src/000"
    assert any(path == f"/{REPO}/{head}/{direct}" for _, path, _ in origin.calls)
    wants = {oid for _, batch in origin.batches for oid in batch}
    assert wants, "the scan did not exercise Git batches"
    batched = next(name for name, data in source.items() if object_id("blob", data) in wants)
    raw = source[batched]
    path = f"{REPO}/{batched}"
    database = cache / "v4" / "cache.db"
    with closing(sqlite3.connect(database)) as db:
        for data in source.values():
            index, size = row(db, data)
            (stored,) = db.execute("SELECT data FROM payload WHERE id=?", (index,)).fetchone()
            assert len(stored) == size < len(data) // 8 and zlib.decompress(stored) == data
            if object_id("blob", data) in wants:
                # The fixture emits zlib.compress(data) using this interpreter.
                assert stored == zlib.compress(data)
        # An old raw row and a compressed row must coexist without a migration.
        replace(db, source[direct], source[direct])

    origin.calls.clear()
    for name in (direct, batched):
        part = client.run("cat", f"{REPO}/{name}", "--offline", "--offset", "1", "--length", "8")
        assert part == source[name][1:9]
    assert not origin.calls
    # Both damaged rows retain the requested prefix. Never serve it without
    # validating the complete object, even when the zlib checksum is valid.
    for bad in (zlib.compress(raw[:-1] + b"!"), raw[:-1]):
        with closing(sqlite3.connect(database)) as db:
            replace(db, raw, bad)
        origin.calls.clear()
        client.run("cat", path, "--offline", "--length", "3", code=1)
        assert not origin.calls
        assert client.run("cat", path, "--length", "3") == raw[:3]
        assert client.run("cat", path, "--offline") == raw
        assert [url for _, url, _ in origin.calls] == [f"/{REPO}/{head}/{batched}"], origin.calls
    print("Compressed direct and batch writes, legacy raw slices and one-request repairs passed.")

    assert client.run("cat", f"{REPO}/large") == large
    with closing(sqlite3.connect(database)) as db:
        assert row(db, large)[1] == BLOCK and row(db, large, BLOCK)[1] == 32768
    cross = client.run("cat", f"{REPO}/large", "--offline", "--offset", str(BLOCK - 3), "--length", "32")
    assert cross == large[BLOCK - 3 : BLOCK + 29]

    # The raw block is newer than the small rows. Making room evicts them too.
    client.info("limit", "256k")
    with closing(sqlite3.connect(database)) as db:
        assert row(db, raw) is None
    client.run("cat", path, "--offline", code=1)
    assert client.run("cat", path) == raw
    assert client.run("cat", path, "--offline") == raw
    assert client.check_db()["limit_bytes"] == 256 * 1024
    print("Raw large-file tail, cross-block reads and compressed reload under a 256 KiB quota passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="ghfs-codec-", dir="/tmp") as scratch, Origin() as origin:
        exercise(args.binary.resolve(), Path(scratch).resolve(), origin)
