"""Exercise large reads against an isolated, byte-range-aware loopback origin."""

import argparse
import os
import random
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from mount import mount
from origin import Origin
from system import Client

BLOCK = 1 << 20
REPO = "reader/streams"
NAME = REPO + "/sample"
DATA = random.Random(703).randbytes(10 * BLOCK + 19)


def span(start, end):
    return f"bytes={start * BLOCK}-{min(len(DATA), end * BLOCK) - 1}"


class Ranges(Origin):
    fault = ""

    def respond(self, method, path, headers, body):
        if self.fault == "hidden" and path.endswith("/sample"):
            return 404, b"", {}
        code, data, fields = super().respond(method, path, headers, body)
        if code == 206:
            if self.fault == "short":
                data = data[:-1]
            if self.fault == "wrong":
                fields["Content-Range"] = "bytes 0-4/5"
        return code, data, fields

    def requests(self):
        return [value for _, _, value in self.calls if value]


def direct(binary, root, origin):
    client = Client(binary, root / "cache", origin)

    def read(start, end, *args, code=0):
        content = client.run("cat", NAME, "--offset", str(start), "--length", str(end - start), *args, code=code)
        if not code:
            assert content == DATA[start:end]

    client.run("stat", NAME)
    read(8 * BLOCK + 12, 8 * BLOCK + 13)
    assert origin.requests() == [span(8, 9)]
    origin.calls.clear()
    read(0, 2 * BLOCK + 3)
    read(0, 3 * BLOCK, "--offline")
    read(3 * BLOCK, 3 * BLOCK + 1, "--offline", code=1)
    assert origin.requests() == [span(0, 1), span(1, 3)]
    origin.calls.clear()
    # One fetch per missing span, split at an already cached block.
    read(6 * BLOCK + 5, len(DATA))
    assert origin.requests() == [span(6, 8), span(9, 11)]
    read(6 * BLOCK, len(DATA), "--offline")

    for fault in ("short", "wrong"):
        origin.calls.clear()
        origin.fault = fault
        read(4 * BLOCK, 6 * BLOCK, code=1)
        for n in (4, 5):
            read(n * BLOCK, n * BLOCK + 1, "--offline", code=1)
        assert origin.requests() == [span(4, 6)]

    origin.fault = "hidden"
    origin.calls.clear()
    read(4 * BLOCK, 6 * BLOCK)
    assert origin.requests() == [span(4, 6), span(4, 6)]
    assert "/git/blobs/" in origin.calls[-1][1]
    origin.fault = ""

    client.info("prune")
    client.run("stat", NAME)
    origin.calls.clear()
    origin.delay = 0.02
    try:
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda _: read(4 * BLOCK, 7 * BLOCK), range(8)))
    finally:
        origin.delay = 0
    assert origin.requests() == [span(4, 7)], origin.requests()
    client.info("prune")
    client.info("limit", "8m")
    origin.calls.clear()
    read(BLOCK, 4 * BLOCK)
    assert origin.requests() == [span(n, n + 1) for n in range(1, 4)]
    client.check_db()
    print("Large reads respected explicit ranges, shared overlapping requests and rejected invalid replies.")

    # An unaligned streaming read must not request the end of one block
    # twice just because the previous call could not persist it on disk.
    client.info("prune")
    client.info("limit", "64k")
    origin.calls.clear()
    read(5, len(DATA))
    assert origin.requests() == [span(n, n + 1) for n in range(11)], origin.requests()
    read(5, BLOCK, "--offline", code=1)
    client.check_db()

    # A zero-length cat validates the paths without a size probe or a
    # symlink body request, including for a directory known only to Git.
    client.info("prune")
    client.env["GHFS_NO_REST"] = "1"
    client.run("ls", REPO)
    origin.calls.clear()
    for path in (NAME, REPO + "/link"):
        assert client.run("cat", path, "--length", "0") == b""
    for path in (REPO, REPO + "/missing"):
        client.run("cat", path, "--length", "0", code=1)
    assert not origin.calls, origin.calls
    print("Unaligned reads used one GET per uncached block. Zero-byte reads needed no file requests.")


def mounted(binary, root, origin):
    point = root / "mnt"
    point.mkdir()
    env = dict(origin.env, GHFS_CACHE_DIR=str(root / "mount-cache"), PATH=os.environ["PATH"])
    with mount(binary, point, env):
        target = point / NAME
        assert target.stat().st_size == len(DATA)
        origin.calls.clear()
        assert target.read_bytes() == DATA
        spans = origin.requests()
        # Kernel read-ahead can schedule offsets out of order. Every block
        # must still arrive exactly once and every transfer must stay bounded.
        covered = []
        for value in spans:
            first, last = map(int, value.split("=")[1].split("-"))
            assert first % BLOCK == 0 and 0 < last + 1 - first <= 4 * BLOCK
            assert last + 1 == len(DATA) or (last + 1) % BLOCK == 0
            covered.extend(range(first // BLOCK, last // BLOCK + 1))
        assert sorted(covered) == list(range(11)), spans
        if sys.platform == "linux":
            assert len(spans) < 11, spans
    origin.calls.clear()
    with mount(binary, point, env, "--offline"):
        assert (point / NAME).read_bytes() == DATA
    assert not origin.calls
    print(f"Mounted sequential read used {len(spans)} requests for 11 blocks. Offline remount matched.")

    # Smaller kernel reads share the transfer even with a budget that
    # cannot hold one complete block. The temporary buffer is mount-local.
    client = Client(binary, root / "mount-cache", origin)
    client.info("prune")
    client.info("limit", "64k")
    with mount(binary, point, env):
        origin.calls.clear()
        assert (point / REPO / "tiny-cache").read_bytes() == DATA[:4 * BLOCK]
        assert sorted(origin.requests()) == sorted(span(n, n + 1) for n in range(4)), origin.requests()
    client.run("cat", REPO + "/tiny-cache", "--offline", code=1)
    client.check_db()
    print("A 64 KiB cache shared four uncacheable blocks across kernel reads without writing them to disk.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--mount", action="store_true")
    args = parser.parse_args()
    with Ranges() as server, tempfile.TemporaryDirectory(prefix="ghfs-span-", dir="/tmp") as temp:
        server.add(REPO, {"sample": DATA, "tiny-cache": DATA[:4 * BLOCK], "link": ("120000", b"sample")})
        test = mounted if args.mount else direct
        test(args.binary.resolve(), Path(temp).resolve(), server)
